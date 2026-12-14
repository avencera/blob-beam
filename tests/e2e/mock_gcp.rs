//! A mock Google OAuth token endpoint, GCE metadata server and bearer-checked upload target, plus
//! the hook that makes a [`TestServer`] demand the tokens it issued

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::server::{Reply, TestServer};

pub const METADATA_PATH: &str = "/computeMetadata/v1/instance/service-accounts/default/token";
pub const CLIENT_ID: &str = "cid.apps.googleusercontent.com";
pub const CLIENT_SECRET: &str = "CLIENTSECRET";
pub const REFRESH_TOKEN: &str = "1//REFRESHSECRET";
pub const SA_EMAIL: &str = "sa@p.iam.gserviceaccount.com";

/// One request to the mock
#[derive(Clone, Debug)]
pub struct GcpRequest {
    pub method: String,
    pub path: String,
    pub headers: HashMap<String, String>,
    pub form: HashMap<String, String>,
    pub body_len: usize,
}

pub struct GcpState {
    /// `expires_in` of every token issued
    pub expires_in: u64,
    /// How long a token request waits before its reply
    pub delay: Duration,
    /// The next token requests answer this status and body instead
    pub token_failures: Vec<(u16, String)>,
    /// Metadata replies carry `Metadata-Flavor: Google`
    pub metadata_flavor: bool,
    pub disconnect_metadata: bool,
    /// The metadata token reply's status
    pub metadata_status: u16,
    /// Every token issued, in order
    pub issued: Vec<String>,
    /// Tokens refused from now on
    pub revoked: HashSet<String>,
    pub requests: Vec<GcpRequest>,
    /// The service account's public key (PKCS#1 DER)
    pub public_key: Vec<u8>,
}

pub struct MockGcp {
    pub addr: SocketAddr,
    pub state: Arc<Mutex<GcpState>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for MockGcp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockGcp {
    pub async fn start(public_key: Vec<u8>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(GcpState {
            expires_in: 3600,
            delay: Duration::ZERO,
            token_failures: Vec::new(),
            metadata_flavor: true,
            disconnect_metadata: false,
            metadata_status: 200,
            issued: Vec::new(),
            revoked: HashSet::new(),
            requests: Vec::new(),
            public_key,
        }));
        let shared = state.clone();
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let state = shared.clone();
                tokio::spawn(async move {
                    let _ = serve(stream, state, addr).await;
                });
            }
        });
        Self { addr, state, task }
    }

    pub fn base(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn token_url(&self) -> String {
        format!("{}/token", self.base())
    }

    /// Requests to `path`
    pub fn requests_to(&self, path: &str) -> Vec<GcpRequest> {
        self.state
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|request| request.path == path)
            .cloned()
            .collect()
    }

    pub fn issued(&self) -> Vec<String> {
        self.state.lock().unwrap().issued.clone()
    }

    pub fn revoke_all(&self) {
        let mut state = self.state.lock().unwrap();
        let issued = state.issued.clone();
        state.revoked.extend(issued);
    }

    pub fn set(&self, change: impl FnOnce(&mut GcpState)) {
        change(&mut self.state.lock().unwrap());
    }

    /// Makes `server` answer `401` to any request without a live token this mock issued
    pub fn guard(&self, server: &TestServer) {
        let state = self.state.clone();
        server.state.lock().unwrap().custom = Some(Arc::new(move |request| {
            let live = request
                .headers
                .get("authorization")
                .and_then(|value| value.strip_prefix("Bearer "))
                .is_some_and(|token| is_live(&state.lock().unwrap(), token));
            (!live).then(|| {
                Reply::new(
                    401,
                    "<Error><Code>AuthenticationRequired</Code><Message>bad token</Message></Error>",
                )
                .header("WWW-Authenticate", "Bearer realm=\"mock\"")
            })
        }));
    }
}

fn is_live(state: &GcpState, token: &str) -> bool {
    state.issued.iter().any(|issued| issued == token) && !state.revoked.contains(token)
}

async fn serve(
    stream: TcpStream,
    state: Arc<Mutex<GcpState>>,
    addr: SocketAddr,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();
    let mut headers = HashMap::new();
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).await?;
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let len: usize = headers
        .get("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body).await?;
    let form: HashMap<String, String> = url::form_urlencoded::parse(&body)
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    let request = GcpRequest {
        method,
        path,
        headers,
        form,
        body_len: len,
    };
    let (delay, reply) = {
        let mut state = state.lock().unwrap();
        state.requests.push(request.clone());
        if request.path == METADATA_PATH && state.disconnect_metadata {
            return Ok(());
        }
        (state.delay, respond(&mut state, &request, addr))
    };
    if request.path == "/token" && !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
    let mut stream = reader.into_inner();
    let mut head = format!("HTTP/1.1 {} Mock\r\n", reply.status);
    for (name, value) in &reply.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        reply.body.len()
    ));
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&reply.body).await?;
    stream.flush().await
}

fn issue(state: &mut GcpState, prefix: &str) -> Reply {
    let token = format!("ya29.{prefix}-{}", state.issued.len() + 1);
    state.issued.push(token.clone());
    Reply::new(
        200,
        json!({ "access_token": token, "expires_in": state.expires_in, "token_type": "Bearer" })
            .to_string(),
    )
    .header("Content-Type", "application/json")
}

fn oauth_error(status: u16, code: &str, description: &str) -> Reply {
    Reply::new(
        status,
        json!({ "error": code, "error_description": description }).to_string(),
    )
    .header("Content-Type", "application/json")
}

fn respond(state: &mut GcpState, request: &GcpRequest, addr: SocketAddr) -> Reply {
    match (request.method.as_str(), request.path.as_str()) {
        ("POST", "/token") => {
            if !state.token_failures.is_empty() {
                let (status, body) = state.token_failures.remove(0);
                return Reply::new(status, body).header("Content-Type", "application/json");
            }
            match request.form.get("grant_type").map(String::as_str) {
                Some("urn:ietf:params:oauth:grant-type:jwt-bearer") => {
                    match check_assertion(state, request, addr) {
                        Ok(()) => issue(state, "sa"),
                        Err(why) => oauth_error(400, "invalid_grant", why),
                    }
                }
                Some("refresh_token") => {
                    let field = |name: &str| request.form.get(name).map(String::as_str);
                    if field("client_id") == Some(CLIENT_ID)
                        && field("client_secret") == Some(CLIENT_SECRET)
                        && field("refresh_token") == Some(REFRESH_TOKEN)
                    {
                        issue(state, "user")
                    } else {
                        // echoes the refresh token back, as a careless server might
                        let echoed = format!(
                            "token {} has been expired or revoked",
                            field("refresh_token").unwrap_or_default()
                        );
                        oauth_error(400, "invalid_grant", &echoed)
                    }
                }
                _ => oauth_error(400, "unsupported_grant_type", "Invalid grant_type"),
            }
        }
        ("GET", METADATA_PATH) => {
            if request.headers.get("metadata-flavor").map(String::as_str) != Some("Google") {
                return Reply::new(403, "missing Metadata-Flavor");
            }
            let reply = if !state.token_failures.is_empty() {
                let (status, body) = state.token_failures.remove(0);
                Reply::new(status, body)
            } else if state.metadata_status == 200 {
                issue(state, "meta")
            } else {
                Reply::new(state.metadata_status, "metadata error")
            };
            if state.metadata_flavor {
                reply.header("Metadata-Flavor", "Google")
            } else {
                reply
            }
        }
        ("PUT", path) if path.starts_with("/upload/") => {
            let live = request
                .headers
                .get("authorization")
                .and_then(|value| value.strip_prefix("Bearer "))
                .is_some_and(|token| is_live(state, token));
            if live {
                Reply::new(200, "")
            } else {
                Reply::new(401, "<Error><Code>AuthenticationRequired</Code></Error>")
            }
        }
        _ => Reply::new(404, "not found"),
    }
}

/// Checks a service account's JWT assertion: signed by its key, for the storage scope,
/// addressed to this endpoint, and current
fn check_assertion(
    state: &GcpState,
    request: &GcpRequest,
    addr: SocketAddr,
) -> Result<(), &'static str> {
    let assertion = request.form.get("assertion").ok_or("no assertion")?;
    let parts: Vec<&str> = assertion.split('.').collect();
    let [header, claims, signature] = parts[..] else {
        return Err("not a JWT");
    };
    let decode = |part: &str| -> Result<Value, &'static str> {
        let bytes = URL_SAFE_NO_PAD.decode(part).map_err(|_| "bad base64")?;
        serde_json::from_slice(&bytes).map_err(|_| "bad JSON")
    };
    let header = decode(header)?;
    if header["alg"] != "RS256" || header["typ"] != "JWT" {
        return Err("bad header");
    }
    let signed = format!("{}.{}", parts[0], parts[1]);
    let signature = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| "bad signature encoding")?;
    UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, &state.public_key)
        .verify(signed.as_bytes(), &signature)
        .map_err(|_| "Invalid JWT Signature.")?;
    let claims = decode(claims)?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let iat = claims["iat"].as_u64().ok_or("no iat")?;
    let exp = claims["exp"].as_u64().ok_or("no exp")?;
    if claims["iss"] != SA_EMAIL
        || claims["scope"] != "https://www.googleapis.com/auth/devstorage.read_write"
        || claims["aud"] != format!("http://{addr}/token")
        || iat > now + 5
        || now > iat + 60
        || exp != iat + 3600
    {
        return Err("bad claims");
    }
    Ok(())
}

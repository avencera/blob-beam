//! Google Cloud credentials for `gs://` requests: discovery in Application Default Credentials
//! order and OAuth 2.0 access tokens that refresh on demand
//!
//! [`GcsAuth::discover`] looks, in order, at `GOOGLE_OAUTH_ACCESS_TOKEN`,
//! `GOOGLE_APPLICATION_CREDENTIALS`, gcloud's application default credentials file, and the
//! GCE/GKE metadata server. [`MetadataProbe`] waits until the first `gs://` request and
//! retries on demand after a short delay if the server is unreachable. Requests without
//! credentials go unsigned (public buckets)
//!
//! A [`GcsTokenProvider`] shares a cached token across callers. The next request triggers refresh
//! within five minutes of expiry, or halfway through a lifetime shorter than ten minutes.
//! [`GcsTokenProvider::force_refresh`] replaces a token the server refused. Private keys, refresh
//! tokens, client secrets and access tokens never appear in `Debug`, `Display` or errors, and
//! token endpoint errors include only the HTTP status and recognized OAuth error codes
//!
//! ```no_run
//! use blob_beam::gcs_auth::GcsAuth;
//! use blob_beam::source::SourceResolver;
//!
//! # fn example() -> eyre::Result<()> {
//! let discovered = GcsAuth::discover(&|name: &str| std::env::var(name).ok())?;
//! eprintln!("gs:// requests use {}", discovered.origin);
//! let resolver = SourceResolver {
//!     gcs_auth: discovered.auth,
//!     ..SourceResolver::default()
//! };
//! # let _ = resolver;
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use eyre::{Result, bail, eyre};
use http::StatusCode;
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use serde_json::{Map, Value, json};
use tokio::sync::OnceCell;
use tokio::time::Instant;
use url::Url;

use crate::client::describe_reqwest;
use crate::cloudfront::rsa_key_from_pem;
use crate::retry::{AttemptError, is_retryable_status};
use crate::sigv4::Secret;
use crate::source::BearerToken;

/// The OAuth scope service-account tokens ask for: read and write objects, no IAM changes
pub const DEVSTORAGE_READ_WRITE: &str = "https://www.googleapis.com/auth/devstorage.read_write";

/// Google's OAuth 2.0 token endpoint
pub const GOOGLE_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";

/// The metadata server's host on GCE and GKE
pub const DEFAULT_METADATA_HOST: &str = "metadata.google.internal";

/// The metadata path of the default service account's access token
const METADATA_TOKEN_PATH: &str = "computeMetadata/v1/instance/service-accounts/default/token";

/// The JWT bearer grant a service account exchanges its signed assertion with
const JWT_BEARER_GRANT: &str = "urn:ietf:params:oauth:grant-type:jwt-bearer";

/// How long a minted assertion is valid; Google refuses more than an hour
const ASSERTION_LIFETIME: Duration = Duration::from_secs(3600);

/// How early a token is refreshed before it expires; a token living under twice this is
/// refreshed halfway through its life instead
pub const REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);

/// The lifetime assumed when a token response leaves out `expires_in`, Google's usual one
const DEFAULT_LIFETIME: Duration = Duration::from_secs(3600);

/// The longest lifetime believed; a larger `expires_in` would overflow the cache's deadlines
const MAX_LIFETIME: Duration = Duration::from_secs(24 * 3600);

/// How long a failed proactive refresh waits before the next try while the old token still
/// works, so every request in that window does not wait on a failing endpoint
const REFRESH_RETRY: Duration = Duration::from_secs(10);

/// The whole first metadata request: off GCE nothing answers, and this bounds that wait
const METADATA_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Time to wait before checking again for a metadata server that did not answer
const METADATA_PROBE_RETRY: Duration = Duration::from_secs(10);

/// Limit repeated waits on hosts without metadata while still recovering after an outage
const MAX_METADATA_PROBE_RETRY: Duration = Duration::from_secs(300);

/// A token request once an endpoint is known to answer
const TOKEN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The largest token response read
const TOKEN_RESPONSE_LIMIT: usize = 64 * 1024;

#[cfg(feature = "gcs-grpc")]
pub(crate) mod alts {
    use super::{
        GcsTokenProvider, METADATA_PROBE_TIMEOUT, MetadataServer, Provenance, ProviderKind,
        Refreshing, TokenCache, TokenSource, metadata_token, read_token_body,
    };
    use crate::source::BearerToken;
    use http::StatusCode;
    use std::sync::{Arc, Weak};

    // only the successful ADC probe can produce a provider with this provenance
    #[derive(Clone)]
    pub(crate) struct DefaultGce {
        source: Weak<Refreshing>,
        closed: tokio::sync::watch::Receiver<()>,
        server: MetadataServer,
    }

    impl DefaultGce {
        pub(crate) fn selected(provider: &GcsTokenProvider) -> Option<Self> {
            let ProviderKind::Refreshing(source) = &provider.inner else {
                return None;
            };
            let TokenSource::Metadata(server) = &source.source else {
                return None;
            };
            (provider.id.provenance == Provenance::DefaultGce).then(|| Self {
                source: Arc::downgrade(source),
                closed: source.closed.subscribe(),
                server: server.clone(),
            })
        }

        pub(crate) async fn closed(&self) {
            let mut rx = self.closed.clone();
            while rx.changed().await.is_ok() {}
        }

        pub(crate) async fn token(&self) -> Result<BearerToken, ()> {
            let source = self.source.upgrade().ok_or(())?;
            source
                .cache
                .get(None, || source.fetch())
                .await
                .map_err(|_| ())
        }

        pub(crate) async fn refresh(&self, refused: &BearerToken) -> Result<BearerToken, ()> {
            let source = self.source.upgrade().ok_or(())?;
            source
                .cache
                .get(Some(refused), || source.fetch())
                .await
                .ok()
                .filter(|t| t != refused)
                .ok_or(())
        }

        pub(crate) async fn metadata(&self, field: Field) -> Result<String, ()> {
            let source = self.source.upgrade().ok_or(())?;
            let path = match field {
                Field::Universe => "/computeMetadata/v1/universe/universe-domain",
                Field::Zone => "/computeMetadata/v1/instance/zone",
                Field::Ipv6 => "/computeMetadata/v1/instance/network-interfaces/0/ipv6s",
            };
            let url = self
                .server
                .token_url
                .join(path)
                .expect("static metadata path");
            let response = source
                .http
                .get(url)
                .header("Metadata-Flavor", "Google")
                .timeout(METADATA_PROBE_TIMEOUT)
                .send()
                .await
                .map_err(|_| ())?;
            if response
                .headers()
                .get("metadata-flavor")
                .is_none_or(|v| v != "Google")
            {
                return Err(());
            }
            match (response.status(), field) {
                // the Google auth provider treats an undefined universe as the default
                (StatusCode::NOT_FOUND, Field::Universe) => Ok("googleapis.com".into()),
                (StatusCode::NOT_FOUND, Field::Ipv6) => Ok(String::new()),
                (StatusCode::OK, _) => {
                    let bytes = read_token_body(response, "instance metadata")
                        .await
                        .map_err(|_| ())?;
                    String::from_utf8(bytes).map_err(|_| ())
                }
                _ => Err(()),
            }
        }

        pub(crate) fn bound(mut self) -> AltsBound {
            self.server.token_url.set_query(Some("transport=alts"));
            AltsBound(self)
        }
    }

    pub(crate) enum Field {
        Universe,
        Zone,
        Ipv6,
    }

    #[derive(Clone)]
    pub(crate) struct AltsBound(DefaultGce);

    #[derive(Debug, PartialEq, Eq)]
    pub(crate) struct ReacquireTls;

    impl AltsBound {
        pub(crate) async fn token(&self) -> Result<BearerToken, ReacquireTls> {
            let source = self.0.source.upgrade().ok_or(ReacquireTls)?;
            source
                .bound_cache
                .get_or_init(TokenCache::default)
                .get(None, || {
                    metadata_token(&source.http, &self.0.server, METADATA_PROBE_TIMEOUT)
                })
                .await
                .map_err(|_| ReacquireTls)
        }

        pub(crate) fn invalidate(&self, refused: &BearerToken) {
            if let Some(source) = self.0.source.upgrade()
                && let Some(cache) = source.bound_cache.get()
            {
                cache.invalidate(refused);
            }
        }
    }

    #[cfg(test)]
    pub(crate) mod test_support {
        use super::super::{MetadataProbe, MetadataServer, Provenance};
        use std::net::SocketAddr;

        pub(crate) fn attached(addr: SocketAddr) -> MetadataProbe {
            assert!(addr.ip().is_loopback());
            let server = MetadataServer::new(&format!("http://{addr}")).unwrap();
            MetadataProbe::with_provenance(server, Provenance::DefaultGce)
        }
    }
}

/// Why a token could not be had; never quotes a secret or a raw response body
#[derive(Clone, Debug)]
pub struct TokenError {
    kind: TokenErrorKind,
    message: String,
}

#[derive(Clone, Copy, Debug)]
enum TokenErrorKind {
    Transient,
    Fatal,
    MetadataUnavailable,
    NoServiceAccount,
}

impl TokenError {
    fn transient(message: impl Into<String>) -> Self {
        Self {
            kind: TokenErrorKind::Transient,
            message: message.into(),
        }
    }

    fn fatal(message: impl Into<String>) -> Self {
        Self {
            kind: TokenErrorKind::Fatal,
            message: message.into(),
        }
    }

    /// Whether trying again may help: a connection failure, timeout, `408`, `429` or `5xx`
    pub fn is_transient(&self) -> bool {
        matches!(
            self.kind,
            TokenErrorKind::Transient | TokenErrorKind::MetadataUnavailable
        )
    }
}

impl fmt::Display for TokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for TokenError {}

impl From<TokenError> for AttemptError {
    fn from(error: TokenError) -> Self {
        if error.is_transient() {
            Self::transient(error.message)
        } else {
            Self::fatal(error)
        }
    }
}

/// Where OAuth token exchanges are sent: `https://` only, unless built with
/// [`TokenEndpoint::insecure_http`] for a local test server
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokenEndpoint(Url);

fn endpoint_url(raw: &str, name: &str) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| eyre!("{name} is not a valid URL"))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        bail!("{name} must be an http(s)://host URL");
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("{name} must not carry credentials, a query or a fragment");
    }
    Ok(url)
}

impl TokenEndpoint {
    /// Google's token endpoint, [`GOOGLE_TOKEN_URI`]
    pub fn google() -> Self {
        Self(Url::parse(GOOGLE_TOKEN_URI).expect("constant URL"))
    }

    /// An `https://` endpoint with a host and no credentials, query or fragment
    pub fn https(raw: &str) -> Result<Self> {
        let endpoint = Self::insecure_http(raw)?;
        if endpoint.0.scheme() != "https" {
            bail!("token_uri must be an https:// URL");
        }
        Ok(endpoint)
    }

    /// An `http://` or `https://` endpoint, for a mock token server in tests; credentials sent
    /// over `http://` can be read on the network
    pub fn insecure_http(raw: &str) -> Result<Self> {
        endpoint_url(raw, "token_uri").map(Self)
    }

    /// The URL
    pub fn url(&self) -> &Url {
        &self.0
    }
}

impl fmt::Display for TokenEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0.as_str())
    }
}

/// A service account key: its email, RSA private key and token endpoint
pub struct ServiceAccountKey {
    client_email: String,
    private_key_id: Option<String>,
    key: RsaKeyPair,
    token_endpoint: TokenEndpoint,
}

impl fmt::Debug for ServiceAccountKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceAccountKey")
            .field("client_email", &self.client_email)
            .field("token_endpoint", &self.token_endpoint)
            .finish_non_exhaustive()
    }
}

impl ServiceAccountKey {
    /// The service account's email
    pub fn client_email(&self) -> &str {
        &self.client_email
    }

    /// Sends token exchanges to `endpoint` instead of the key file's `token_uri`
    pub fn with_token_endpoint(mut self, endpoint: TokenEndpoint) -> Self {
        self.token_endpoint = endpoint;
        self
    }

    /// An RS256-signed JWT assertion issued at `now` for [`DEVSTORAGE_READ_WRITE`], addressed
    /// to the token endpoint
    fn assertion(&self, now: SystemTime) -> Result<Secret, TokenError> {
        let issued = now
            .duration_since(UNIX_EPOCH)
            .map_err(|_| TokenError::fatal("the system clock is before 1970"))?
            .as_secs();
        let mut header = json!({ "alg": "RS256", "typ": "JWT" });
        if let Some(kid) = &self.private_key_id {
            header["kid"] = Value::String(kid.clone());
        }
        let claims = json!({
            "iss": self.client_email,
            "scope": DEVSTORAGE_READ_WRITE,
            "aud": self.token_endpoint.0.as_str(),
            "iat": issued,
            "exp": issued + ASSERTION_LIFETIME.as_secs(),
        });
        let signing_input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let mut signature = vec![0u8; self.key.public().modulus_len()];
        self.key
            .sign(
                &RSA_PKCS1_SHA256,
                &SystemRandom::new(),
                signing_input.as_bytes(),
                &mut signature,
            )
            .map_err(|_| TokenError::fatal("signing the service account assertion failed"))?;
        Ok(Secret::new(format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(signature)
        )))
    }
}

/// A user's OAuth client and refresh token, as `gcloud auth application-default login` saves
pub struct AuthorizedUser {
    client_id: String,
    client_secret: Secret,
    refresh_token: Secret,
    token_endpoint: TokenEndpoint,
}

impl fmt::Debug for AuthorizedUser {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthorizedUser")
            .field("client_id", &self.client_id)
            .field("token_endpoint", &self.token_endpoint)
            .finish_non_exhaustive()
    }
}

impl AuthorizedUser {
    /// Sends token exchanges to `endpoint` instead of the file's `token_uri`
    pub fn with_token_endpoint(mut self, endpoint: TokenEndpoint) -> Self {
        self.token_endpoint = endpoint;
        self
    }
}

/// A parsed Google credentials JSON file
#[derive(Debug)]
pub enum CredentialsFile {
    /// `"type": "service_account"`
    ServiceAccount(Box<ServiceAccountKey>),
    /// `"type": "authorized_user"`
    AuthorizedUser(AuthorizedUser),
}

/// What kind of credentials a file held, for a progress line
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CredentialKind {
    /// A service account key, with the account's email
    ServiceAccount {
        /// The service account's email
        client_email: String,
    },
    /// A user's refresh token
    AuthorizedUser,
}

impl fmt::Display for CredentialKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ServiceAccount { client_email } => write!(f, "service account {client_email}"),
            Self::AuthorizedUser => f.write_str("user credentials"),
        }
    }
}

impl CredentialsFile {
    /// Parses a credentials file's JSON; errors name the field at fault, never its value
    pub fn from_json(text: &str) -> Result<Self> {
        let value: Value = serde_json::from_str(text)
            .map_err(|err| eyre!("credentials are not valid JSON (line {})", err.line()))?;
        let Value::Object(fields) = value else {
            bail!("credentials must be a JSON object");
        };
        let token_endpoint = match optional_str(&fields, "token_uri")? {
            Some(raw) => TokenEndpoint::https(raw)?,
            None => TokenEndpoint::google(),
        };
        match required_str(&fields, "type")? {
            "service_account" => {
                let pem = required_str(&fields, "private_key")?;
                let key = rsa_key_from_pem(pem)
                    .map_err(|err| eyre!("service account private_key: {err}"))?;
                Ok(Self::ServiceAccount(Box::new(ServiceAccountKey {
                    client_email: required_str(&fields, "client_email")?.to_string(),
                    private_key_id: optional_str(&fields, "private_key_id")?.map(str::to_string),
                    key,
                    token_endpoint,
                })))
            }
            "authorized_user" => Ok(Self::AuthorizedUser(AuthorizedUser {
                client_id: required_str(&fields, "client_id")?.to_string(),
                client_secret: Secret::new(required_str(&fields, "client_secret")?),
                refresh_token: Secret::new(required_str(&fields, "refresh_token")?),
                token_endpoint,
            })),
            _ => bail!(
                "unsupported credential type; use a service_account key or authorized_user credentials"
            ),
        }
    }

    /// Reads and parses a credentials file
    pub fn from_path(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|err| eyre!("cannot read {}: {err}", path.display()))?;
        Self::from_json(&text).map_err(|err| eyre!("{}: {err}", path.display()))
    }

    /// What kind of credentials these are
    pub fn kind(&self) -> CredentialKind {
        match self {
            Self::ServiceAccount(key) => CredentialKind::ServiceAccount {
                client_email: key.client_email.clone(),
            },
            Self::AuthorizedUser(_) => CredentialKind::AuthorizedUser,
        }
    }

    /// Sends token exchanges to `endpoint` instead of the file's `token_uri`
    pub fn with_token_endpoint(self, endpoint: TokenEndpoint) -> Self {
        match self {
            Self::ServiceAccount(key) => {
                Self::ServiceAccount(Box::new(key.with_token_endpoint(endpoint)))
            }
            Self::AuthorizedUser(user) => Self::AuthorizedUser(user.with_token_endpoint(endpoint)),
        }
    }
}

fn required_str<'a>(fields: &'a Map<String, Value>, name: &str) -> Result<&'a str> {
    optional_str(fields, name)?.ok_or_else(|| eyre!("credentials need a non-empty {name:?}"))
}

fn optional_str<'a>(fields: &'a Map<String, Value>, name: &str) -> Result<Option<&'a str>> {
    match fields.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if text.is_empty() => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        Some(_) => bail!("credentials field {name:?} must be a string"),
    }
}

/// The GCE/GKE metadata server
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetadataServer {
    token_url: Url,
}

impl Default for MetadataServer {
    fn default() -> Self {
        Self::new(&format!("http://{DEFAULT_METADATA_HOST}")).expect("constant URL")
    }
}

impl MetadataServer {
    /// The server at `base`, `http(s)://host[:port]`
    pub fn new(base: &str) -> Result<Self> {
        let base = endpoint_url(base, "metadata server URL")?;
        if base.path() != "/" {
            bail!("metadata server URL must be http(s)://host[:port]");
        }
        Ok(Self {
            token_url: base.join(METADATA_TOKEN_PATH).expect("relative path"),
        })
    }

    /// The server `GCE_METADATA_HOST` (`host[:port]`) names, [`DEFAULT_METADATA_HOST`] when it
    /// is unset
    pub fn from_env(env: &dyn Fn(&str) -> Option<String>) -> Result<Self> {
        match non_empty(env, "GCE_METADATA_HOST") {
            Some(host) if host.contains("://") => Self::new(&host),
            Some(host) => Self::new(&format!("http://{host}")),
            None => Ok(Self::default()),
        }
    }

    /// The default service account's token URL
    pub fn token_url(&self) -> &Url {
        &self.token_url
    }
}

/// Where a refreshing provider gets its tokens
enum TokenSource {
    ServiceAccount(Box<ServiceAccountKey>),
    AuthorizedUser(AuthorizedUser),
    Metadata(MetadataServer),
}

/// A token and how long it lives from when it was asked for
struct IssuedToken {
    token: BearerToken,
    lifetime: Duration,
}

/// A cached token and its two deadlines
struct CachedToken {
    token: BearerToken,
    /// From here on the next caller refreshes it
    refresh_at: Instant,
    /// From here on it is never handed out
    expires_at: Instant,
}

/// Where a cached token is in its life
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Freshness {
    /// Before its refresh deadline
    Fresh,
    /// Due for a refresh but still accepted
    Due,
    /// Past its expiry
    Expired,
}

impl CachedToken {
    /// Caches `issued`, asked for at `requested`: refreshed [`REFRESH_MARGIN`] before expiry,
    /// or halfway through a token that lives under twice that
    fn new(issued: IssuedToken, requested: Instant) -> Self {
        let margin = REFRESH_MARGIN.min(issued.lifetime / 2);
        Self {
            token: issued.token,
            refresh_at: requested + (issued.lifetime - margin),
            expires_at: requested + issued.lifetime,
        }
    }

    fn freshness(&self, now: Instant) -> Freshness {
        if now < self.refresh_at {
            Freshness::Fresh
        } else if now < self.expires_at {
            Freshness::Due
        } else {
            Freshness::Expired
        }
    }
}

/// Each attempt owns its result, even when a later attempt starts before all waiters wake
#[derive(Default)]
struct RefreshFlight {
    result: OnceCell<Result<BearerToken, TokenError>>,
    refused: Mutex<Vec<BearerToken>>,
}

impl RefreshFlight {
    fn refusals(&self) -> MutexGuard<'_, Vec<BearerToken>> {
        self.refused.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Default)]
struct RefreshState {
    cached: Option<CachedToken>,
    /// Only waiting callers keep the flight and its refusals alive
    flight: Weak<RefreshFlight>,
}

impl RefreshState {
    fn lookup(&self, refused: Option<&BearerToken>) -> Option<BearerToken> {
        let cached = self.cached.as_ref()?;
        let freshness = cached.freshness(Instant::now());
        let usable = match refused {
            Some(token) => token != &cached.token && freshness != Freshness::Expired,
            None => freshness == Freshness::Fresh,
        };
        usable.then(|| cached.token.clone())
    }

    fn join(&mut self, refused: Option<&BearerToken>) -> Arc<RefreshFlight> {
        let flight = self.flight.upgrade().unwrap_or_else(|| {
            let flight = Arc::new(RefreshFlight::default());
            self.flight = Arc::downgrade(&flight);
            flight
        });
        if let Some(token) = refused {
            self.cached = None;
            let mut refusals = flight.refusals();
            if !refusals.contains(token) {
                refusals.push(token.clone());
            }
        }
        flight
    }

    fn complete(
        &mut self,
        result: Result<IssuedToken, TokenError>,
        requested: Instant,
    ) -> Result<BearerToken, TokenError> {
        self.flight = Weak::new();
        let now = Instant::now();
        let result = result.and_then(|issued| {
            let cached = CachedToken::new(issued, requested);
            if now >= cached.expires_at {
                return Err(TokenError::transient(
                    "the token expired before the endpoint replied",
                ));
            }
            Ok(cached)
        });
        match result {
            Ok(cached) => {
                let token = cached.token.clone();
                self.cached = Some(cached);
                Ok(token)
            }
            Err(error) => {
                if let Some(cached) = &mut self.cached
                    && now < cached.expires_at
                {
                    cached.refresh_at = (now + REFRESH_RETRY).min(cached.expires_at);
                    return Ok(cached.token.clone());
                }
                Err(error)
            }
        }
    }
}

/// One cached token shared by every caller, refreshed by one caller at a time
#[derive(Default)]
struct TokenCache {
    refresh: Mutex<RefreshState>,
}

impl TokenCache {
    fn state(&self) -> MutexGuard<'_, RefreshState> {
        self.refresh.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(feature = "gcs-grpc")]
    fn invalidate(&self, refused: &BearerToken) {
        let mut state = self.state();
        if state
            .cached
            .as_ref()
            .is_some_and(|cached| &cached.token == refused)
        {
            state.cached = None;
        }
        if let Some(flight) = state.flight.upgrade() {
            let mut refusals = flight.refusals();
            if !refusals.contains(refused) {
                refusals.push(refused.clone());
            }
        }
    }

    /// A refusal invalidates even the fallback of a proactive refresh already in progress
    async fn get<F, Fut>(
        &self,
        refused: Option<&BearerToken>,
        fetch: F,
    ) -> Result<BearerToken, TokenError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<IssuedToken, TokenError>>,
    {
        let flight = {
            let mut state = self.state();
            if let Some(token) = state.lookup(refused) {
                return Ok(token);
            }
            state.join(refused)
        };
        flight
            .result
            .get_or_init(|| async {
                let mut replacing = !flight.refusals().is_empty();
                loop {
                    let requested = Instant::now();
                    let mut result = fetch().await;
                    let mut state = self.state();
                    if let Ok(issued) = &result
                        && flight.refusals().contains(&issued.token)
                    {
                        if !replacing {
                            replacing = true;
                            continue;
                        }
                        result = Err(TokenError::fatal(
                            "the token endpoint returned the same token rejected with HTTP 401",
                        ));
                    }
                    return state.complete(result, requested);
                }
            })
            .await
            .clone()
    }
}

/// A provider that fetches and caches tokens from one source
struct Refreshing {
    #[cfg(feature = "gcs-grpc")]
    bound_cache: std::sync::OnceLock<TokenCache>,
    #[cfg(feature = "gcs-grpc")]
    closed: tokio::sync::watch::Sender<()>,
    source: TokenSource,
    http: reqwest::Client,
    cache: TokenCache,
}

impl Refreshing {
    fn new(source: TokenSource) -> Result<Self> {
        let builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(TOKEN_REQUEST_TIMEOUT)
            .user_agent(concat!("blob-beam/", env!("CARGO_PKG_VERSION")));
        // the metadata server is link-local, so a proxy can never reach it
        let builder = match source {
            TokenSource::Metadata(_) => builder.no_proxy(),
            TokenSource::ServiceAccount(_) | TokenSource::AuthorizedUser(_) => builder,
        };
        let http = builder
            .build()
            .map_err(|err| eyre!("building the token client: {}", describe_reqwest(err)))?;
        Ok(Self {
            source,
            http,
            cache: TokenCache::default(),
            #[cfg(feature = "gcs-grpc")]
            bound_cache: std::sync::OnceLock::new(),
            #[cfg(feature = "gcs-grpc")]
            closed: tokio::sync::watch::channel(()).0,
        })
    }

    async fn fetch(&self) -> Result<IssuedToken, TokenError> {
        match &self.source {
            TokenSource::ServiceAccount(key) => {
                let assertion = key.assertion(SystemTime::now())?;
                post_form(
                    &self.http,
                    &key.token_endpoint,
                    &[
                        ("grant_type", JWT_BEARER_GRANT),
                        ("assertion", assertion.expose()),
                    ],
                )
                .await
            }
            TokenSource::AuthorizedUser(user) => {
                post_form(
                    &self.http,
                    &user.token_endpoint,
                    &[
                        ("grant_type", "refresh_token"),
                        ("client_id", &user.client_id),
                        ("client_secret", user.client_secret.expose()),
                        ("refresh_token", user.refresh_token.expose()),
                    ],
                )
                .await
            }
            TokenSource::Metadata(server) => {
                metadata_token(&self.http, server, TOKEN_REQUEST_TIMEOUT).await
            }
        }
    }
}

#[derive(Clone)]
enum ProviderKind {
    Static(BearerToken),
    Refreshing(Arc<Refreshing>),
}

/// Hands out OAuth 2.0 access tokens for Google Cloud: one fixed token, or tokens fetched from
/// a service account key, user credentials or the metadata server, cached and refreshed
/// on demand; cloning is cheap and clones share one cache
#[derive(Clone)]
pub struct GcsTokenProvider {
    id: Arc<ProviderId>,
    inner: ProviderKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Provenance {
    DefaultGce,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ProviderId {
    serial: u64,
    provenance: Provenance,
}

impl ProviderId {
    fn new(provenance: Provenance) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let serial = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .expect("provider IDs exhausted");
        Self { serial, provenance }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum GcsCredentialKey {
    Unsigned,
    Provider(ProviderId),
}

impl GcsCredentialKey {
    pub(crate) fn of(provider: Option<&GcsTokenProvider>) -> Self {
        provider.map_or(Self::Unsigned, |p| Self::Provider(*p.id))
    }
}

impl fmt::Debug for GcsTokenProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match &self.inner {
            ProviderKind::Static(_) => "static",
            ProviderKind::Refreshing(refreshing) => match &refreshing.source {
                TokenSource::ServiceAccount(_) => "service_account",
                TokenSource::AuthorizedUser(_) => "authorized_user",
                TokenSource::Metadata(_) => "metadata",
            },
        };
        f.debug_struct("GcsTokenProvider")
            .field("kind", &kind)
            .finish_non_exhaustive()
    }
}

impl GcsTokenProvider {
    pub(crate) fn is_default_gce(&self) -> bool {
        self.id.provenance == Provenance::DefaultGce
    }

    pub(crate) fn lifetime(&self) -> Weak<ProviderId> {
        Arc::downgrade(&self.id)
    }

    /// A provider of one token that never refreshes; a server refusing it fails the request
    pub fn static_token(token: BearerToken) -> Self {
        Self {
            id: Arc::new(ProviderId::new(Provenance::Other)),
            inner: ProviderKind::Static(token),
        }
    }

    /// Tokens from a service account key or user credentials
    pub fn from_credentials(credentials: CredentialsFile) -> Result<Self> {
        Self::refreshing(match credentials {
            CredentialsFile::ServiceAccount(key) => TokenSource::ServiceAccount(key),
            CredentialsFile::AuthorizedUser(user) => TokenSource::AuthorizedUser(user),
        })
    }

    /// Tokens for the default service account from the metadata server, which must answer
    pub fn metadata(server: MetadataServer) -> Result<Self> {
        Self::refreshing(TokenSource::Metadata(server))
    }

    fn refreshing(source: TokenSource) -> Result<Self> {
        Ok(Self {
            id: Arc::new(ProviderId::new(Provenance::Other)),
            inner: ProviderKind::Refreshing(Arc::new(Refreshing::new(source)?)),
        })
    }

    /// The cached token or a shared refresh within [`REFRESH_MARGIN`] of expiry, or halfway
    /// through a shorter lifetime. A failed refresh can reuse an unexpired, unrefused token
    pub async fn token(&self) -> Result<BearerToken, TokenError> {
        match &self.inner {
            ProviderKind::Static(token) => Ok(token.clone()),
            ProviderKind::Refreshing(refreshing) => {
                refreshing.cache.get(None, || refreshing.fetch()).await
            }
        }
    }

    /// A replacement for `refused`, a token a server just answered `401` to: the token another
    /// caller already fetched in its place, else a new one. If a refresh already in progress
    /// returns the refused token, callers share one replacement attempt. `None` for a static
    /// token, which cannot be replaced
    pub async fn force_refresh(
        &self,
        refused: &BearerToken,
    ) -> Result<Option<BearerToken>, TokenError> {
        match &self.inner {
            ProviderKind::Static(_) => Ok(None),
            ProviderKind::Refreshing(refreshing) => refreshing
                .cache
                .get(Some(refused), || refreshing.fetch())
                .await
                .map(Some),
        }
    }

    /// Whether [`GcsTokenProvider::force_refresh`] can give a new token
    pub fn is_refreshable(&self) -> bool {
        matches!(self.inner, ProviderKind::Refreshing(_))
    }
}

async fn metadata_token(
    http: &reqwest::Client,
    server: &MetadataServer,
    timeout: Duration,
) -> Result<IssuedToken, TokenError> {
    let unavailable = |reason: String| TokenError {
        kind: TokenErrorKind::MetadataUnavailable,
        message: format!("metadata server token request failed: {reason}"),
    };
    let response = http
        .get(server.token_url.clone())
        .header("Metadata-Flavor", "Google")
        .timeout(timeout)
        .send()
        .await
        .map_err(|err| unavailable(describe_reqwest(err)))?;
    let flavor = response
        .headers()
        .get("metadata-flavor")
        .and_then(|value| value.to_str().ok());
    if flavor != Some("Google") {
        return Err(unavailable(
            "the reply did not come from a metadata server".into(),
        ));
    }
    let status = response.status();
    if status == StatusCode::NOT_FOUND {
        return Err(TokenError {
            kind: TokenErrorKind::NoServiceAccount,
            message: "the metadata server has no default service account".into(),
        });
    }
    read_token_reply(response, "metadata server token request").await
}

async fn post_form(
    http: &reqwest::Client,
    endpoint: &TokenEndpoint,
    pairs: &[(&str, &str)],
) -> Result<IssuedToken, TokenError> {
    let body = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    let response = http
        .post(endpoint.0.clone())
        .header("content-type", "application/x-www-form-urlencoded")
        .header("accept", "application/json")
        .body(body)
        .send()
        .await
        .map_err(|err| {
            TokenError::transient(format!(
                "token request to {endpoint} failed: {}",
                describe_reqwest(err)
            ))
        })?;
    read_token_reply(response, &format!("token request to {endpoint}")).await
}

/// Reads a token endpoint's reply: the token on `200`, else an error carrying the status and
/// a recognized OAuth error code, never text from the response
async fn read_token_reply(
    response: reqwest::Response,
    context: &str,
) -> Result<IssuedToken, TokenError> {
    let status = response.status();
    let body = read_token_body(response, context).await;
    if status == StatusCode::OK {
        return parse_token(&body?)
            .map_err(|reason| TokenError::fatal(format!("{context}: {reason}")));
    }
    let mut message = format!("{context} returned {status}");
    if let Ok(body) = body
        && let Some(detail) = oauth_error(&body)
    {
        message.push_str(&format!(" ({detail})"));
    }
    Err(if is_retryable_status(status) {
        TokenError::transient(message)
    } else {
        TokenError::fatal(message)
    })
}

async fn read_token_body(
    mut response: reqwest::Response,
    context: &str,
) -> Result<Vec<u8>, TokenError> {
    let mut body = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if body.len() + chunk.len() > TOKEN_RESPONSE_LIMIT {
                    return Err(TokenError::fatal(format!(
                        "{context} returned more than {TOKEN_RESPONSE_LIMIT} bytes"
                    )));
                }
                body.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(err) => {
                return Err(TokenError::transient(format!(
                    "{context}: reading the reply failed: {}",
                    describe_reqwest(err)
                )));
            }
        }
    }
    Ok(body)
}

/// Parses a `200` token reply; the reasons never quote the body
fn parse_token(body: &[u8]) -> Result<IssuedToken, &'static str> {
    let Ok(Value::Object(fields)) = serde_json::from_slice::<Value>(body) else {
        return Err("the reply is not a JSON object");
    };
    let Some(Value::String(raw)) = fields.get("access_token") else {
        return Err("the reply has no access_token");
    };
    let token = BearerToken::parse(raw)
        .map_err(|_| "the access_token is not a valid Authorization header value")?;
    match fields.get("token_type") {
        None | Some(Value::Null) => {}
        Some(Value::String(kind)) if kind.eq_ignore_ascii_case("bearer") => {}
        Some(_) => return Err("the token_type is not Bearer"),
    }
    let lifetime = match fields.get("expires_in") {
        None | Some(Value::Null) => DEFAULT_LIFETIME,
        Some(Value::Number(seconds)) => seconds
            .as_u64()
            .map(Duration::from_secs)
            .ok_or("expires_in is not a whole number of seconds")?,
        Some(Value::String(seconds)) => seconds
            .parse()
            .map(Duration::from_secs)
            .map_err(|_| "expires_in is not a whole number of seconds")?,
        Some(_) => return Err("expires_in is not a whole number of seconds"),
    };
    Ok(IssuedToken {
        token,
        lifetime: lifetime.min(MAX_LIFETIME),
    })
}

/// Only local labels can reach diagnostics, even if the endpoint echoes a credential
fn oauth_error(body: &[u8]) -> Option<&'static str> {
    const CODES: &[&str] = &[
        "invalid_request",
        "invalid_client",
        "invalid_grant",
        "unauthorized_client",
        "unsupported_grant_type",
        "invalid_scope",
        "access_denied",
        "server_error",
        "temporarily_unavailable",
    ];
    let reply = serde_json::from_slice::<Value>(body).ok()?;
    let code = reply.get("error")?.as_str()?;
    CODES.iter().copied().find(|known| *known == code)
}

/// The metadata server's default service account, looked for on first use: its tokens when it
/// answers, unsigned requests when nothing does. Cloning is cheap and clones share the outcome
#[derive(Clone)]
pub struct MetadataProbe {
    inner: Arc<ProbeState>,
}

impl fmt::Debug for MetadataProbe {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MetadataProbe")
            .field("server", &self.inner.server)
            .finish_non_exhaustive()
    }
}

struct ProbeState {
    id: Arc<ProviderId>,
    server: MetadataServer,
    refreshing: OnceCell<Arc<Refreshing>>,
    outcome: Mutex<ProbeOutcome>,
}

enum ProbeOutcome {
    Unchecked,
    Checking(Arc<ProbeMode>),
    Unsigned {
        retry_at: Instant,
        next_delay: Duration,
    },
    Found,
}

impl ProbeOutcome {
    fn unsigned(delay: Duration) -> Self {
        Self::Unsigned {
            retry_at: Instant::now() + delay,
            next_delay: (delay * 2).min(MAX_METADATA_PROBE_RETRY),
        }
    }
}

#[derive(Clone, Copy)]
enum ProbeMode {
    Discover { delay: Duration },
    Refresh,
}

impl MetadataProbe {
    /// A probe of `server`, sent on the first [`MetadataProbe::provider`] call
    pub fn new(server: MetadataServer) -> Self {
        Self::with_provenance(server, Provenance::Other)
    }

    fn with_provenance(server: MetadataServer, provenance: Provenance) -> Self {
        Self {
            inner: Arc::new(ProbeState {
                id: Arc::new(ProviderId::new(provenance)),
                server,
                refreshing: OnceCell::new(),
                outcome: Mutex::new(ProbeOutcome::Unchecked),
            }),
        }
    }

    /// The metadata server's token provider, `None` when no metadata server answered within
    /// two seconds or it has no service account. If the account disappears, unsigned requests
    /// resume once no usable token remains. After discovery, connection failures remain
    /// retryable errors. Concurrent callers share one probe. After
    /// an unsigned result the next check waits ten seconds. The delay doubles with each
    /// miss up to five minutes. A server error is returned to the callers and the next
    /// call probes again immediately
    pub async fn provider(&self) -> Result<Option<GcsTokenProvider>, TokenError> {
        Ok(self.resolve(None).await?.map(|(provider, _)| provider))
    }

    fn outcome(&self) -> MutexGuard<'_, ProbeOutcome> {
        self.inner
            .outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    async fn resolve(
        &self,
        refused: Option<&BearerToken>,
    ) -> Result<Option<(GcsTokenProvider, BearerToken)>, TokenError> {
        let attempt = {
            let mut state = self.outcome();
            let attempt = match &*state {
                ProbeOutcome::Found => Arc::new(ProbeMode::Refresh),
                ProbeOutcome::Unsigned { retry_at, .. } if Instant::now() < *retry_at => {
                    return Ok(None);
                }
                ProbeOutcome::Checking(attempt) => attempt.clone(),
                ProbeOutcome::Unchecked => Arc::new(ProbeMode::Discover {
                    delay: METADATA_PROBE_RETRY,
                }),
                ProbeOutcome::Unsigned { next_delay, .. } => {
                    Arc::new(ProbeMode::Discover { delay: *next_delay })
                }
            };
            *state = ProbeOutcome::Checking(attempt.clone());
            attempt
        };
        let result = self.probe(*attempt, refused).await;
        let mut state = self.outcome();
        if matches!(&*state, ProbeOutcome::Checking(active) if Arc::ptr_eq(active, &attempt)) {
            *state = match (&result, *attempt) {
                (Ok(Some(_)), _) | (Err(_), ProbeMode::Refresh) => ProbeOutcome::Found,
                (Ok(None), ProbeMode::Refresh) => ProbeOutcome::unsigned(METADATA_PROBE_RETRY),
                (Ok(None), ProbeMode::Discover { delay }) => ProbeOutcome::unsigned(delay),
                (Err(_), ProbeMode::Discover { .. }) => ProbeOutcome::Unchecked,
            };
        }
        result
    }

    /// Registers a refusal directly with the token cache even during a shared probe
    pub(crate) async fn replace(
        &self,
        refused: &BearerToken,
    ) -> Result<Option<BearerToken>, TokenError> {
        Ok(self.resolve(Some(refused)).await?.map(|(_, token)| token))
    }

    async fn probe(
        &self,
        mode: ProbeMode,
        refused: Option<&BearerToken>,
    ) -> Result<Option<(GcsTokenProvider, BearerToken)>, TokenError> {
        let server = &self.inner.server;
        let timeout = match mode {
            ProbeMode::Discover { .. } => METADATA_PROBE_TIMEOUT,
            ProbeMode::Refresh => TOKEN_REQUEST_TIMEOUT,
        };
        let refreshing = self
            .inner
            .refreshing
            .get_or_try_init(|| async {
                Refreshing::new(TokenSource::Metadata(server.clone()))
                    .map(Arc::new)
                    .map_err(|err| TokenError::fatal(err.to_string()))
            })
            .await?;
        let result = refreshing
            .cache
            .get(refused, || {
                metadata_token(&refreshing.http, server, timeout)
            })
            .await;
        match result {
            Ok(token) => Ok(Some((
                GcsTokenProvider {
                    id: self.inner.id.clone(),
                    inner: ProviderKind::Refreshing(refreshing.clone()),
                },
                token,
            ))),
            Err(TokenError {
                kind: TokenErrorKind::NoServiceAccount,
                ..
            }) => Ok(None),
            Err(TokenError {
                kind: TokenErrorKind::MetadataUnavailable,
                ..
            }) if matches!(mode, ProbeMode::Discover { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }
}

/// Where a request's bearer token comes from
#[derive(Clone, Debug)]
pub enum BearerAuth {
    /// Always a token from this provider
    Provider(GcsTokenProvider),
    /// The metadata server's tokens when available, else no `Authorization`
    MetadataOrUnsigned(MetadataProbe),
}

impl BearerAuth {
    /// Resolves this request's token with a single cache lookup
    pub(crate) async fn token(&self) -> Result<Option<BearerToken>, TokenError> {
        match self {
            Self::Provider(provider) => provider.token().await.map(Some),
            Self::MetadataOrUnsigned(probe) => {
                Ok(probe.resolve(None).await?.map(|(_, token)| token))
            }
        }
    }

    /// The provider to take this request's token from, `None` for an unsigned request
    pub async fn provider(&self) -> Result<Option<GcsTokenProvider>, TokenError> {
        match self {
            Self::Provider(provider) => Ok(Some(provider.clone())),
            Self::MetadataOrUnsigned(probe) => probe.provider().await,
        }
    }
}

/// How `gs://` requests authenticate
#[derive(Clone, Debug, Default)]
pub enum GcsAuth {
    /// No `Authorization` header (public buckets)
    #[default]
    Unsigned,
    /// `Authorization: Bearer ...`, fetched for each request attempt
    Bearer(BearerAuth),
}

impl GcsAuth {
    /// One fixed token that never refreshes
    pub fn static_token(token: BearerToken) -> Self {
        Self::Bearer(BearerAuth::Provider(GcsTokenProvider::static_token(token)))
    }

    /// Finds credentials the way Google's Application Default Credentials do, reading the
    /// environment through `env`:
    ///
    /// 1. `GOOGLE_OAUTH_ACCESS_TOKEN`: that token, never refreshed
    /// 2. `GOOGLE_APPLICATION_CREDENTIALS`: the service account key or user credentials file it
    ///    names; a missing, unreadable or unsupported file is an error
    /// 3. gcloud's `application_default_credentials.json` in `$CLOUDSDK_CONFIG`, else
    ///    `$HOME/.config/gcloud`, when it exists; an unreadable or bad file is an error
    /// 4. The metadata server (`GCE_METADATA_HOST`, else [`DEFAULT_METADATA_HOST`]), asked on
    ///    the first request, with unsigned requests when it does not answer; `NO_GCE_CHECK=true`
    ///    skips it for unsigned requests at once
    ///
    /// Only files are read here; nothing goes over the network until a request needs a token
    pub fn discover(env: &dyn Fn(&str) -> Option<String>) -> Result<DiscoveredGcsAuth> {
        if let Some(token) = non_empty(env, "GOOGLE_OAUTH_ACCESS_TOKEN") {
            let token = BearerToken::parse(&token)
                .map_err(|_| eyre!("GOOGLE_OAUTH_ACCESS_TOKEN is not a valid bearer token"))?;
            return Ok(DiscoveredGcsAuth {
                auth: Self::static_token(token),
                origin: GcsCredentialOrigin::AccessTokenEnv,
            });
        }
        if let Some(path) = non_empty(env, "GOOGLE_APPLICATION_CREDENTIALS") {
            let path = PathBuf::from(path);
            let credentials = CredentialsFile::from_path(&path)
                .map_err(|err| eyre!("GOOGLE_APPLICATION_CREDENTIALS: {err}"))?;
            return Self::from_file(credentials, |kind| {
                GcsCredentialOrigin::ApplicationCredentialsEnv { path, kind }
            });
        }
        if let Some(path) = gcloud_adc_path(env) {
            match std::fs::read_to_string(&path) {
                Ok(text) => {
                    let credentials = CredentialsFile::from_json(&text)
                        .map_err(|err| eyre!("{}: {err}", path.display()))?;
                    return Self::from_file(credentials, |kind| GcsCredentialOrigin::GcloudAdc {
                        path,
                        kind,
                    });
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => bail!("cannot read {}: {err}", path.display()),
            }
        }
        if non_empty(env, "NO_GCE_CHECK").is_some_and(|value| value.eq_ignore_ascii_case("true")) {
            return Ok(DiscoveredGcsAuth {
                auth: Self::Unsigned,
                origin: GcsCredentialOrigin::Unsigned,
            });
        }
        let host = env("GCE_METADATA_HOST");
        let provenance = if host.is_none() {
            Provenance::DefaultGce
        } else {
            Provenance::Other
        };
        let server = MetadataServer::from_env(&|_| host.clone())?;
        Ok(DiscoveredGcsAuth {
            auth: Self::Bearer(BearerAuth::MetadataOrUnsigned(
                MetadataProbe::with_provenance(server.clone(), provenance),
            )),
            origin: GcsCredentialOrigin::MetadataServerOrUnsigned(server),
        })
    }

    fn from_file(
        credentials: CredentialsFile,
        origin: impl FnOnce(CredentialKind) -> GcsCredentialOrigin,
    ) -> Result<DiscoveredGcsAuth> {
        let kind = credentials.kind();
        Ok(DiscoveredGcsAuth {
            auth: Self::Bearer(BearerAuth::Provider(GcsTokenProvider::from_credentials(
                credentials,
            )?)),
            origin: origin(kind),
        })
    }
}

/// gcloud's application default credentials file
fn gcloud_adc_path(env: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    const FILE: &str = "application_default_credentials.json";
    if let Some(config) = non_empty(env, "CLOUDSDK_CONFIG") {
        return Some(PathBuf::from(config).join(FILE));
    }
    non_empty(env, "HOME").map(|home| PathBuf::from(home).join(".config/gcloud").join(FILE))
}

fn non_empty(env: &dyn Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    env(name).filter(|value| !value.is_empty())
}

/// What [`GcsAuth::discover`] found
#[derive(Clone, Debug)]
pub struct DiscoveredGcsAuth {
    /// How requests authenticate
    pub auth: GcsAuth,
    /// Where that came from
    pub origin: GcsCredentialOrigin,
}

/// Where `gs://` credentials came from, for a progress line; holds no secret
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GcsCredentialOrigin {
    /// `GOOGLE_OAUTH_ACCESS_TOKEN`
    AccessTokenEnv,
    /// The file `GOOGLE_APPLICATION_CREDENTIALS` names
    ApplicationCredentialsEnv {
        /// The file
        path: PathBuf,
        /// What it holds
        kind: CredentialKind,
    },
    /// gcloud's application default credentials file
    GcloudAdc {
        /// The file
        path: PathBuf,
        /// What it holds
        kind: CredentialKind,
    },
    /// The metadata server, when available
    MetadataServerOrUnsigned(MetadataServer),
    /// No credentials (`NO_GCE_CHECK=true` with nothing else found)
    Unsigned,
}

impl fmt::Display for GcsCredentialOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccessTokenEnv => {
                f.write_str("the access token in GOOGLE_OAUTH_ACCESS_TOKEN (not refreshed)")
            }
            Self::ApplicationCredentialsEnv { path, kind } => write!(
                f,
                "{kind} from {} (GOOGLE_APPLICATION_CREDENTIALS)",
                path.display()
            ),
            Self::GcloudAdc { path, kind } => write!(
                f,
                "{kind} from {} (gcloud application default credentials)",
                path.display()
            ),
            Self::MetadataServerOrUnsigned(server) => write!(
                f,
                "the metadata server's default service account if {} answers, else unsigned requests",
                server.token_url.host_str().unwrap_or(DEFAULT_METADATA_HOST)
            ),
            Self::Unsigned => f.write_str("unsigned requests (NO_GCE_CHECK)"),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_default_discovery_is_trusted() {
        let discover = |host: Option<&str>| {
            let auth = GcsAuth::discover(&|key| {
                if key == "GCE_METADATA_HOST" {
                    host.map(str::to_owned)
                } else {
                    None
                }
            })
            .unwrap()
            .auth;
            let GcsAuth::Bearer(BearerAuth::MetadataOrUnsigned(probe)) = auth else {
                panic!("expected metadata")
            };
            probe.inner.id.provenance
        };
        assert_eq!(discover(None), Provenance::DefaultGce);
        assert_eq!(discover(Some(DEFAULT_METADATA_HOST)), Provenance::Other);
        assert_eq!(
            MetadataProbe::new(MetadataServer::default())
                .inner
                .id
                .provenance,
            Provenance::Other
        );
    }

    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use ring::signature::{KeyPair, RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};

    use super::*;

    const PKCS8: &str = include_str!("../tests/fixtures/cf-test-pkcs8.pem");

    fn service_account_json(token_uri: Option<&str>) -> String {
        let mut value = json!({
            "type": "service_account",
            "project_id": "p",
            "private_key_id": "kid-1",
            "private_key": PKCS8,
            "client_email": "sa@p.iam.gserviceaccount.com",
            "client_id": "1",
        });
        if let Some(uri) = token_uri {
            value["token_uri"] = Value::String(uri.to_string());
        }
        value.to_string()
    }

    fn user_json() -> String {
        json!({
            "type": "authorized_user",
            "client_id": "cid.apps.googleusercontent.com",
            "client_secret": "CLIENTSECRET",
            "refresh_token": "1//REFRESHSECRET",
            "quota_project_id": "p",
        })
        .to_string()
    }

    fn env_of(pairs: &[(&str, String)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(name, value)| ((*name).to_string(), value.clone()))
            .collect();
        move |name: &str| map.get(name).cloned()
    }

    fn token(raw: &str) -> BearerToken {
        BearerToken::parse(raw).unwrap()
    }

    #[test]
    fn a_service_account_assertion_is_a_verifiable_rs256_jwt() {
        let CredentialsFile::ServiceAccount(key) =
            CredentialsFile::from_json(&service_account_json(None)).unwrap()
        else {
            panic!("not a service account");
        };
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let assertion = key.assertion(now).unwrap();
        let parts: Vec<&str> = assertion.expose().split('.').collect();
        assert_eq!(parts.len(), 3);
        let decode = |part: &str| -> Value {
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(part).unwrap()).unwrap()
        };
        assert_eq!(
            decode(parts[0]),
            json!({ "alg": "RS256", "typ": "JWT", "kid": "kid-1" })
        );
        assert_eq!(
            decode(parts[1]),
            json!({
                "iss": "sa@p.iam.gserviceaccount.com",
                "scope": DEVSTORAGE_READ_WRITE,
                "aud": GOOGLE_TOKEN_URI,
                "iat": 1_700_000_000u64,
                "exp": 1_700_003_600u64,
            })
        );
        let public = UnparsedPublicKey::new(
            &RSA_PKCS1_2048_8192_SHA256,
            key.key.public_key().as_ref().to_vec(),
        );
        let signature = URL_SAFE_NO_PAD.decode(parts[2]).unwrap();
        public
            .verify(format!("{}.{}", parts[0], parts[1]).as_bytes(), &signature)
            .expect("the signature verifies with the key's public half");
    }

    #[test]
    fn credentials_files_parse_strictly_and_never_echo_secrets() {
        let user = CredentialsFile::from_json(&user_json()).unwrap();
        assert_eq!(user.kind(), CredentialKind::AuthorizedUser);
        let debug = format!("{user:?}");
        assert!(
            !debug.contains("CLIENTSECRET") && !debug.contains("REFRESHSECRET"),
            "{debug}"
        );

        let account = CredentialsFile::from_json(&service_account_json(None)).unwrap();
        let debug = format!("{account:?}");
        assert!(
            !debug.contains("PRIVATE KEY") && !debug.contains("MII"),
            "{debug}"
        );
        assert_eq!(
            account.kind().to_string(),
            "service account sa@p.iam.gserviceaccount.com"
        );

        // an http token_uri in a file is refused; only an explicit override allows one
        let err = CredentialsFile::from_json(&service_account_json(Some("http://evil/token")))
            .unwrap_err()
            .to_string();
        assert!(err.contains("https"), "{err}");
        assert!(
            CredentialsFile::from_json(&service_account_json(Some("https://oauth2.example/token")))
                .is_ok()
        );

        let refused = |text: &str| CredentialsFile::from_json(text).unwrap_err().to_string();
        let err = refused(r#"{"type":"external_account","audience":"SECRETAUD"}"#);
        assert_eq!(err, refused(r#"{"type":"SECRET123"}"#));
        assert!(err.contains("service_account") && err.contains("authorized_user"));
        assert!(!err.contains("SECRETAUD"));
        // a value of the wrong type is named by field, never quoted
        let err = refused(
            r#"{"type":"authorized_user","client_id":"c","client_secret":["SECRETX"],"refresh_token":"r"}"#,
        );
        assert!(
            err.contains("client_secret") && !err.contains("SECRETX"),
            "{err}"
        );
        let err = refused(r#"{"type":"authorized_user","client_id":"c","client_secret":"s"}"#);
        assert!(err.contains("refresh_token"), "{err}");
        let err = refused(r#"{"type": "service_account", "private_key": "SECRETKEY"#);
        assert!(
            err.contains("not valid JSON") && !err.contains("SECRETKEY"),
            "{err}"
        );
        let err = refused(
            &json!({
                "type": "service_account",
                "private_key": "-----BEGIN PRIVATE KEY-----\nU0VDUkVUS0VZ\n-----END PRIVATE KEY-----\n",
                "client_email": "a@b",
            })
            .to_string(),
        );
        assert!(
            err.contains("private_key") && !err.contains("U0VDUkVUS0VZ"),
            "{err}"
        );
        // a hostile type string is not echoed
        let err = refused(r#"{"type":"ya29.SECRET TOKEN"}"#);
        assert!(!err.contains("SECRET"), "{err}");
    }

    #[test]
    fn token_endpoints_are_https_unless_explicitly_insecure() {
        assert!(TokenEndpoint::https("http://127.0.0.1:1/token").is_err());
        assert!(TokenEndpoint::https("https://u:p@h/token").is_err());
        assert!(TokenEndpoint::https("https://h/token?x=1").is_err());
        assert!(TokenEndpoint::insecure_http("http://127.0.0.1:1/token").is_ok());
        assert!(TokenEndpoint::insecure_http("ftp://h/token").is_err());
        assert_eq!(TokenEndpoint::google().to_string(), GOOGLE_TOKEN_URI);
    }

    #[test]
    fn token_replies_parse_into_tokens_and_lifetimes() {
        let issued =
            parse_token(br#"{"access_token":"ya29.abc","expires_in":3599,"token_type":"Bearer"}"#)
                .unwrap();
        assert_eq!(issued.token.expose(), "ya29.abc");
        assert_eq!(issued.lifetime, Duration::from_secs(3599));
        let issued = parse_token(br#"{"access_token":"t","expires_in":"120"}"#).unwrap();
        assert_eq!(issued.lifetime, Duration::from_secs(120));
        assert_eq!(
            parse_token(br#"{"access_token":"t"}"#).unwrap().lifetime,
            DEFAULT_LIFETIME
        );
        assert!(parse_token(br#"{"access_token":"a b"}"#).is_err());
        assert!(parse_token(br#"{"access_token":""}"#).is_err());
        assert!(parse_token(br#"{"access_token":"t","token_type":"mac"}"#).is_err());
        assert!(parse_token(br#"{"access_token":"t","expires_in":-1}"#).is_err());
        let huge = format!(r#"{{"access_token":"t","expires_in":{}}}"#, u64::MAX);
        assert_eq!(parse_token(huge.as_bytes()).unwrap().lifetime, MAX_LIFETIME);
        assert!(parse_token(b"not json").is_err());
    }

    #[test]
    fn oauth_errors_keep_only_safe_fields() {
        assert_eq!(
            oauth_error(br#"{"error":"invalid_grant","error_description":"Bad Request"}"#),
            Some("invalid_grant")
        );
        assert_eq!(oauth_error(br#"{"error":"secret"}"#), None);
        assert_eq!(
            oauth_error(br#"{"error":"bad\ncode","error_description":"x"}"#),
            None
        );
        assert_eq!(oauth_error(b"<html>SECRET</html>"), None);
    }

    #[test]
    fn refresh_deadlines_leave_a_margin_scaled_for_short_tokens() {
        let start = Instant::now();
        let cached = |seconds| {
            CachedToken::new(
                IssuedToken {
                    token: token("t"),
                    lifetime: Duration::from_secs(seconds),
                },
                start,
            )
        };
        let hour = cached(3600);
        assert_eq!(hour.refresh_at - start, Duration::from_secs(3300));
        assert_eq!(hour.expires_at - start, Duration::from_secs(3600));
        let short = cached(120);
        assert_eq!(short.refresh_at - start, Duration::from_secs(60));
        assert_eq!(short.freshness(start), Freshness::Fresh);
        assert_eq!(
            short.freshness(start + Duration::from_secs(60)),
            Freshness::Due
        );
        assert_eq!(
            short.freshness(start + Duration::from_secs(120)),
            Freshness::Expired
        );
        assert_eq!(cached(0).freshness(start), Freshness::Expired);
    }

    /// A fetch that counts its calls and hands out `t1`, `t2`, ... living `lifetime`
    async fn counting_fetch(
        calls: &AtomicUsize,
        lifetime: Duration,
        fail: bool,
    ) -> Result<IssuedToken, TokenError> {
        let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
        if fail {
            return Err(TokenError::transient("endpoint down"));
        }
        Ok(IssuedToken {
            token: token(&format!("t{call}")),
            lifetime,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_callers_share_one_refresh() {
        let cache = Arc::new(TokenCache::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..100)
            .map(|_| {
                let (cache, calls) = (cache.clone(), calls.clone());
                tokio::spawn(async move {
                    cache
                        .get(None, || {
                            counting_fetch(&calls, Duration::from_secs(3600), false)
                        })
                        .await
                        .unwrap()
                })
            })
            .collect();
        for task in tasks {
            assert_eq!(task.await.unwrap().expose(), "t1");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_token_refreshes_before_it_expires_and_survives_a_failed_refresh() {
        let cache = TokenCache::default();
        let calls = AtomicUsize::new(0);
        let lifetime = Duration::from_secs(3600);
        let counter = &calls;
        let get = |fail| cache.get(None, move || counting_fetch(counter, lifetime, fail));
        assert_eq!(get(false).await.unwrap().expose(), "t1");
        tokio::time::advance(Duration::from_secs(3200)).await;
        assert_eq!(get(false).await.unwrap().expose(), "t1");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // inside the margin: a failed refresh keeps the still-valid token and backs off
        tokio::time::advance(Duration::from_secs(150)).await;
        assert_eq!(get(true).await.unwrap().expose(), "t1");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(get(true).await.unwrap().expose(), "t1");
        assert_eq!(calls.load(Ordering::SeqCst), 2, "backing off");
        tokio::time::advance(REFRESH_RETRY).await;
        assert_eq!(get(false).await.unwrap().expose(), "t3");

        // past expiry a failed refresh is an error, not the stale token
        tokio::time::advance(lifetime + Duration::from_secs(1)).await;
        assert!(get(true).await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_token_is_replaced_once_however_many_callers_saw_it() {
        let cache = Arc::new(TokenCache::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let lifetime = Duration::from_secs(3600);
        let first = cache
            .get(None, || counting_fetch(&calls, lifetime, false))
            .await
            .unwrap();
        let tasks: Vec<_> = (0..50)
            .map(|_| {
                let (cache, calls, first) = (cache.clone(), calls.clone(), first.clone());
                tokio::spawn(async move {
                    cache
                        .get(Some(&first), || counting_fetch(&calls, lifetime, false))
                        .await
                        .unwrap()
                })
            })
            .collect();
        for task in tasks {
            assert_eq!(task.await.unwrap().expose(), "t2");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // a failed replacement drops the refused token, so the next caller fetches again
        let second = token("t2");
        assert!(
            cache
                .get(Some(&second), || counting_fetch(&calls, lifetime, true))
                .await
                .is_err()
        );
        assert_eq!(
            cache
                .get(None, || counting_fetch(&calls, lifetime, false))
                .await
                .unwrap()
                .expose(),
            "t4"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_refresh_rejects_every_token_refused_by_its_callers() {
        let cache = TokenCache::default();
        let calls = AtomicUsize::new(0);
        let fetch = || counting_fetch(&calls, DEFAULT_LIFETIME, false);
        let newer = token("t2");
        let older = token("t1");
        let (first, delayed, reader) = tokio::join!(biased;
            cache.get(Some(&newer), fetch),
            cache.get(Some(&older), fetch),
            cache.get(None, fetch),
        );
        for result in [first, delayed, reader] {
            assert!(result.unwrap_err().to_string().contains("401"));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get(None, fetch).await.unwrap().expose(), "t2");
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_reply_can_only_fall_back_to_a_valid_token() {
        let cache = TokenCache::default();
        let calls = AtomicUsize::new(0);
        let counter = &calls;
        let get = |lifetime| cache.get(None, move || counting_fetch(counter, lifetime, false));
        assert!(get(Duration::ZERO).await.is_err());
        let lifetime = Duration::from_secs(60);
        assert_eq!(get(lifetime).await.unwrap().expose(), "t2");
        tokio::time::advance(lifetime / 2).await;
        assert_eq!(get(Duration::from_millis(25)).await.unwrap().expose(), "t2");
        tokio::time::advance(lifetime / 2).await;
        assert!(get(Duration::from_millis(25)).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_replacement_keeps_refusals_only_while_waiters_remain() {
        for has_waiter in [false, true] {
            let cache = TokenCache::default();
            let calls = AtomicUsize::new(0);
            let refused = token("t1");
            cache.state().cached = Some(CachedToken::new(
                IssuedToken {
                    token: refused.clone(),
                    lifetime: DEFAULT_LIFETIME,
                },
                Instant::now(),
            ));
            let mut replacing = Box::pin(cache.get(Some(&refused), std::future::pending));
            assert!(futures::poll!(&mut replacing).is_pending());
            let fetch = || counting_fetch(&calls, DEFAULT_LIFETIME, false);
            let mut reader = Box::pin(cache.get(None, fetch));
            if has_waiter {
                assert!(futures::poll!(&mut reader).is_pending());
            }
            drop(replacing);
            if has_waiter {
                assert!(reader.await.unwrap_err().to_string().contains("401"));
            } else {
                assert_eq!(reader.await.unwrap(), refused);
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_during_refresh_discards_a_reissued_token() {
        let cache = TokenCache::default();
        let calls = AtomicUsize::new(0);
        let lifetime = Duration::from_secs(60);
        let first = token("t1");
        cache.state().cached = Some(CachedToken::new(
            IssuedToken {
                token: first.clone(),
                lifetime,
            },
            Instant::now(),
        ));
        tokio::time::advance(lifetime / 2).await;
        let fetch = || counting_fetch(&calls, lifetime, false);
        let (proactive, forced, other) = tokio::join!(biased;
            cache.get(None, fetch),
            cache.get(Some(&first), fetch),
            cache.get(Some(&first), fetch),
        );
        for result in [proactive, forced, other] {
            assert_eq!(result.unwrap().expose(), "t2");
        }
        assert_eq!(cache.get(None, fetch).await.unwrap().expose(), "t2");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_replacement_that_repeats_the_refused_token_fails_once() {
        let cache = TokenCache::default();
        let calls = AtomicUsize::new(0);
        let fetch = || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(IssuedToken {
                token: token("t1"),
                lifetime: Duration::from_secs(60),
            })
        };
        let error = cache.get(Some(&token("t1")), fetch).await.unwrap_err();
        assert!(error.to_string().contains("401"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get(None, fetch).await.unwrap().expose(), "t1");
        assert_eq!(cache.get(None, fetch).await.unwrap().expose(), "t1");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_delayed_refusal_uses_a_still_valid_replacement() {
        let cache = TokenCache::default();
        let calls = AtomicUsize::new(0);
        let lifetime = Duration::from_secs(60);
        let replacement = cache
            .get(None, || counting_fetch(&calls, lifetime, false))
            .await
            .unwrap();
        tokio::time::advance(lifetime - Duration::from_millis(75)).await;
        let result = cache
            .get(Some(&token("old")), || {
                counting_fetch(&calls, lifetime, true)
            })
            .await;
        assert_eq!(result.unwrap(), replacement);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_during_refresh_prevents_fallback_for_all_waiters() {
        let cache = TokenCache::default();
        let calls = AtomicUsize::new(0);
        let lifetime = Duration::from_secs(60);
        let first = cache
            .get(None, || counting_fetch(&calls, lifetime, false))
            .await
            .unwrap();
        tokio::time::advance(lifetime / 2).await;
        let failed = || counting_fetch(&calls, lifetime, true);
        let (proactive, forced) = tokio::join!(biased;
            cache.get(None, failed),
            cache.get(Some(&first), failed),
        );
        assert_eq!(proactive.unwrap_err().to_string(), "endpoint down");
        assert_eq!(forced.unwrap_err().to_string(), "endpoint down");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_static_provider_never_refreshes() {
        let provider = GcsTokenProvider::static_token(token("ya29.static"));
        assert!(!provider.is_refreshable());
        assert_eq!(provider.token().await.unwrap().expose(), "ya29.static");
        assert!(
            provider
                .force_refresh(&token("ya29.static"))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            format!("{provider:?}"),
            "GcsTokenProvider { kind: \"static\", .. }"
        );
    }

    #[test]
    fn discovery_follows_adc_order() {
        let dir = tempfile::tempdir().unwrap();
        let sa_path = dir.path().join("sa.json");
        std::fs::write(&sa_path, service_account_json(None)).unwrap();
        let gcloud = dir.path().join("gcloud");
        std::fs::create_dir(&gcloud).unwrap();
        std::fs::write(
            gcloud.join("application_default_credentials.json"),
            user_json(),
        )
        .unwrap();
        let home = dir.path().join("home");
        std::fs::create_dir_all(home.join(".config/gcloud")).unwrap();
        let sa = sa_path.display().to_string();
        let gcloud_dir = gcloud.display().to_string();
        let home_dir = home.display().to_string();

        let discover = |pairs: &[(&str, String)]| GcsAuth::discover(&env_of(pairs));

        // an access token wins over everything
        let found = discover(&[
            ("GOOGLE_OAUTH_ACCESS_TOKEN", "ya29.x".into()),
            ("GOOGLE_APPLICATION_CREDENTIALS", sa.clone()),
        ])
        .unwrap();
        assert_eq!(found.origin, GcsCredentialOrigin::AccessTokenEnv);

        let found = discover(&[
            ("GOOGLE_APPLICATION_CREDENTIALS", sa.clone()),
            ("CLOUDSDK_CONFIG", gcloud_dir.clone()),
        ])
        .unwrap();
        assert_eq!(
            found.origin,
            GcsCredentialOrigin::ApplicationCredentialsEnv {
                path: sa_path.clone(),
                kind: CredentialKind::ServiceAccount {
                    client_email: "sa@p.iam.gserviceaccount.com".into()
                },
            }
        );
        assert!(matches!(
            found.auth,
            GcsAuth::Bearer(BearerAuth::Provider(ref provider)) if provider.is_refreshable()
        ));

        // a named file that is missing is an error, never a quiet fall back to unsigned
        let err = discover(&[(
            "GOOGLE_APPLICATION_CREDENTIALS",
            dir.path().join("missing.json").display().to_string(),
        )])
        .unwrap_err()
        .to_string();
        assert!(err.contains("GOOGLE_APPLICATION_CREDENTIALS") && err.contains("missing.json"));

        let found = discover(&[
            ("CLOUDSDK_CONFIG", gcloud_dir.clone()),
            ("HOME", home_dir.clone()),
        ])
        .unwrap();
        assert_eq!(
            found.origin,
            GcsCredentialOrigin::GcloudAdc {
                path: gcloud.join("application_default_credentials.json"),
                kind: CredentialKind::AuthorizedUser,
            }
        );

        // no ADC file under HOME: the metadata server, asked later
        let found = discover(&[
            ("HOME", home_dir.clone()),
            ("GCE_METADATA_HOST", "127.0.0.1:9".into()),
        ])
        .unwrap();
        assert!(matches!(
            found.auth,
            GcsAuth::Bearer(BearerAuth::MetadataOrUnsigned(_))
        ));
        assert_eq!(
            found.origin.to_string(),
            "the metadata server's default service account if 127.0.0.1 answers, else unsigned requests"
        );
        let found =
            discover(&[("HOME", home_dir.clone()), ("NO_GCE_CHECK", "True".into())]).unwrap();
        assert!(matches!(found.auth, GcsAuth::Unsigned));

        // a malformed ADC file is an error
        std::fs::write(
            home.join(".config/gcloud/application_default_credentials.json"),
            "{",
        )
        .unwrap();
        let err = discover(&[("HOME", home_dir)]).unwrap_err().to_string();
        assert!(
            err.contains("application_default_credentials.json"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn a_late_refusal_after_unsigned_backoff_uses_discovery() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let probe = MetadataProbe::new(MetadataServer::new(&format!("http://{addr}")).unwrap());
        *probe.outcome() = ProbeOutcome::Unsigned {
            retry_at: Instant::now(),
            next_delay: METADATA_PROBE_RETRY * 2,
        };
        let before = Instant::now();
        assert!(probe.replace(&token("old")).await.unwrap().is_none());
        assert!(
            matches!(*probe.outcome(), ProbeOutcome::Unsigned { retry_at, next_delay }
            if retry_at >= before + METADATA_PROBE_RETRY * 2 && next_delay == METADATA_PROBE_RETRY * 4)
        );
    }

    #[test]
    fn metadata_servers_come_from_the_environment() {
        let server = MetadataServer::from_env(&env_of(&[])).unwrap();
        assert_eq!(
            server.token_url().as_str(),
            "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
        );
        let server =
            MetadataServer::from_env(&env_of(&[("GCE_METADATA_HOST", "10.0.0.1:8080".into())]))
                .unwrap();
        assert_eq!(server.token_url().host_str(), Some("10.0.0.1"));
        assert_eq!(server.token_url().port(), Some(8080));
        assert!(MetadataServer::new("http://h/sub").is_err());
        for invalid in ["http://:short-secret@host", "https://host/#short-secret"] {
            let error = MetadataServer::new(invalid).unwrap_err();
            assert!(!format!("{error} {error:?}").contains("short-secret"));
        }
    }
}

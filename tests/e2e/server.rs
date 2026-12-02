//! An in-process HTTP/1.1 object server with fault injection and a request log

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

/// One stored object
#[derive(Clone)]
pub struct Object {
    pub data: Bytes,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

/// What to do instead of (or to) a normal `GET` reply
#[derive(Clone, Debug)]
pub enum Fault {
    /// Reply with this status (and `Retry-After`)
    Status {
        status: u16,
        retry_after: Option<&'static str>,
    },
    /// Send headers and only the first `n` body bytes, then close the connection
    DropAfter(usize),
    /// Send the first `n` body bytes, then go silent for `pause`
    StallAfter { bytes: usize, pause: Duration },
    /// Send the whole body chunked, then close before the final zero-length chunk, so every
    /// byte arrives but the body still fails
    UnterminatedChunked,
    /// Wait this long, then reply normally
    Delay(Duration),
}

/// A fault applied to the next `remaining` matching `GET`s
#[derive(Clone, Debug)]
pub struct FaultRule {
    pub path: String,
    /// Only requests whose range starts here (`None`: any request to the path)
    pub range_start: Option<u64>,
    pub fault: Fault,
    pub remaining: usize,
}

/// A logged request
#[derive(Clone, Debug)]
pub struct Logged {
    pub method: String,
    /// The raw request target, `path?query`
    pub target: String,
    pub headers: HashMap<String, String>,
}

impl Logged {
    pub fn path(&self) -> &str {
        self.target
            .split_once('?')
            .map_or(&self.target, |(path, _)| path)
    }

    pub fn range(&self) -> Option<(u64, u64)> {
        parse_range(self.headers.get("range")?)
    }
}

/// A full reply
pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

impl Reply {
    pub fn new(status: u16, body: impl Into<Bytes>) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }
}

pub type Custom = Arc<dyn Fn(&Logged) -> Option<Reply> + Send + Sync>;

/// Decides whether a request is authorized
pub type AuthCheck = Arc<dyn Fn(&Logged) -> bool + Send + Sync>;

#[derive(Default)]
pub struct State {
    pub objects: HashMap<String, Object>,
    /// `HEAD` status overrides by path
    pub head_status: HashMap<String, u16>,
    /// Paths whose `GET`s ignore `Range` and advertise no range support
    pub ignore_range: HashSet<String>,
    pub faults: Vec<FaultRule>,
    pub requests: Vec<Logged>,
    /// Consulted first; `Some` replies directly
    pub custom: Option<Custom>,
    /// Requests failing this get `403`
    pub auth_check: Option<AuthCheck>,
    pub inflight: usize,
    pub max_inflight: usize,
    /// In-flight `GET`s per tracked path prefix
    pub tracked: Vec<Tracked>,
}

/// `GET`s in flight under one path prefix, now and at most
#[derive(Clone, Debug, Default)]
pub struct Tracked {
    pub prefix: String,
    pub inflight: usize,
    pub max_inflight: usize,
}

pub struct TestServer {
    pub addr: SocketAddr,
    pub state: Arc<Mutex<State>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl TestServer {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State::default()));
        let shared = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let state = shared.clone();
                tokio::spawn(async move {
                    let _ = serve(stream, state).await;
                });
            }
        });
        Self { addr, state, task }
    }

    pub fn base(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn url(&self, target: &str) -> String {
        format!("{}{target}", self.base())
    }

    pub fn put(&self, path: &str, data: impl Into<Bytes>, etag: Option<&str>) {
        self.state.lock().unwrap().objects.insert(
            path.to_string(),
            Object {
                data: data.into(),
                etag: etag.map(str::to_string),
                last_modified: Some("Wed, 01 Jan 2025 00:00:00 GMT".to_string()),
            },
        );
    }

    pub fn fault(&self, path: &str, range_start: Option<u64>, fault: Fault, remaining: usize) {
        self.state.lock().unwrap().faults.push(FaultRule {
            path: path.to_string(),
            range_start,
            fault,
            remaining,
        });
    }

    /// Counts `GET`s in flight under `prefix` from now on
    pub fn track(&self, prefix: &str) {
        self.state.lock().unwrap().tracked.push(Tracked {
            prefix: prefix.to_string(),
            ..Tracked::default()
        });
    }

    /// The most `GET`s that were in flight at once under a tracked `prefix`
    pub fn max_inflight_under(&self, prefix: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .tracked
            .iter()
            .find(|tracked| tracked.prefix == prefix)
            .map_or(0, |tracked| tracked.max_inflight)
    }

    pub fn requests(&self) -> Vec<Logged> {
        self.state.lock().unwrap().requests.clone()
    }

    pub fn clear_log(&self) {
        self.state.lock().unwrap().requests.clear();
    }

    pub fn gets(&self, path: &str) -> Vec<Logged> {
        self.requests()
            .into_iter()
            .filter(|req| req.method == "GET" && req.path() == path)
            .collect()
    }
}

pub fn parse_range(value: &str) -> Option<(u64, u64)> {
    let spec = value.strip_prefix("bytes=")?;
    let (start, end) = spec.split_once('-')?;
    let start = start.parse().ok()?;
    let end = if end.is_empty() {
        u64::MAX
    } else {
        end.parse().ok()?
    };
    Some((start, end))
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        206 => "Partial Content",
        307 => "Temporary Redirect",
        403 => "Forbidden",
        404 => "Not Found",
        412 => "Precondition Failed",
        416 => "Range Not Satisfiable",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

async fn serve(stream: TcpStream, state: Arc<Mutex<State>>) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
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
    let request = Logged {
        method,
        target,
        headers,
    };
    let (reply, fault) = {
        let mut state = state.lock().unwrap();
        state.requests.push(request.clone());
        state.inflight += 1;
        state.max_inflight = state.max_inflight.max(state.inflight);
        for tracked in &mut state.tracked {
            if request.method == "GET" && request.path().starts_with(&tracked.prefix) {
                tracked.inflight += 1;
                tracked.max_inflight = tracked.max_inflight.max(tracked.inflight);
            }
        }
        respond(&mut state, &request)
    };
    let result = write_reply(reader.into_inner(), &request, reply, fault).await;
    let mut state = state.lock().unwrap();
    state.inflight -= 1;
    for tracked in &mut state.tracked {
        if request.method == "GET" && request.path().starts_with(&tracked.prefix) {
            tracked.inflight -= 1;
        }
    }
    result
}

fn respond(state: &mut State, request: &Logged) -> (Reply, Option<Fault>) {
    if let Some(check) = &state.auth_check
        && !check(request)
    {
        return (
            Reply::new(
                403,
                "<Error><Code>AccessDenied</Code><Message>bad signature</Message></Error>",
            ),
            None,
        );
    }
    if let Some(custom) = &state.custom
        && let Some(reply) = custom(request)
    {
        return (reply, None);
    }
    let path = request.path().to_string();
    let Some(object) = state.objects.get(&path).cloned() else {
        return (
            Reply::new(
                404,
                "<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>",
            ),
            None,
        );
    };
    let ignore_range = state.ignore_range.contains(&path);
    let with_validators = |mut reply: Reply| {
        if let Some(etag) = &object.etag {
            reply = reply.header("ETag", etag);
        }
        if let Some(modified) = &object.last_modified {
            reply = reply.header("Last-Modified", modified);
        }
        reply
    };
    if request.method == "HEAD" {
        if let Some(status) = state.head_status.get(&path) {
            return (Reply::new(*status, Bytes::new()), None);
        }
        let mut reply = with_validators(Reply::new(200, Bytes::new()))
            .header("Content-Length", &object.data.len().to_string());
        if !ignore_range {
            reply = reply.header("Accept-Ranges", "bytes");
        }
        return (reply, None);
    }

    let range = if ignore_range { None } else { request.range() };
    let mut fault = None;
    if let Some(rule) = state.faults.iter_mut().find(|rule| {
        rule.remaining > 0
            && rule.path == path
            && rule
                .range_start
                .is_none_or(|start| Some(start) == range.map(|r| r.0))
    }) {
        rule.remaining -= 1;
        match &rule.fault {
            Fault::Status {
                status,
                retry_after,
            } => {
                let mut reply = Reply::new(*status, "busy");
                if let Some(value) = retry_after {
                    reply = reply.header("Retry-After", value);
                }
                return (reply, None);
            }
            other => fault = Some(other.clone()),
        }
    }
    if let (Some(etag), Some(want)) = (&object.etag, request.headers.get("if-match"))
        && etag != want
    {
        return (Reply::new(412, "precondition"), None);
    }
    let len = object.data.len() as u64;
    let reply = match range {
        Some((start, _)) if start >= len => {
            Reply::new(416, Bytes::new()).header("Content-Range", &format!("bytes */{len}"))
        }
        Some((start, end)) => {
            let end = end.min(len - 1);
            with_validators(Reply::new(
                206,
                object.data.slice(start as usize..=end as usize),
            ))
            .header("Content-Range", &format!("bytes {start}-{end}/{len}"))
        }
        None => with_validators(Reply::new(200, object.data.clone())),
    };
    (reply, fault)
}

async fn write_reply(
    mut stream: TcpStream,
    request: &Logged,
    reply: Reply,
    fault: Option<Fault>,
) -> std::io::Result<()> {
    if let Some(Fault::Delay(pause)) = fault {
        tokio::time::sleep(pause).await;
    }
    let mut head = format!("HTTP/1.1 {} {}\r\n", reply.status, reason(reply.status));
    let has_length = reply
        .headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("content-length"));
    for (name, value) in &reply.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    let chunked = matches!(fault, Some(Fault::UnterminatedChunked));
    if chunked {
        head.push_str("Transfer-Encoding: chunked\r\n");
    } else if !has_length {
        head.push_str(&format!("Content-Length: {}\r\n", reply.body.len()));
    }
    head.push_str("Connection: close\r\n\r\n");
    stream.write_all(head.as_bytes()).await?;
    if request.method == "HEAD" {
        return stream.flush().await;
    }
    match fault {
        Some(Fault::DropAfter(bytes)) => {
            stream
                .write_all(&reply.body[..bytes.min(reply.body.len())])
                .await?;
            stream.flush().await?;
            tokio::time::sleep(Duration::from_millis(20)).await;
            return Ok(());
        }
        Some(Fault::UnterminatedChunked) => {
            stream
                .write_all(format!("{:x}\r\n", reply.body.len()).as_bytes())
                .await?;
            stream.write_all(&reply.body).await?;
            stream.write_all(b"\r\n").await?;
            stream.flush().await?;
            tokio::time::sleep(Duration::from_millis(20)).await;
            return Ok(());
        }
        Some(Fault::StallAfter { bytes, pause }) => {
            stream
                .write_all(&reply.body[..bytes.min(reply.body.len())])
                .await?;
            stream.flush().await?;
            tokio::time::sleep(pause).await;
            return Ok(());
        }
        _ => {}
    }
    stream.write_all(&reply.body).await?;
    stream.flush().await
}

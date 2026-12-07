//! An in-process S3 for upload tests: path-style `PutObject`, the multipart verbs,
//! `ListMultipartUploads`, `HeadObject`, `GetObject` and `DeleteObject` over HTTP/1.1, with
//! SigV4 and CRC-64/NVME checked from what arrives on the wire, in-memory objects, a request
//! log and request-body fault hooks
//!
//! It enforces the header and element set pinned in `blob_beam::upload` (see its "Wire
//! protocol" docs), refusing anything outside it with `400`: checksum headers only where AWS
//! takes them (`x-amz-checksum-algorithm: CRC64NVME` with `x-amz-checksum-type: FULL_OBJECT` on
//! Create, a part CRC on every part of such an upload and on no other part, the full-object CRC
//! plus `x-amz-checksum-type: FULL_OBJECT` and a `<ChecksumCRC64NVME>` per `<Part>` on its
//! Complete, a bare CRC on `PutObject`), conditions only on `PutObject` and Complete, user
//! metadata only on `PutObject` and Create and within 2 KB, and never
//! `x-amz-sdk-checksum-algorithm`. The bucket behaves as versioned

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use blob_beam::sigv4::{AmzDate, AwsCredentials, CanonicalRequest, authorization, canonical_query};
use bytes::Bytes;
use quick_xml::Reader;
use quick_xml::events::Event;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpSocket, TcpStream};

use crate::crc64::{crc64nvme, from_header, to_header};

/// The S3 operation a request maps to
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    PutObject,
    CreateMultipartUpload,
    UploadPart,
    ListParts,
    CompleteMultipartUpload,
    AbortMultipartUpload,
    ListMultipartUploads,
    ListObjectsV2,
    HeadObject,
    GetObject,
    DeleteObject,
}

/// What to do to a matching request instead of serving it normally
#[derive(Clone, Debug)]
pub enum Fault {
    /// Read this many body bytes, then close the connection
    DropMidBody(usize),
    /// Read this many body bytes, then stop reading for `pause` and close
    StallBody { after: usize, pause: Duration },
    /// Read the whole body, then wait `pause` before sending anything
    DelayResponse(Duration),
    /// Read the whole body, then send this reply
    Reply {
        status: u16,
        headers: Vec<(String, String)>,
        body: String,
    },
    /// Read `after` body bytes, answer `status` with no body, then hold the connection open
    /// without reading for `pause`
    EarlyReply {
        after: usize,
        status: u16,
        pause: Duration,
    },
    /// Read the whole body, send `status` headers promising a body, send half of it and go
    /// silent for `pause`
    StallReplyBody { status: u16, pause: Duration },
    /// Serve the request (its effect sticks) but close the connection instead of replying;
    /// with `clobber`, another writer then replaces the object it created
    LoseResponse { clobber: bool },
    /// Serve the request but reply with a wrong ETag
    WrongETag,
    /// After reading the request body, optionally signal `arrived`, wait for one permit from
    /// `gate`, then continue normally (`then: None`) or apply `then`
    WaitThen {
        arrived: Option<Arc<tokio::sync::Semaphore>>,
        gate: Arc<tokio::sync::Semaphore>,
        then: Option<Box<Fault>>,
    },
}

/// A fault for the next `remaining` requests of `op` (and `part`, for `UploadPart`, and `path`
/// when set)
#[derive(Clone, Debug)]
pub struct FaultRule {
    pub op: Op,
    pub part: Option<u16>,
    /// The request path (`/bucket/key`) it applies to, or any
    pub path: Option<String>,
    pub fault: Fault,
    pub remaining: usize,
}

/// A logged request; headers are lowercase, as on the wire
#[derive(Clone, Debug)]
pub struct S3Request {
    pub op: Option<Op>,
    pub method: String,
    pub target: String,
    pub headers: HashMap<String, String>,
    /// Body bytes that arrived (less than `Content-Length` when a fault cut it off)
    pub body_len: usize,
}

/// A stored object
#[derive(Clone, Debug)]
pub struct StoredObject {
    pub data: Bytes,
    pub etag: String,
    pub metadata: BTreeMap<String, String>,
    /// The CRC-64/NVME, when the upload sent one
    pub crc64nvme: Option<u64>,
    pub checksum_type: Option<String>,
    pub version_id: String,
}

/// An uploaded part
#[derive(Clone, Debug)]
pub struct StoredPart {
    pub data: Bytes,
    pub etag: String,
    pub crc64nvme: Option<u64>,
}

/// An open multipart upload
#[derive(Clone, Debug)]
pub struct OpenUpload {
    pub path: String,
    pub metadata: BTreeMap<String, String>,
    pub checksum_algorithm: Option<String>,
    pub checksum_type: Option<String>,
    pub parts: BTreeMap<u16, StoredPart>,
    pub initiated: SystemTime,
}

pub struct S3State {
    /// `None` accepts unsigned requests; `Some` requires SigV4 from these keys
    pub credentials: Option<AwsCredentials>,
    pub region: String,
    /// Objects by request path (`/bucket/key`, percent-encoded as sent)
    pub objects: HashMap<String, StoredObject>,
    pub uploads: HashMap<String, OpenUpload>,
    /// The most multipart uploads open at once so far
    pub peak_uploads: usize,
    pub requests: Vec<S3Request>,
    pub faults: Vec<FaultRule>,
    /// The smallest part `CompleteMultipartUpload` accepts before the last (5 MiB on AWS)
    pub min_part_size: usize,
    /// The most parts one `ListParts` page lists, whatever `max-parts` asks
    pub list_parts_page: usize,
    /// The most uploads one `ListMultipartUploads` page lists, whatever `max-uploads` asks
    pub list_uploads_page: usize,
    /// The most objects one `ListObjectsV2` page lists
    pub list_objects_page: usize,
    pub next_upload: u64,
    pub inflight: usize,
    pub max_inflight: usize,
    pub next_version: u64,
}

pub struct MockS3 {
    pub addr: SocketAddr,
    pub state: Arc<Mutex<S3State>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for MockS3 {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockS3 {
    /// Starts the server; the listening socket's receive buffer is kept small, so a client
    /// whose body the server stops reading blocks after a few MiB instead of buffering it all
    pub async fn start(credentials: Option<AwsCredentials>, region: &str) -> Self {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(64 * 1024).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1024).unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(S3State {
            credentials,
            region: region.to_string(),
            objects: HashMap::new(),
            uploads: HashMap::new(),
            peak_uploads: 0,
            requests: Vec::new(),
            faults: Vec::new(),
            min_part_size: 5 << 20,
            list_parts_page: 1000,
            list_uploads_page: 1000,
            list_objects_page: 1000,
            next_upload: 1,
            inflight: 0,
            max_inflight: 0,
            next_version: 1,
        }));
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

    pub fn fault(&self, op: Op, part: Option<u16>, fault: Fault, remaining: usize) {
        self.state.lock().unwrap().faults.push(FaultRule {
            op,
            part,
            path: None,
            fault,
            remaining,
        });
    }

    /// A fault for the next `remaining` requests of `op` on one object path (`/bucket/key`)
    pub fn fault_at(&self, op: Op, path: &str, fault: Fault, remaining: usize) {
        self.state.lock().unwrap().faults.push(FaultRule {
            op,
            part: None,
            path: Some(path.to_string()),
            fault,
            remaining,
        });
    }

    pub fn requests(&self) -> Vec<S3Request> {
        self.state.lock().unwrap().requests.clone()
    }

    pub fn object(&self, path: &str) -> Option<StoredObject> {
        self.state.lock().unwrap().objects.get(path).cloned()
    }

    /// Stores an object as if another client had written it
    pub fn put_object(&self, path: &str, data: &[u8]) -> StoredObject {
        let mut state = self.state.lock().unwrap();
        let object = StoredObject {
            data: Bytes::copy_from_slice(data),
            etag: etag_of(data),
            metadata: BTreeMap::new(),
            crc64nvme: Some(crc64nvme(data)),
            checksum_type: Some("FULL_OBJECT".into()),
            version_id: state.version(),
        };
        state.objects.insert(path.to_string(), object.clone());
        object
    }

    /// Requests of `op`, in arrival order
    pub fn requests_of(&self, op: Op) -> Vec<S3Request> {
        self.requests()
            .into_iter()
            .filter(|request| request.op == Some(op))
            .collect()
    }

    /// Multipart uploads still open
    pub fn open_uploads(&self) -> usize {
        self.state.lock().unwrap().uploads.len()
    }

    /// The most multipart uploads open at once so far
    pub fn peak_open_uploads(&self) -> usize {
        self.state.lock().unwrap().peak_uploads
    }

    /// The IDs of open multipart uploads of `path`, oldest first
    pub fn uploads_of(&self, path: &str) -> Vec<String> {
        let state = self.state.lock().unwrap();
        let mut ids: Vec<(SystemTime, String)> = state
            .uploads
            .iter()
            .filter(|(_, upload)| upload.path == path)
            .map(|(id, upload)| (upload.initiated, id.clone()))
            .collect();
        ids.sort();
        ids.into_iter().map(|(_, id)| id).collect()
    }

    /// Opens a multipart upload of `path` as another client would, initiated at `initiated`;
    /// returns its ID
    pub fn open_upload(&self, path: &str, initiated: SystemTime) -> String {
        let mut state = self.state.lock().unwrap();
        let id = format!("mock-upload-{}.x_y", state.next_upload);
        state.next_upload += 1;
        state.uploads.insert(
            id.clone(),
            OpenUpload {
                path: path.to_string(),
                metadata: BTreeMap::new(),
                checksum_algorithm: None,
                checksum_type: None,
                parts: BTreeMap::new(),
                initiated,
            },
        );
        state.peak_uploads = state.peak_uploads.max(state.uploads.len());
        id
    }

    /// How many requests have arrived, for [`MockS3::part_requests_since`]
    pub fn mark(&self) -> usize {
        self.state.lock().unwrap().requests.len()
    }

    /// `UploadPart` requests per part number since `mark`
    pub fn part_requests_since(&self, mark: usize) -> BTreeMap<u16, usize> {
        let mut counts = BTreeMap::new();
        for request in &self.state.lock().unwrap().requests[mark..] {
            if request.op != Some(Op::UploadPart) {
                continue;
            }
            let number = request
                .target
                .split(['?', '&'])
                .find_map(|pair| pair.strip_prefix("partNumber="))
                .and_then(|number| number.parse().ok())
                .expect("UploadPart has a part number");
            *counts.entry(number).or_insert(0) += 1;
        }
        counts
    }
}

impl S3State {
    fn version(&mut self) -> String {
        let id = format!("mock-version-{}", self.next_version);
        self.next_version += 1;
        id
    }
}

/// A reply to send
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Bytes,
}

impl Reply {
    fn new(status: u16, body: impl Into<Bytes>) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    fn header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.push((name.to_string(), value.into()));
        self
    }

    fn xml(status: u16, body: String) -> Self {
        Self::new(status, body).header("Content-Type", "application/xml")
    }

    fn error(status: u16, code: &str, message: &str) -> Self {
        Self::xml(
            status,
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{message}</Message><RequestId>MOCKREQ1</RequestId></Error>"
            ),
        )
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        204 => "No Content",
        307 => "Temporary Redirect",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        411 => "Length Required",
        412 => "Precondition Failed",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

/// The request's operation from its method and query parameter names
fn op_of(method: &str, query: &HashMap<String, String>) -> Option<Op> {
    let has = |name: &str| query.contains_key(name);
    Some(match method {
        "PUT" if has("uploadId") && has("partNumber") => Op::UploadPart,
        "PUT" if !has("uploadId") => Op::PutObject,
        "POST" if has("uploads") => Op::CreateMultipartUpload,
        "POST" if has("uploadId") => Op::CompleteMultipartUpload,
        "DELETE" if has("uploadId") => Op::AbortMultipartUpload,
        "GET" if has("uploadId") => Op::ListParts,
        "GET" if has("uploads") => Op::ListMultipartUploads,
        "GET" if query.get("list-type").map(String::as_str) == Some("2") => Op::ListObjectsV2,
        "GET" => Op::GetObject,
        "DELETE" => Op::DeleteObject,
        "HEAD" => Op::HeadObject,
        _ => return None,
    })
}

fn parse_query(raw: &str) -> HashMap<String, String> {
    raw.split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let decode = |text: &str| {
                percent_encoding::percent_decode_str(text)
                    .decode_utf8_lossy()
                    .into_owned()
            };
            (decode(name), decode(value))
        })
        .collect()
}

async fn serve(stream: TcpStream, state: Arc<Mutex<S3State>>) -> std::io::Result<()> {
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
    let (path, query) = target
        .split_once('?')
        .map_or((target.as_str(), ""), |(path, query)| (path, query));
    let path = path.to_string();
    let query = parse_query(query);
    let op = op_of(&method, &query);
    let part = query.get("partNumber").and_then(|n| n.parse().ok());
    let fault = {
        let mut state = state.lock().unwrap();
        state.inflight += 1;
        state.max_inflight = state.max_inflight.max(state.inflight);
        let rule = state.faults.iter_mut().find(|rule| {
            rule.remaining > 0
                && Some(rule.op) == op
                && rule.part.is_none_or(|p| Some(p) == part)
                && rule.path.as_ref().is_none_or(|p| *p == path)
        });
        rule.map(|rule| {
            rule.remaining -= 1;
            rule.fault.clone()
        })
    };
    let request = Incoming {
        op,
        method,
        target,
        path,
        query,
        headers,
    };
    let result = serve_request(reader, &state, request, fault).await;
    state.lock().unwrap().inflight -= 1;
    result
}

/// A request whose head has been read
struct Incoming {
    op: Option<Op>,
    method: String,
    target: String,
    path: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
}

async fn serve_request(
    mut reader: BufReader<TcpStream>,
    state: &Arc<Mutex<S3State>>,
    request: Incoming,
    fault: Option<Fault>,
) -> std::io::Result<()> {
    let Incoming {
        op,
        method,
        target,
        path,
        query,
        headers,
    } = request;
    let log = |body_len: usize| {
        state.lock().unwrap().requests.push(S3Request {
            op,
            method: method.clone(),
            target: target.clone(),
            headers: headers.clone(),
            body_len,
        });
    };
    let expected = match headers.get("content-length") {
        Some(len) => len.parse::<usize>().unwrap_or(usize::MAX),
        None if headers.contains_key("transfer-encoding") => {
            log(0);
            let reply = Reply::error(411, "MissingContentLength", "send Content-Length");
            return write_reply(reader.into_inner(), &method, reply).await;
        }
        None => 0,
    };

    // body faults act while the body is still arriving
    let read_limit = match &fault {
        Some(Fault::DropMidBody(after)) => (*after).min(expected),
        Some(Fault::StallBody { after, .. }) => (*after).min(expected),
        Some(Fault::EarlyReply { after, .. }) => (*after).min(expected),
        _ => expected,
    };
    let mut body = vec![0u8; read_limit];
    let read = read_fully(&mut reader, &mut body).await?;
    body.truncate(read);
    match fault {
        Some(Fault::DropMidBody(_)) => {
            log(read);
            return Ok(());
        }
        Some(Fault::StallBody { pause, .. }) => {
            log(read);
            tokio::time::sleep(pause).await;
            return Ok(());
        }
        Some(Fault::EarlyReply { status, pause, .. }) => {
            log(read);
            let mut stream = reader.into_inner();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 {status} {}\r\nContent-Length: 0\r\n\r\n",
                        reason(status)
                    )
                    .as_bytes(),
                )
                .await?;
            stream.flush().await?;
            tokio::time::sleep(pause).await;
            return Ok(());
        }
        Some(Fault::StallReplyBody { status, pause }) => {
            log(read);
            let mut stream = reader.into_inner();
            let body = "<Error><Code>PreconditionFailed</Code></Error>";
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 {status} {}\r\nContent-Length: {}\r\n\r\n{}",
                        reason(status),
                        body.len(),
                        &body[..body.len() / 2]
                    )
                    .as_bytes(),
                )
                .await?;
            stream.flush().await?;
            tokio::time::sleep(pause).await;
            return Ok(());
        }
        _ => {}
    }
    if read < expected {
        log(read);
        return Ok(());
    }
    log(read);
    let fault = match fault {
        Some(Fault::WaitThen {
            arrived,
            gate,
            then,
        }) => {
            if let Some(arrived) = arrived {
                arrived.add_permits(1);
            }
            let _ = gate.acquire().await;
            then.map(|inner| *inner)
        }
        other => other,
    };
    let body = Bytes::from(body);
    let reply = {
        let mut state = state.lock().unwrap();
        match verify_sigv4(&state, &method, &target, &headers, &body) {
            Err(reason) => Reply::error(403, "SignatureDoesNotMatch", &reason),
            Ok(()) => match &fault {
                Some(Fault::Reply {
                    status,
                    headers,
                    body,
                }) => {
                    let mut reply = Reply::new(*status, body.clone());
                    reply.headers.clone_from(headers);
                    reply
                }
                _ => match contract(op, &state, &query, &headers) {
                    Err(reply) => reply,
                    Ok(()) => route(&mut state, op, &path, &query, &headers, body),
                },
            },
        }
    };
    match &fault {
        Some(Fault::LoseResponse { clobber }) => {
            if *clobber {
                let version = state.lock().unwrap().version();
                if let Some(object) = state.lock().unwrap().objects.get_mut(&path) {
                    object.metadata.insert(
                        "x-amz-meta-blob-beam-write".into(),
                        "00000000-0000-4000-8000-000000000000".into(),
                    );
                    object.etag = "\"clobbered\"".into();
                    object.version_id = version;
                }
            }
            return Ok(());
        }
        Some(Fault::WrongETag) => {
            let mut reply = reply;
            for (name, value) in &mut reply.headers {
                if name.eq_ignore_ascii_case("etag") {
                    *value = "\"wrong-etag\"".into();
                }
            }
            return write_reply(reader.into_inner(), &method, reply).await;
        }
        _ => {}
    }
    if let Some(Fault::DelayResponse(pause)) = fault {
        tokio::time::sleep(pause).await;
    }
    write_reply(reader.into_inner(), &method, reply).await
}

async fn read_fully(reader: &mut BufReader<TcpStream>, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        let read = reader.read(&mut buf[filled..]).await?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    Ok(filled)
}

async fn write_reply(mut stream: TcpStream, method: &str, reply: Reply) -> std::io::Result<()> {
    let mut head = format!("HTTP/1.1 {} {}\r\n", reply.status, reason(reply.status));
    let has_length = reply
        .headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("content-length"));
    for (name, value) in &reply.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if !has_length {
        head.push_str(&format!("Content-Length: {}\r\n", reply.body.len()));
    }
    head.push_str("Connection: close\r\n\r\n");
    stream.write_all(head.as_bytes()).await?;
    if method != "HEAD" {
        stream.write_all(&reply.body).await?;
    }
    stream.flush().await
}

/// Recomputes the SigV4 signature from the wire: the `Authorization` scope and signed header
/// list must cover `host`, `x-amz-content-sha256`, `x-amz-date`, every `x-amz-*` header sent
/// and any `If-Match`/`If-None-Match`; a hashed payload must match the body
fn verify_sigv4(
    state: &S3State,
    method: &str,
    target: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
) -> Result<(), String> {
    let Some(credentials) = &state.credentials else {
        return Ok(());
    };
    let header = |name: &str| {
        headers
            .get(name)
            .cloned()
            .ok_or_else(|| format!("missing {name}"))
    };
    let auth = header("authorization")?;
    let rest = auth
        .strip_prefix("AWS4-HMAC-SHA256 Credential=")
        .ok_or("not AWS4-HMAC-SHA256")?;
    let (credential, rest) = rest
        .split_once(", SignedHeaders=")
        .ok_or("no SignedHeaders")?;
    let (signed, _) = rest.split_once(", Signature=").ok_or("no Signature")?;
    let date_time = header("x-amz-date")?;
    let expected_scope = format!(
        "{}/{}/{}/s3/aws4_request",
        credentials.access_key_id,
        date_time.get(..8).ok_or("short x-amz-date")?,
        state.region
    );
    if credential != expected_scope {
        return Err(format!("credential scope {credential}"));
    }
    let signed: Vec<&str> = signed.split(';').collect();
    for required in ["host", "x-amz-content-sha256", "x-amz-date"] {
        if !signed.contains(&required) {
            return Err(format!("{required} is not signed"));
        }
    }
    for name in headers.keys() {
        let must_sign = name.starts_with("x-amz-") || name == "if-match" || name == "if-none-match";
        if must_sign && !signed.contains(&name.as_str()) {
            return Err(format!("{name} was sent unsigned"));
        }
    }
    let payload_hash = header("x-amz-content-sha256")?;
    if payload_hash != "UNSIGNED-PAYLOAD" && payload_hash != hex::encode(Sha256::digest(body)) {
        return Err("x-amz-content-sha256 does not match the body".into());
    }
    let mut canonical_headers = BTreeMap::new();
    for name in &signed {
        let value = header(name)?;
        canonical_headers.insert(
            name.to_string(),
            value.split_whitespace().collect::<Vec<_>>().join(" "),
        );
    }
    let (path, query) = target
        .split_once('?')
        .map_or((target, None), |(path, query)| (path, Some(query)));
    let canonical = CanonicalRequest {
        method: method.to_string(),
        path: path.to_string(),
        query: canonical_query(query),
        headers: canonical_headers,
        payload_hash,
    };
    let time = AmzDate {
        date: date_time[..8].to_string(),
        date_time: date_time.clone(),
    };
    if auth != authorization(&canonical, credentials, &state.region, "s3", &time) {
        return Err("signature mismatch".into());
    }
    Ok(())
}

/// Refuses anything outside the pinned AWS header set (see the module docs); body-level rules
/// for Complete live in [`complete`]
fn contract(
    op: Option<Op>,
    state: &S3State,
    query: &HashMap<String, String>,
    headers: &HashMap<String, String>,
) -> Result<(), Reply> {
    let bad = |message: &str| Err(Reply::error(400, "InvalidRequest", message));
    let has = |name: &str| headers.contains_key(name);
    let Some(op) = op else {
        return Ok(());
    };
    if has("x-amz-sdk-checksum-algorithm") {
        return bad("x-amz-sdk-checksum-algorithm is for SDKs, not REST clients");
    }
    let conditional = has("if-none-match") || has("if-match");
    let metadata = headers.keys().any(|name| name.starts_with("x-amz-meta-"));
    // an unknown upload is answered with NoSuchUpload by the route, whatever its headers
    let upload = query.get("uploadId").and_then(|id| state.uploads.get(id));
    let declared =
        upload.is_some_and(|upload| upload.checksum_algorithm.as_deref() == Some("CRC64NVME"));
    match op {
        Op::PutObject => {
            if has("x-amz-checksum-type") || has("x-amz-checksum-algorithm") {
                return bad("PutObject takes only the checksum value header");
            }
            if headers
                .get("if-none-match")
                .is_some_and(|value| value != "*")
            {
                return bad("If-None-Match must be *");
            }
        }
        Op::CreateMultipartUpload => {
            if conditional {
                return bad("conditions belong on PutObject or CompleteMultipartUpload");
            }
            match (
                headers.get("x-amz-checksum-algorithm").map(String::as_str),
                headers.get("x-amz-checksum-type").map(String::as_str),
            ) {
                (None, None) | (Some("CRC64NVME"), Some("FULL_OBJECT")) => {}
                _ => return bad("Create takes CRC64NVME with FULL_OBJECT, or no checksum"),
            }
            if has("x-amz-checksum-crc64nvme") {
                return bad("Create takes no checksum value");
            }
        }
        Op::UploadPart => {
            if conditional || metadata {
                return bad("UploadPart takes no conditions or metadata");
            }
            if has("x-amz-checksum-type") || has("x-amz-checksum-algorithm") {
                return bad("UploadPart takes only the checksum value header");
            }
            if upload.is_some() && has("x-amz-checksum-crc64nvme") != declared {
                return bad(
                    "a part carries a CRC64NVME exactly when its upload declared CRC64NVME",
                );
            }
        }
        Op::CompleteMultipartUpload => {
            if metadata {
                return bad("metadata belongs on CreateMultipartUpload");
            }
            if has("x-amz-checksum-algorithm") {
                return bad("Complete takes no checksum algorithm");
            }
            let full = (
                has("x-amz-checksum-crc64nvme"),
                headers.get("x-amz-checksum-type").map(String::as_str),
            );
            match (upload.map(|_| declared), full) {
                (None, _)
                | (Some(true), (true, Some("FULL_OBJECT")))
                | (Some(false), (false, None)) => {}
                _ => {
                    return bad(
                        "Complete sends the full-object CRC64NVME and FULL_OBJECT exactly when Create declared them",
                    );
                }
            }
        }
        Op::ListParts
        | Op::AbortMultipartUpload
        | Op::ListMultipartUploads
        | Op::ListObjectsV2
        | Op::HeadObject
        | Op::GetObject
        | Op::DeleteObject => {
            if conditional || metadata {
                return bad("no conditions or metadata here");
            }
        }
    }
    if matches!(op, Op::PutObject | Op::CreateMultipartUpload) {
        let size: usize = headers
            .iter()
            .filter_map(|(name, value)| {
                name.strip_prefix("x-amz-meta-")
                    .map(|name| name.len() + value.len())
            })
            .sum();
        if size > 2048 {
            return Err(Reply::error(
                400,
                "MetadataTooLarge",
                "user metadata over 2 KB",
            ));
        }
    }
    Ok(())
}

fn etag_of(data: &[u8]) -> String {
    format!("\"{}\"", &hex::encode(Sha256::digest(data))[..32])
}

fn metadata_of(headers: &HashMap<String, String>) -> BTreeMap<String, String> {
    headers
        .iter()
        .filter(|(name, _)| name.starts_with("x-amz-meta-"))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

/// Checks a sent `x-amz-checksum-crc64nvme` against the bytes with the test-side CRC
fn checked_crc(headers: &HashMap<String, String>, data: &[u8]) -> Result<Option<u64>, Reply> {
    let Some(value) = headers.get("x-amz-checksum-crc64nvme") else {
        return Ok(None);
    };
    let Some(sent) = from_header(value) else {
        return Err(Reply::error(400, "InvalidRequest", "bad checksum header"));
    };
    if sent != crc64nvme(data) {
        return Err(Reply::error(400, "BadDigest", "CRC64NVME mismatch"));
    }
    Ok(Some(sent))
}

/// `If-None-Match: *` and `If-Match` against the current object at `path`
fn precondition(state: &S3State, path: &str, headers: &HashMap<String, String>) -> Option<Reply> {
    let current = state.objects.get(path);
    if headers
        .get("if-none-match")
        .is_some_and(|value| value == "*")
        && current.is_some()
    {
        return Some(Reply::error(412, "PreconditionFailed", "object exists"));
    }
    if let Some(want) = headers.get("if-match") {
        match current {
            None => return Some(Reply::error(404, "NoSuchKey", "missing")),
            Some(object) if &object.etag != want => {
                return Some(Reply::error(412, "PreconditionFailed", "ETag differs"));
            }
            Some(_) => {}
        }
    }
    None
}

fn bucket_and_key(path: &str) -> (&str, &str) {
    path.trim_start_matches('/')
        .split_once('/')
        .unwrap_or((path, ""))
}

fn route(
    state: &mut S3State,
    op: Option<Op>,
    path: &str,
    query: &HashMap<String, String>,
    headers: &HashMap<String, String>,
    body: Bytes,
) -> Reply {
    let Some(op) = op else {
        return Reply::error(400, "InvalidRequest", "unsupported operation");
    };
    let upload_id = query.get("uploadId").cloned().unwrap_or_default();
    let multipart = matches!(
        op,
        Op::UploadPart | Op::ListParts | Op::CompleteMultipartUpload | Op::AbortMultipartUpload
    );
    // an upload ID belongs to the key it was created for, as on S3
    if multipart
        && !state
            .uploads
            .get(&upload_id)
            .is_some_and(|upload| upload.path == path)
    {
        return Reply::error(404, "NoSuchUpload", "no such upload for this key");
    }
    match op {
        Op::PutObject => {
            if let Some(reply) = precondition(state, path, headers) {
                return reply;
            }
            let crc = match checked_crc(headers, &body) {
                Ok(crc) => crc,
                Err(reply) => return reply,
            };
            let etag = etag_of(&body);
            let version_id = state.version();
            let object = StoredObject {
                data: body,
                etag: etag.clone(),
                metadata: metadata_of(headers),
                crc64nvme: crc,
                checksum_type: crc.map(|_| "FULL_OBJECT".to_string()),
                version_id: version_id.clone(),
            };
            state.objects.insert(path.to_string(), object);
            let mut reply = Reply::new(200, Bytes::new())
                .header("ETag", etag)
                .header("x-amz-version-id", version_id);
            if let Some(crc) = crc {
                reply = reply
                    .header("x-amz-checksum-crc64nvme", to_header(crc))
                    .header("x-amz-checksum-type", "FULL_OBJECT");
            }
            reply
        }
        Op::CreateMultipartUpload => {
            let id = format!("mock-upload-{}.x_y", state.next_upload);
            state.next_upload += 1;
            let upload = OpenUpload {
                path: path.to_string(),
                metadata: metadata_of(headers),
                checksum_algorithm: headers.get("x-amz-checksum-algorithm").cloned(),
                checksum_type: headers.get("x-amz-checksum-type").cloned(),
                parts: BTreeMap::new(),
                initiated: SystemTime::now(),
            };
            state.uploads.insert(id.clone(), upload);
            state.peak_uploads = state.peak_uploads.max(state.uploads.len());
            let (bucket, key) = bucket_and_key(path);
            Reply::xml(
                200,
                format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>{bucket}</Bucket><Key>{key}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                ),
            )
        }
        Op::UploadPart => {
            let Some(number) = query
                .get("partNumber")
                .and_then(|n| n.parse::<u16>().ok())
                .filter(|n| (1..=10_000).contains(n))
            else {
                return Reply::error(400, "InvalidArgument", "part number out of range");
            };
            let crc = match checked_crc(headers, &body) {
                Ok(crc) => crc,
                Err(reply) => return reply,
            };
            let Some(upload) = state.uploads.get_mut(&upload_id) else {
                return Reply::error(404, "NoSuchUpload", "no such upload");
            };
            if upload.checksum_algorithm.as_deref() == Some("CRC64NVME") && crc.is_none() {
                return Reply::error(400, "InvalidRequest", "part checksum missing");
            }
            let etag = etag_of(&body);
            upload.parts.insert(
                number,
                StoredPart {
                    data: body,
                    etag: etag.clone(),
                    crc64nvme: crc,
                },
            );
            let mut reply = Reply::new(200, Bytes::new()).header("ETag", etag);
            if let Some(crc) = crc {
                reply = reply.header("x-amz-checksum-crc64nvme", to_header(crc));
            }
            reply
        }
        Op::ListParts => {
            let Some(upload) = state.uploads.get(&upload_id) else {
                return Reply::error(404, "NoSuchUpload", "no such upload");
            };
            let marker: u16 = query
                .get("part-number-marker")
                .and_then(|m| m.parse().ok())
                .unwrap_or(0);
            let max = query
                .get("max-parts")
                .and_then(|m| m.parse().ok())
                .unwrap_or(usize::MAX)
                .min(state.list_parts_page);
            let after: Vec<(&u16, &StoredPart)> = upload.parts.range(marker + 1..).collect();
            let page = &after[..after.len().min(max)];
            let truncated = after.len() > page.len();
            let next = page.last().map_or(0, |(number, _)| **number);
            let parts: String = page
                .iter()
                .map(|(number, part)| {
                    let crc = part.crc64nvme.map_or(String::new(), |crc| {
                        format!("<ChecksumCRC64NVME>{}</ChecksumCRC64NVME>", to_header(crc))
                    });
                    format!(
                        "<Part><PartNumber>{number}</PartNumber><LastModified>2025-01-01T00:00:00.000Z</LastModified><ETag>{}</ETag><Size>{}</Size>{crc}</Part>",
                        part.etag.replace('"', "&quot;"),
                        part.data.len()
                    )
                })
                .collect();
            let (bucket, key) = bucket_and_key(&upload.path);
            Reply::xml(
                200,
                format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListPartsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>{bucket}</Bucket><Key>{key}</Key><UploadId>{upload_id}</UploadId><PartNumberMarker>{marker}</PartNumberMarker><NextPartNumberMarker>{next}</NextPartNumberMarker><MaxParts>{max}</MaxParts><IsTruncated>{truncated}</IsTruncated>{parts}</ListPartsResult>"
                ),
            )
        }
        Op::CompleteMultipartUpload => complete(state, path, &upload_id, headers, &body),
        Op::ListMultipartUploads => list_uploads(state, path, query),
        Op::ListObjectsV2 => list_objects_v2(state, path, query),
        Op::AbortMultipartUpload => match state.uploads.remove(&upload_id) {
            Some(_) => Reply::new(204, Bytes::new()),
            None => Reply::error(404, "NoSuchUpload", "no such upload"),
        },
        Op::GetObject => match state.objects.get(path) {
            None => Reply::error(404, "NoSuchKey", "The specified key does not exist."),
            Some(object) => {
                Reply::new(200, object.data.clone()).header("ETag", object.etag.clone())
            }
        },
        // as on S3, a missing key is deleted too
        Op::DeleteObject => {
            state.objects.remove(path);
            Reply::new(204, Bytes::new())
        }
        Op::HeadObject => match state.objects.get(path) {
            None => Reply::new(404, Bytes::new()),
            Some(object) => {
                let mut reply = Reply::new(200, Bytes::new())
                    .header("Content-Length", object.data.len().to_string())
                    .header("ETag", object.etag.clone())
                    .header("x-amz-version-id", object.version_id.clone())
                    .header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT");
                for (name, value) in &object.metadata {
                    reply = reply.header(name, value.clone());
                }
                let checksum_mode = headers
                    .get("x-amz-checksum-mode")
                    .is_some_and(|mode| mode == "ENABLED");
                if checksum_mode && let Some(crc) = object.crc64nvme {
                    reply = reply.header("x-amz-checksum-crc64nvme", to_header(crc));
                    if let Some(kind) = &object.checksum_type {
                        reply = reply.header("x-amz-checksum-type", kind.clone());
                    }
                }
                reply
            }
        },
    }
}

/// A `<Part>` from a `CompleteMultipartUpload` body
struct RequestedPart {
    number: u16,
    etag: String,
    crc: Option<String>,
}

fn parse_complete_body(body: &[u8]) -> Option<Vec<RequestedPart>> {
    let mut reader = Reader::from_reader(body);
    let mut parts = Vec::new();
    let mut current: Option<RequestedPart> = None;
    let mut text = String::new();
    loop {
        match reader.read_event().ok()? {
            Event::Start(start) => {
                let name = String::from_utf8_lossy(start.local_name().as_ref()).into_owned();
                if name == "Part" {
                    current = Some(RequestedPart {
                        number: 0,
                        etag: String::new(),
                        crc: None,
                    });
                }
                text.clear();
            }
            Event::Text(chunk) => text.push_str(&chunk.decode().ok()?),
            Event::GeneralRef(reference) => {
                text.push_str(match reference.decode().ok()?.as_ref() {
                    "quot" => "\"",
                    "amp" => "&",
                    "lt" => "<",
                    "gt" => ">",
                    "apos" => "'",
                    _ => return None,
                })
            }
            Event::End(end) => {
                let name = String::from_utf8_lossy(end.local_name().as_ref()).into_owned();
                match (name.as_str(), current.as_mut()) {
                    ("Part", Some(_)) => parts.push(current.take()?),
                    ("PartNumber", Some(part)) => part.number = text.trim().parse().ok()?,
                    ("ETag", Some(part)) => part.etag = text.trim().to_string(),
                    ("ChecksumCRC64NVME", Some(part)) => part.crc = Some(text.trim().to_string()),
                    _ => {}
                }
                text.clear();
            }
            Event::Eof => break,
            _ => {}
        }
    }
    Some(parts)
}

fn complete(
    state: &mut S3State,
    path: &str,
    upload_id: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
) -> Reply {
    if !state.uploads.contains_key(upload_id) {
        return Reply::error(404, "NoSuchUpload", "no such upload");
    }
    if let Some(reply) = precondition(state, path, headers) {
        return reply;
    }
    let Some(requested) = parse_complete_body(body).filter(|parts| !parts.is_empty()) else {
        return Reply::error(400, "MalformedXML", "bad complete body");
    };
    let upload = &state.uploads[upload_id];
    let declared = upload.checksum_algorithm.as_deref() == Some("CRC64NVME");
    if requested.iter().any(|part| part.crc.is_some() != declared) {
        return Reply::error(
            400,
            "InvalidRequest",
            "each Part carries ChecksumCRC64NVME exactly when Create declared CRC64NVME",
        );
    }
    let mut data = Vec::new();
    let mut previous = 0u16;
    for (index, want) in requested.iter().enumerate() {
        if want.number <= previous {
            return Reply::error(400, "InvalidPartOrder", "parts must ascend");
        }
        previous = want.number;
        let Some(part) = upload.parts.get(&want.number) else {
            return Reply::error(400, "InvalidPart", "part not uploaded");
        };
        if part.etag != want.etag {
            return Reply::error(400, "InvalidPart", "ETag differs");
        }
        if let Some(crc) = &want.crc
            && part.crc64nvme.map(to_header).as_deref() != Some(crc.as_str())
        {
            return Reply::error(400, "InvalidPart", "part checksum differs");
        }
        if index + 1 < requested.len() && part.data.len() < state.min_part_size {
            return Reply::error(400, "EntityTooSmall", "part too small");
        }
        data.extend_from_slice(&part.data);
    }
    let whole = crc64nvme(&data);
    let checksummed = upload.checksum_algorithm.as_deref() == Some("CRC64NVME");
    if let Some(sent) = headers.get("x-amz-checksum-crc64nvme")
        && from_header(sent) != Some(whole)
    {
        return Reply::error(400, "BadDigest", "full-object CRC64NVME mismatch");
    }
    let upload = state.uploads.remove(upload_id).expect("checked above");
    let version_id = state.version();
    let etag = format!(
        "\"{}-{}\"",
        &hex::encode(Sha256::digest(&data))[..32],
        requested.len()
    );
    let checksum_type = checksummed.then(|| {
        upload
            .checksum_type
            .clone()
            .unwrap_or_else(|| "FULL_OBJECT".to_string())
    });
    state.objects.insert(
        path.to_string(),
        StoredObject {
            data: Bytes::from(data),
            etag: etag.clone(),
            metadata: upload.metadata,
            crc64nvme: checksummed.then_some(whole),
            checksum_type: checksum_type.clone(),
            version_id: version_id.clone(),
        },
    );
    let (bucket, key) = bucket_and_key(path);
    let checksum = match &checksum_type {
        Some(kind) => format!(
            "<ChecksumCRC64NVME>{}</ChecksumCRC64NVME><ChecksumType>{kind}</ChecksumType>",
            to_header(whole)
        ),
        None => String::new(),
    };
    Reply::xml(
        200,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Location>http://mock/{bucket}/{key}</Location><Bucket>{bucket}</Bucket><Key>{key}</Key><ETag>{}</ETag>{checksum}</CompleteMultipartUploadResult>",
            etag.replace('"', "&quot;")
        ),
    )
    .header("x-amz-version-id", version_id)
}

/// `2025-01-01T00:00:00.000Z` for `time`
fn iso8601(time: SystemTime) -> String {
    let millis = time.duration_since(UNIX_EPOCH).unwrap().as_millis();
    let secs = i64::try_from(millis / 1000).unwrap();
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // days to a civil date (Howard Hinnant's algorithm)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        millis % 1000
    )
}

/// `ListMultipartUploads` of the bucket at `path`: uploads whose key starts with `prefix`,
/// sorted by key and then initiation, resuming after `key-marker`/`upload-id-marker`
fn list_uploads(state: &S3State, path: &str, query: &HashMap<String, String>) -> Reply {
    let bucket = path.trim_matches('/');
    let prefix = query.get("prefix").map_or("", String::as_str);
    let decode = |key: &str| {
        percent_encoding::percent_decode_str(key)
            .decode_utf8_lossy()
            .into_owned()
    };
    let mut listed: Vec<(String, SystemTime, &String)> = state
        .uploads
        .iter()
        .filter_map(|(id, upload)| {
            let (upload_bucket, key) = bucket_and_key(&upload.path);
            let key = decode(key);
            (upload_bucket == bucket && key.starts_with(prefix)).then_some((
                key,
                upload.initiated,
                id,
            ))
        })
        .collect();
    listed.sort();
    let start = match (query.get("key-marker"), query.get("upload-id-marker")) {
        (Some(key), Some(id)) => listed
            .iter()
            .position(|(k, _, i)| k == key && *i == id)
            .map_or(listed.len(), |index| index + 1),
        (Some(key), None) => listed
            .iter()
            .position(|(k, _, _)| k > key)
            .unwrap_or(listed.len()),
        _ => 0,
    };
    let max = query
        .get("max-uploads")
        .and_then(|m| m.parse().ok())
        .unwrap_or(1000usize)
        .min(state.list_uploads_page);
    let rest = &listed[start..];
    let page = &rest[..rest.len().min(max)];
    let truncated = rest.len() > page.len();
    let next = match (truncated, page.last()) {
        (true, Some((key, _, id))) => format!(
            "<NextKeyMarker>{key}</NextKeyMarker><NextUploadIdMarker>{id}</NextUploadIdMarker>"
        ),
        _ => "<NextKeyMarker></NextKeyMarker><NextUploadIdMarker></NextUploadIdMarker>".into(),
    };
    let uploads: String = page
        .iter()
        .map(|(key, initiated, id)| {
            format!(
                "<Upload><Key>{key}</Key><UploadId>{id}</UploadId><Initiator><ID>mock</ID><DisplayName>mock</DisplayName></Initiator><Owner><ID>mock</ID><DisplayName>mock</DisplayName></Owner><StorageClass>STANDARD</StorageClass><Initiated>{}</Initiated></Upload>",
                iso8601(*initiated)
            )
        })
        .collect();
    Reply::xml(
        200,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListMultipartUploadsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>{bucket}</Bucket><KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker>{next}<Prefix>{prefix}</Prefix><MaxUploads>{max}</MaxUploads><IsTruncated>{truncated}</IsTruncated>{uploads}</ListMultipartUploadsResult>"
        ),
    )
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// `ListObjectsV2` of the bucket at `path`: objects whose key starts with `prefix`, sorted by
/// key, paginated with `continuation-token` by `max-keys` or `list_objects_page`, whichever is
/// smaller
fn list_objects_v2(state: &S3State, path: &str, query: &HashMap<String, String>) -> Reply {
    let bucket = path.trim_matches('/');
    let prefix = query.get("prefix").map_or("", String::as_str);
    let decode = |key: &str| {
        percent_encoding::percent_decode_str(key)
            .decode_utf8_lossy()
            .into_owned()
    };
    let mut listed: Vec<(String, usize, String)> = state
        .objects
        .iter()
        .filter_map(|(obj_path, object)| {
            let (obj_bucket, key) = bucket_and_key(obj_path);
            let key = decode(key);
            (obj_bucket == bucket && key.starts_with(prefix)).then_some((
                key,
                object.data.len(),
                object.etag.clone(),
            ))
        })
        .collect();
    listed.sort_by(|a, b| a.0.cmp(&b.0));
    let start: usize = query
        .get("continuation-token")
        .and_then(|token| token.strip_prefix("tok-"))
        .and_then(|index| index.parse().ok())
        .unwrap_or(0)
        .min(listed.len());
    let max = query
        .get("max-keys")
        .and_then(|max| max.parse::<usize>().ok())
        .unwrap_or(1000)
        .min(state.list_objects_page)
        .max(1);
    let rest = &listed[start..];
    let page = &rest[..rest.len().min(max)];
    let truncated = rest.len() > page.len();
    let next = if truncated {
        format!(
            "<NextContinuationToken>tok-{}</NextContinuationToken>",
            start + page.len()
        )
    } else {
        String::new()
    };
    let contents: String = page
        .iter()
        .map(|(key, size, etag)| {
            format!(
                "<Contents><Key>{}</Key><LastModified>2025-01-01T00:00:00.000Z</LastModified><ETag>{}</ETag><Size>{size}</Size></Contents>",
                xml_escape(key),
                xml_escape(etag)
            )
        })
        .collect();
    Reply::xml(
        200,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{bucket}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{max}</MaxKeys><IsTruncated>{truncated}</IsTruncated>{contents}{next}</ListBucketResult>",
            xml_escape(prefix),
            page.len()
        ),
    )
}

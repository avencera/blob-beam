//! A fast in-memory S3 stand-in for local throughput benchmarks of blob-beam (and s5cmd)
//!
//! `GET`/`HEAD` serve synthetic objects whose bytes come from one shared pattern buffer, so a
//! response costs the server almost nothing but socket writes. Uploads (`PutObject` and the
//! multipart verbs) are read, CRC-64/NVME checked against any `x-amz-checksum-crc64nvme` the
//! client sent, and thrown away; only their size, ETag and CRC are kept so `HeadObject` can
//! prove them. Optional per-request first-byte latency and per-connection bandwidth model what
//! a real S3 frontend does, so request counts and part sizes show up in local numbers.
//!
//! ```text
//! loopback-s3 serve [--listen ADDR] [--ttfb-ms N] [--conn-mbps N] [--tls CERT KEY] [--port-file PATH]
//! loopback-s3 gen SIZE PATH
//! ```
//!
//! A synthetic object is any key whose last segment is `synth-<bytes>`; `gen` writes the same
//! bytes to a local file, so a download can be compared with `cmp` or `b3sum`

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use blob_beam::checksum::Crc64Nvme;
use bytes::Bytes;
use eyre::{Result, WrapErr, bail, eyre};
use http::{HeaderMap, Method, Request, Response, StatusCode};
use http_body::{Body, Frame, SizeHint};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use rand::{RngCore, SeedableRng};
use tokio::net::TcpListener;
use tokio::time::{Instant, Sleep};

/// The pattern length: not a power of two, so no object chunk lines up with it by accident
const PATTERN_LEN: usize = (64 << 20) + 4093;
/// The largest body frame handed to hyper
const FRAME: usize = 1 << 20;
const ETAG_PREFIX: &str = "\"synth-";

static PATTERN: OnceLock<Bytes> = OnceLock::new();

/// The pattern twice over, so any `FRAME`-sized slice starting inside the first copy is
/// contiguous
fn pattern() -> &'static Bytes {
    PATTERN.get_or_init(|| {
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x5eed_b10b);
        let mut once = vec![0u8; PATTERN_LEN];
        rng.fill_bytes(&mut once);
        let mut twice = Vec::with_capacity(PATTERN_LEN * 2);
        twice.extend_from_slice(&once);
        twice.extend_from_slice(&once);
        Bytes::from(twice)
    })
}

#[derive(Clone, Copy, Debug)]
struct Limits {
    ttfb: Duration,
    /// Bytes per second per request (each HTTP/1.1 request owns its connection), 0 for no cap
    rate: u64,
}

#[derive(Clone, Debug)]
struct Stored {
    size: u64,
    crc: Crc64Nvme,
    etag: String,
    checksummed: bool,
}

#[derive(Default)]
struct Upload {
    key: String,
    checksummed: bool,
    parts: BTreeMap<u32, Stored>,
}

#[derive(Default)]
struct State {
    objects: Mutex<HashMap<String, Stored>>,
    uploads: Mutex<HashMap<String, Upload>>,
    next_id: AtomicU64,
    bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    requests: AtomicU64,
}

type ResponseBody = BoxBody<Bytes, Infallible>;

fn full(status: StatusCode, body: impl Into<Bytes>) -> Response<ResponseBody> {
    let mut response = Response::new(Full::new(body.into()).boxed());
    *response.status_mut() = status;
    response
}

fn s3_error(status: StatusCode, code: &str, message: &str) -> Response<ResponseBody> {
    let mut response = full(
        status,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{message}</Message></Error>"
        ),
    );
    response
        .headers_mut()
        .insert("content-type", "application/xml".parse().expect("static"));
    response
}

/// The size a synthetic key names
fn synth_size(path: &str) -> Option<u64> {
    path.rsplit('/')
        .next()?
        .strip_prefix("synth-")?
        .parse()
        .ok()
}

fn synth_etag(size: u64) -> String {
    format!("{ETAG_PREFIX}{size}\"")
}

/// Paces one request's body to `rate` bytes per second
struct Pacer {
    rate: u64,
    started: Instant,
    sent: u64,
}

impl Pacer {
    fn new(rate: u64) -> Option<Self> {
        (rate > 0).then(|| Self {
            rate,
            started: Instant::now(),
            sent: 0,
        })
    }

    /// When the bytes counted so far are allowed to have gone out
    fn due(&self) -> Instant {
        self.started + Duration::from_secs_f64(self.sent as f64 / self.rate as f64)
    }
}

/// `[pos, end)` of a synthetic object, served as slices of the shared pattern
struct SynthBody {
    pos: u64,
    end: u64,
    pacer: Option<Pacer>,
    sleep: Option<Pin<Box<Sleep>>>,
    state: Arc<State>,
}

impl Body for SynthBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let this = self.get_mut();
        if this.pos >= this.end {
            return Poll::Ready(None);
        }
        if let Some(sleep) = &mut this.sleep {
            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            this.sleep = None;
        }
        if let Some(pacer) = &this.pacer {
            let due = pacer.due();
            if due > Instant::now() {
                let mut sleep = Box::pin(tokio::time::sleep_until(due));
                if sleep.as_mut().poll(cx).is_pending() {
                    this.sleep = Some(sleep);
                    return Poll::Pending;
                }
            }
        }
        let start = (this.pos % PATTERN_LEN as u64) as usize;
        let len = (FRAME as u64).min(this.end - this.pos) as usize;
        let slice = pattern().slice(start..start + len);
        this.pos += len as u64;
        if let Some(pacer) = &mut this.pacer {
            pacer.sent += len as u64;
        }
        this.state
            .bytes_out
            .fetch_add(len as u64, Ordering::Relaxed);
        Poll::Ready(Some(Ok(Frame::data(slice))))
    }

    fn is_end_stream(&self) -> bool {
        self.pos >= self.end
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.end - self.pos)
    }
}

/// `bytes=a-b`, `bytes=a-` or `bytes=-n` against `total`; `Err(())` when unsatisfiable
fn parse_range(header: &str, total: u64) -> Option<Result<(u64, u64), ()>> {
    let spec = header.trim().strip_prefix("bytes=")?;
    let (first, last) = spec.split_once('-')?;
    let range = if first.is_empty() {
        let suffix: u64 = last.parse().ok()?;
        if suffix == 0 || total == 0 {
            return Some(Err(()));
        }
        (total.saturating_sub(suffix), total - 1)
    } else {
        let start: u64 = first.parse().ok()?;
        let end = if last.is_empty() {
            total.saturating_sub(1)
        } else {
            last.parse::<u64>().ok()?.min(total.saturating_sub(1))
        };
        if start >= total || end < start {
            return Some(Err(()));
        }
        (start, end)
    };
    Some(Ok(range))
}

fn query_map(query: Option<&str>) -> HashMap<String, String> {
    query
        .unwrap_or("")
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((name, value)) => (name.to_string(), value.to_string()),
            None => (pair.to_string(), String::new()),
        })
        .collect()
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

async fn handle(
    request: Request<Incoming>,
    state: Arc<State>,
    limits: Limits,
) -> Result<Response<ResponseBody>, Infallible> {
    state.requests.fetch_add(1, Ordering::Relaxed);
    let (parts, body) = request.into_parts();
    let path = parts.uri.path().to_string();
    let query = query_map(parts.uri.query());
    let response = match parts.method {
        Method::GET | Method::HEAD if query.contains_key("uploads") => {
            // ListMultipartUploads: nothing left open worth reporting
            full(
                StatusCode::OK,
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListMultipartUploadsResult><Bucket>bench</Bucket><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>",
            )
        }
        Method::GET if query.contains_key("uploadId") => {
            s3_error(StatusCode::NOT_FOUND, "NoSuchUpload", "parts are not kept")
        }
        Method::GET | Method::HEAD => {
            read(&parts.method, &path, &parts.headers, &state, limits).await
        }
        Method::PUT => match receive(body, &parts.headers, &state, limits).await {
            Err(response) => *response,
            Ok(stored) => {
                if let (Some(number), Some(id)) = (query.get("partNumber"), query.get("uploadId")) {
                    let Ok(number) = number.parse::<u32>() else {
                        return Ok(s3_error(StatusCode::BAD_REQUEST, "InvalidArgument", "part"));
                    };
                    let mut uploads = state.uploads.lock().expect("lock");
                    let Some(upload) = uploads.get_mut(id) else {
                        return Ok(s3_error(StatusCode::NOT_FOUND, "NoSuchUpload", "no upload"));
                    };
                    upload.parts.insert(number, stored.clone());
                } else {
                    state
                        .objects
                        .lock()
                        .expect("lock")
                        .insert(path.clone(), stored.clone());
                }
                let mut response = full(StatusCode::OK, Bytes::new());
                let headers = response.headers_mut();
                headers.insert("etag", stored.etag.parse().expect("etag"));
                if stored.checksummed {
                    headers.insert(
                        "x-amz-checksum-crc64nvme",
                        stored.crc.to_base64().parse().expect("base64"),
                    );
                    headers.insert("x-amz-checksum-type", "FULL_OBJECT".parse().expect("s"));
                }
                response
            }
        },
        Method::POST if query.contains_key("uploads") => {
            drain(body).await;
            let id = format!(
                "bench-{}",
                state.next_id.fetch_add(1, Ordering::Relaxed) + 1
            );
            let checksummed =
                header(&parts.headers, "x-amz-checksum-algorithm") == Some("CRC64NVME");
            state.uploads.lock().expect("lock").insert(
                id.clone(),
                Upload {
                    key: path.clone(),
                    checksummed,
                    parts: BTreeMap::new(),
                },
            );
            let key = path.trim_start_matches('/');
            full(
                StatusCode::OK,
                format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult><Bucket>bench</Bucket><Key>{key}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                ),
            )
        }
        Method::POST if query.contains_key("delete") => {
            // DeleteObjects (what `s5cmd rm` sends): every listed key under this bucket goes
            match body.collect().await {
                Err(_) => s3_error(StatusCode::BAD_REQUEST, "IncompleteBody", "body"),
                Ok(body) => {
                    let text = String::from_utf8_lossy(&body.to_bytes()).into_owned();
                    let bucket = path.trim_end_matches('/');
                    let mut deleted = String::new();
                    let mut objects = state.objects.lock().expect("lock");
                    for key in text
                        .split("<Key>")
                        .skip(1)
                        .filter_map(|rest| rest.split("</Key>").next())
                    {
                        objects.remove(&format!("{bucket}/{key}"));
                        deleted.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
                    }
                    full(
                        StatusCode::OK,
                        format!(
                            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><DeleteResult>{deleted}</DeleteResult>"
                        ),
                    )
                }
            }
        }
        Method::POST if query.contains_key("uploadId") => {
            let body = body.collect().await.map(|body| body.to_bytes());
            let id = &query["uploadId"];
            match body {
                Err(_) => s3_error(StatusCode::BAD_REQUEST, "IncompleteBody", "body"),
                Ok(body) => complete(id, &body, &parts.headers, &state),
            }
        }
        Method::DELETE if query.contains_key("uploadId") => {
            drain(body).await;
            match state
                .uploads
                .lock()
                .expect("lock")
                .remove(&query["uploadId"])
            {
                Some(_) => full(StatusCode::NO_CONTENT, Bytes::new()),
                None => s3_error(StatusCode::NOT_FOUND, "NoSuchUpload", "no upload"),
            }
        }
        Method::DELETE => {
            drain(body).await;
            state.objects.lock().expect("lock").remove(&path);
            full(StatusCode::NO_CONTENT, Bytes::new())
        }
        _ => s3_error(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", "method"),
    };
    if !limits.ttfb.is_zero() {
        tokio::time::sleep(limits.ttfb).await;
    }
    Ok(response)
}

async fn drain(mut body: Incoming) {
    while let Some(Ok(_)) = body.frame().await {}
}

async fn read(
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    state: &Arc<State>,
    limits: Limits,
) -> Response<ResponseBody> {
    let stored = state.objects.lock().expect("lock").get(path).cloned();
    if let Some(stored) = stored {
        if method == Method::GET {
            return s3_error(StatusCode::NOT_FOUND, "NoSuchKey", "uploads are not kept");
        }
        let mut response = full(StatusCode::OK, Bytes::new());
        let out = response.headers_mut();
        out.insert("content-length", stored.size.into());
        out.insert("etag", stored.etag.parse().expect("etag"));
        out.insert(
            "last-modified",
            "Wed, 01 Jan 2025 00:00:00 GMT".parse().expect("s"),
        );
        // the CRC is always computed, so bench scripts can compare uploads from every tool
        if header(headers, "x-amz-checksum-mode") == Some("ENABLED") {
            out.insert(
                "x-amz-checksum-crc64nvme",
                stored.crc.to_base64().parse().expect("b64"),
            );
            out.insert("x-amz-checksum-type", "FULL_OBJECT".parse().expect("s"));
        }
        return response;
    }
    let Some(total) = synth_size(path) else {
        return s3_error(StatusCode::NOT_FOUND, "NoSuchKey", "no such key");
    };
    let etag = synth_etag(total);
    if let Some(want) = header(headers, "if-match")
        && want != etag
    {
        return s3_error(
            StatusCode::PRECONDITION_FAILED,
            "PreconditionFailed",
            "etag",
        );
    }
    let (status, start, end) = match header(headers, "range").and_then(|r| parse_range(r, total)) {
        None => (StatusCode::OK, 0, total),
        Some(Ok((first, last))) => (StatusCode::PARTIAL_CONTENT, first, last + 1),
        Some(Err(())) => {
            let mut response = s3_error(
                StatusCode::RANGE_NOT_SATISFIABLE,
                "InvalidRange",
                "range not satisfiable",
            );
            response.headers_mut().insert(
                "content-range",
                format!("bytes */{total}").parse().expect("range"),
            );
            return response;
        }
    };
    let body: ResponseBody = if method == Method::HEAD {
        Full::new(Bytes::new()).boxed()
    } else {
        SynthBody {
            pos: start,
            end,
            pacer: Pacer::new(limits.rate),
            sleep: None,
            state: state.clone(),
        }
        .boxed()
    };
    let mut response = Response::new(body);
    *response.status_mut() = status;
    let out = response.headers_mut();
    out.insert("content-length", (end - start).into());
    out.insert("accept-ranges", "bytes".parse().expect("s"));
    out.insert("etag", etag.parse().expect("etag"));
    out.insert(
        "last-modified",
        "Wed, 01 Jan 2025 00:00:00 GMT".parse().expect("s"),
    );
    out.insert(
        "content-type",
        "application/octet-stream".parse().expect("s"),
    );
    if status == StatusCode::PARTIAL_CONTENT {
        out.insert(
            "content-range",
            format!("bytes {start}-{}/{total}", end - 1)
                .parse()
                .expect("range"),
        );
    }
    response
}

/// Reads an upload body, CRC-checking it against the header the client sent
async fn receive(
    mut body: Incoming,
    headers: &HeaderMap,
    state: &Arc<State>,
    limits: Limits,
) -> Result<Stored, Box<Response<ResponseBody>>> {
    let mut crc: Option<Crc64Nvme> = None;
    let mut size = 0u64;
    let mut pacer = Pacer::new(limits.rate);
    while let Some(frame) = body.frame().await {
        let frame =
            frame.map_err(|_| s3_error(StatusCode::BAD_REQUEST, "IncompleteBody", "body"))?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        let piece = Crc64Nvme::of(&data);
        crc = Some(match crc {
            None => piece,
            Some(crc) => crc.combine(piece, data.len() as u64),
        });
        size += data.len() as u64;
        state
            .bytes_in
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        if let Some(pacer) = &mut pacer {
            pacer.sent += data.len() as u64;
            tokio::time::sleep_until(pacer.due()).await;
        }
    }
    let crc = crc.unwrap_or_else(|| Crc64Nvme::of(&[]));
    if let Some(length) = header(headers, "content-length").and_then(|v| v.parse::<u64>().ok())
        && length != size
    {
        return Err(Box::new(s3_error(
            StatusCode::BAD_REQUEST,
            "IncompleteBody",
            "length",
        )));
    }
    let sent = header(headers, "x-amz-checksum-crc64nvme");
    if let Some(sent) = sent {
        let Ok(sent) = Crc64Nvme::from_base64(sent) else {
            return Err(Box::new(s3_error(
                StatusCode::BAD_REQUEST,
                "InvalidDigest",
                "crc",
            )));
        };
        if sent != crc {
            return Err(Box::new(s3_error(
                StatusCode::BAD_REQUEST,
                "BadDigest",
                "the CRC64NVME you specified did not match the calculated checksum",
            )));
        }
    }
    Ok(Stored {
        size,
        crc,
        etag: format!("\"{:016x}{:016x}\"", crc.value(), size),
        checksummed: sent.is_some(),
    })
}

fn complete(
    id: &str,
    body: &[u8],
    headers: &HeaderMap,
    state: &Arc<State>,
) -> Response<ResponseBody> {
    let Some(upload) = state.uploads.lock().expect("lock").remove(id) else {
        return s3_error(StatusCode::NOT_FOUND, "NoSuchUpload", "no upload");
    };
    let text = String::from_utf8_lossy(body);
    let mut numbers = Vec::new();
    let mut rest = text.as_ref();
    while let Some(at) = rest.find("<PartNumber>") {
        rest = &rest[at + "<PartNumber>".len()..];
        let Some(end) = rest.find("</PartNumber>") else {
            break;
        };
        match rest[..end].trim().parse::<u32>() {
            Ok(number) => numbers.push(number),
            Err(_) => return s3_error(StatusCode::BAD_REQUEST, "MalformedXML", "part number"),
        }
    }
    if numbers.is_empty() || numbers.windows(2).any(|pair| pair[0] >= pair[1]) {
        return s3_error(StatusCode::BAD_REQUEST, "InvalidPartOrder", "part order");
    }
    let mut whole: Option<Crc64Nvme> = None;
    let mut size = 0u64;
    for number in &numbers {
        let Some(part) = upload.parts.get(number) else {
            return s3_error(StatusCode::BAD_REQUEST, "InvalidPart", "missing part");
        };
        whole = Some(match whole {
            None => part.crc,
            Some(crc) => crc.combine(part.crc, part.size),
        });
        size += part.size;
    }
    let whole = whole.expect("at least one part");
    if let Some(sent) = header(headers, "x-amz-checksum-crc64nvme") {
        match Crc64Nvme::from_base64(sent) {
            Ok(sent) if sent == whole => {}
            _ => return s3_error(StatusCode::BAD_REQUEST, "BadDigest", "whole-object CRC"),
        }
    }
    let etag = format!("\"{:016x}{:016x}-{}\"", whole.value(), size, numbers.len());
    state.objects.lock().expect("lock").insert(
        upload.key.clone(),
        Stored {
            size,
            crc: whole,
            etag: etag.clone(),
            checksummed: upload.checksummed,
        },
    );
    eprintln!(
        "loopback-s3: completed {} ({size} bytes, {} parts, crc64nvme {})",
        upload.key,
        numbers.len(),
        whole.to_base64()
    );
    let checksum = if upload.checksummed {
        format!(
            "<ChecksumCRC64NVME>{}</ChecksumCRC64NVME><ChecksumType>FULL_OBJECT</ChecksumType>",
            whole.to_base64()
        )
    } else {
        String::new()
    };
    let key = upload.key.trim_start_matches('/');
    full(
        StatusCode::OK,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult><Location>http://bench/{key}</Location><Bucket>bench</Bucket><Key>{key}</Key><ETag>{}</ETag>{checksum}</CompleteMultipartUploadResult>",
            etag.replace('"', "&quot;")
        ),
    )
}

fn tls_acceptor(cert: &PathBuf, key: &PathBuf) -> Result<tokio_rustls::TlsAcceptor> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let certs = CertificateDer::pem_file_iter(cert)
        .wrap_err("reading the certificate")?
        .collect::<Result<Vec<_>, _>>()
        .wrap_err("parsing the certificate")?;
    let key = PrivateKeyDer::from_pem_file(key).wrap_err("reading the key")?;
    let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_no_client_auth()
    .with_single_cert(certs, key)?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

async fn serve(args: &[String]) -> Result<()> {
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut limits = Limits {
        ttfb: Duration::ZERO,
        rate: 0,
    };
    let mut tls = None;
    let mut port_file = None;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        let mut value = || rest.next().ok_or_else(|| eyre!("{arg} needs a value"));
        match arg.as_str() {
            "--listen" => listen = value()?.parse()?,
            "--ttfb-ms" => limits.ttfb = Duration::from_millis(value()?.parse()?),
            "--conn-mbps" => limits.rate = value()?.parse::<u64>()? * 1_000_000,
            "--port-file" => port_file = Some(PathBuf::from(value()?)),
            "--tls" => {
                let cert = PathBuf::from(value()?);
                let key = PathBuf::from(value()?);
                tls = Some(tls_acceptor(&cert, &key)?);
            }
            other => bail!("unknown argument {other}"),
        }
    }
    pattern();
    let listener = TcpListener::bind(listen).await?;
    let addr = listener.local_addr()?;
    if let Some(path) = &port_file {
        std::fs::write(path, addr.port().to_string())?;
    }
    eprintln!(
        "loopback-s3: listening on {addr} ({}, ttfb {:?}, {} MB/s per connection)",
        if tls.is_some() { "https" } else { "http" },
        limits.ttfb,
        if limits.rate == 0 {
            "unlimited".to_string()
        } else {
            (limits.rate / 1_000_000).to_string()
        }
    );
    let state = Arc::new(State::default());
    {
        let state = state.clone();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            eprintln!(
                "loopback-s3: {} requests, {} bytes out, {} bytes in",
                state.requests.load(Ordering::Relaxed),
                state.bytes_out.load(Ordering::Relaxed),
                state.bytes_in.load(Ordering::Relaxed)
            );
            std::process::exit(0);
        });
    }
    loop {
        let (stream, _) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let state = state.clone();
        let tls = tls.clone();
        tokio::spawn(async move {
            let service = service_fn(move |request| handle(request, state.clone(), limits));
            let builder = http1::Builder::new();
            match tls {
                Some(acceptor) => {
                    if let Ok(stream) = acceptor.accept(stream).await {
                        let _ = builder
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    }
                }
                None => {
                    let _ = builder
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                }
            }
        });
    }
}

/// Writes the synthetic object of `size` bytes to `path`
fn generate(size: u64, path: &PathBuf) -> Result<()> {
    let mut file = std::io::BufWriter::with_capacity(
        8 << 20,
        std::fs::File::create(path).wrap_err_with(|| format!("creating {}", path.display()))?,
    );
    let pattern = pattern();
    let mut pos = 0u64;
    while pos < size {
        let start = (pos % PATTERN_LEN as u64) as usize;
        let len = (FRAME as u64).min(size - pos) as usize;
        file.write_all(&pattern[start..start + len])?;
        pos += len as u64;
    }
    file.flush()?;
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("serve") => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(serve(&args[1..])),
        Some("gen") if args.len() == 3 => generate(args[1].parse()?, &PathBuf::from(&args[2])),
        _ => bail!(
            "usage: loopback-s3 serve [--listen ADDR] [--ttfb-ms N] [--conn-mbps N] [--tls CERT KEY] [--port-file PATH]\n       loopback-s3 gen SIZE PATH"
        ),
    }
}

//! Local throughput harness comparing a per-file schedule (8 parts/object, serial split
//! objects per file, N concurrent files) against the global scheduler on a deterministic
//! synthetic tree against a rate-limited, fixed-latency sink S3 server
//!
//! Run via `just bench-upload` (excluded from default `cargo test` with `#[ignore]`).
//! `BLOB_BEAM_BENCH_DIGEST=metadata` gives the global-scheduler run pre-upload BLAKE3 metadata (per object,
//! plus a whole-file group per split file), and `BLOB_BEAM_BENCH_HASH_AHEAD=<bytes>` sets its
//! hash-ahead budget.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use blob_beam::cache::drop_page_cache;
use blob_beam::checksum::Crc64Nvme;
use blob_beam::source::{Addressing, S3Auth, S3Endpoint};
use blob_beam::transport::{Transport, TransportConfig};
use blob_beam::types::Blake3Hex;
use blob_beam::upload::{
    BulkUploadOptions, ContentDigest, LocalRange, ObjectMetadata, Overwrite, PartSize, ReadMode,
    S3ObjectTarget, S3Provider, SinglePutMax, StateDir, UploadBudget, UploadConfig, UploadEvent,
    UploadJob, UploadOutcome, UploadPlan, UploadSource, Uploader, WholeFileDigest,
    WholeFileDigestMode,
};
use bytes::Bytes;
use futures::StreamExt;
use quick_xml::Reader;
use quick_xml::events::Event;
use serde::Serialize;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

const KIB: u64 = 1 << 10;
const MIB: u64 = 1 << 20;

/// Per-connection throughput cap standing in for S3's single-stream ceiling
const PER_CONN_BYTES_PER_SEC: u64 = 100_000_000; // 100 MB/s
/// Fixed per-request latency standing in for in-region S3 RTT
const REQUEST_LATENCY: Duration = Duration::from_millis(25);
/// Shared connection budget for both schedules
const CONNECTIONS: usize = 48;
/// Multipart part size and single-PUT threshold
const PART_SIZE: u64 = 8 * MIB;
/// Total buffer memory shared by both schedules (64 × 8 MiB buffers)
const TOTAL_MEMORY: u64 = 64 * PART_SIZE;
/// Reference schedule per-object part concurrency
const REF_PARTS_PER_OBJECT: usize = 8;
/// Reference schedule concurrent files
const REF_FILE_CONCURRENCY: usize = 32;
/// Active-stream sampling cadence
const SAMPLE_INTERVAL: Duration = Duration::from_millis(50);

/// Removes the disk-backed scratch directory on drop (including on panic)
struct ScratchDir(PathBuf);

impl ScratchDir {
    fn create() -> Self {
        let base = std::env::var_os("BLOB_BEAM_BENCH_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                let home = std::env::var_os("HOME").expect("HOME set");
                PathBuf::from(home).join(".cache/blob-beam-bench")
            });
        let dir = base.join(format!("run-{}", std::process::id()));
        if dir.exists() {
            let _ = std::fs::remove_dir_all(&dir);
        }
        std::fs::create_dir_all(&dir).expect("create bench scratch dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// ---------------------------------------------------------------------------
// Lean HTTP/1.1 keep-alive sink S3 server with per-connection token bucket
// and fixed request latency
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct PartDigest {
    len: u64,
    blake3: Blake3Hex,
    crc64nvme: Option<Crc64Nvme>,
    etag: String,
}

#[derive(Clone, Debug)]
struct SinkObject {
    total_len: u64,
    crc64nvme: Option<Crc64Nvme>,
    parts: Vec<(u64, Blake3Hex)>,
}

struct OpenSinkUpload {
    path: String,
    checksummed: bool,
    parts: BTreeMap<u16, PartDigest>,
}

struct SinkState {
    objects: HashMap<String, SinkObject>,
    uploads: HashMap<String, OpenSinkUpload>,
    next_upload: u64,
    next_version: u64,
}

struct SinkServer {
    addr: SocketAddr,
    state: Arc<Mutex<SinkState>>,
    active_parts: Arc<AtomicUsize>,
    active_puts: Arc<AtomicUsize>,
    done: Arc<DoneTimes>,
    task: tokio::task::JoinHandle<()>,
}

/// When the sink last finished an `UploadPart` and a `PutObject`, in nanoseconds since `epoch`
struct DoneTimes {
    epoch: Instant,
    last_part_ns: AtomicU64,
    last_put_ns: AtomicU64,
}

impl DoneTimes {
    fn mark(&self, slot: &AtomicU64) {
        let now = u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX);
        slot.fetch_max(now, Ordering::Relaxed);
    }

    /// The last part and last single PUT, in seconds since `since`; `None` for a lane that sent
    /// nothing
    fn last_since(&self, since: Instant) -> (Option<f64>, Option<f64>) {
        let base = since.duration_since(self.epoch).as_secs_f64();
        let secs = |slot: &AtomicU64| match slot.load(Ordering::Relaxed) {
            0 => None,
            ns => Some(ns as f64 / 1e9 - base),
        };
        (secs(&self.last_part_ns), secs(&self.last_put_ns))
    }
}

/// How the sink treats bodies
#[derive(Clone, Copy)]
struct SinkOptions {
    per_conn_bps: u64,
    latency: Duration,
    /// BLAKE3 every part and PUT body for byte-exact checks (costly at GB/s); without it the sink
    /// checks the CRC-64/NVME each request carries
    blake3: bool,
}

impl Drop for SinkServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl SinkServer {
    async fn start(options: SinkOptions) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(SinkState {
            objects: HashMap::new(),
            uploads: HashMap::new(),
            next_upload: 1,
            next_version: 1,
        }));
        let active_parts = Arc::new(AtomicUsize::new(0));
        let active_puts = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(DoneTimes {
            epoch: Instant::now(),
            last_part_ns: AtomicU64::new(0),
            last_put_ns: AtomicU64::new(0),
        });

        let s = state.clone();
        let ap = active_parts.clone();
        let aput = active_puts.clone();
        let dn = done.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let _ = stream.set_nodelay(true);
                let s = s.clone();
                let ap = ap.clone();
                let aput = aput.clone();
                let dn = dn.clone();
                tokio::spawn(async move {
                    let _ = serve_conn(stream, s, ap, aput, dn, options).await;
                });
            }
        });
        Self {
            addr,
            state,
            active_parts,
            active_puts,
            done,
            task,
        }
    }

    fn base(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn objects(&self) -> HashMap<String, SinkObject> {
        self.state.lock().unwrap().objects.clone()
    }

    fn open_uploads(&self) -> usize {
        self.state.lock().unwrap().uploads.len()
    }
}

struct InflightGuard<'a>(&'a AtomicUsize);
impl<'a> InflightGuard<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}
impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Simple per-connection token bucket capping read throughput at `bytes_per_sec`
struct TokenBucket {
    bytes_per_sec: f64,
    burst: f64,
    tokens: f64,
    last: Instant,
}

impl TokenBucket {
    fn new(bytes_per_sec: u64) -> Self {
        let burst = (256 * KIB) as f64;
        Self {
            bytes_per_sec: bytes_per_sec as f64,
            burst,
            tokens: burst,
            last: Instant::now(),
        }
    }

    async fn consume(&mut self, bytes: usize) {
        if bytes == 0 || self.bytes_per_sec <= 0.0 {
            return;
        }
        let now = Instant::now();
        let elapsed = now.duration_since(self.last).as_secs_f64();
        self.last = now;
        self.tokens = (self.tokens + elapsed * self.bytes_per_sec).min(self.burst);
        self.tokens -= bytes as f64;
        if self.tokens < 0.0 {
            let wait_secs = -self.tokens / self.bytes_per_sec;
            tokio::time::sleep(Duration::from_secs_f64(wait_secs)).await;
            self.last = Instant::now();
            self.tokens = 0.0;
        }
    }
}

async fn serve_conn(
    stream: TcpStream,
    state: Arc<Mutex<SinkState>>,
    active_parts: Arc<AtomicUsize>,
    active_puts: Arc<AtomicUsize>,
    done: Arc<DoneTimes>,
    options: SinkOptions,
) -> std::io::Result<()> {
    let SinkOptions {
        per_conn_bps,
        latency,
        blake3,
    } = options;
    let mut reader = BufReader::with_capacity(256 * 1024, stream);
    let mut bucket = TokenBucket::new(per_conn_bps);
    let mut scratch = vec![0u8; 256 * 1024];

    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            return Ok(());
        }
        let mut parts = line.split_whitespace();
        let method = parts.next().unwrap_or_default().to_string();
        let target = parts.next().unwrap_or_default().to_string();
        if method.is_empty() {
            return Ok(());
        }
        let mut headers = HashMap::new();
        loop {
            let mut header = String::new();
            let hn = reader.read_line(&mut header).await?;
            if hn == 0 {
                return Ok(());
            }
            let trimmed = header.trim_end();
            if trimmed.is_empty() {
                break;
            }
            if let Some((name, value)) = trimmed.split_once(':') {
                headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
            }
        }
        let close = headers
            .get("connection")
            .is_some_and(|v| v.eq_ignore_ascii_case("close"));
        let content_len: usize = headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);

        let (path, raw_query) = target
            .split_once('?')
            .map_or((target.as_str(), ""), |(p, q)| (p, q));
        let query = parse_query(raw_query);
        let is_part =
            method == "PUT" && query.contains_key("uploadId") && query.contains_key("partNumber");
        let is_put = method == "PUT" && !query.contains_key("uploadId");

        let _lane_guard = if is_part {
            Some(InflightGuard::new(&active_parts))
        } else if is_put {
            Some(InflightGuard::new(&active_puts))
        } else {
            None
        };

        // stream body through BLAKE3 + CRC64NVME under the per-connection token bucket,
        // keeping only tiny XML control bodies in RAM
        let keep_body = method == "POST" && query.contains_key("uploadId");
        let mut small_body = if keep_body {
            Vec::with_capacity(content_len)
        } else {
            Vec::new()
        };
        let mut blake3_hasher = blake3::Hasher::new();
        // one running digest rather than a combine per read, which costs more than the CRC
        let mut crc_digest = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc64Nvme);
        let mut remaining = content_len;
        while remaining > 0 {
            let to_read = remaining.min(scratch.len());
            reader.read_exact(&mut scratch[..to_read]).await?;
            if is_part || is_put {
                bucket.consume(to_read).await;
                if blake3 {
                    blake3_hasher.update(&scratch[..to_read]);
                }
                crc_digest.update(&scratch[..to_read]);
            }
            if keep_body {
                small_body.extend_from_slice(&scratch[..to_read]);
            }
            remaining -= to_read;
        }
        let body_blake3 = Blake3Hex::from_bytes(*blake3_hasher.finalize().as_bytes());
        let body_crc = Crc64Nvme::from_u64(crc_digest.finalize());

        // fixed per-request latency (in-region S3 RTT)
        if !latency.is_zero() {
            tokio::time::sleep(latency).await;
        }

        let (status, resp_headers, resp_body) = handle_sink_request(
            &state,
            &method,
            path,
            &query,
            &headers,
            content_len as u64,
            body_blake3,
            body_crc,
            &small_body,
        );
        if is_part {
            done.mark(&done.last_part_ns);
        } else if is_put {
            done.mark(&done.last_put_ns);
        }

        let mut head = format!("HTTP/1.1 {status} OK\r\n");
        for (k, v) in &resp_headers {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        head.push_str(&format!("Content-Length: {}\r\n", resp_body.len()));
        if close {
            head.push_str("Connection: close\r\n\r\n");
        } else {
            head.push_str("Connection: keep-alive\r\n\r\n");
        }
        let stream = reader.get_mut();
        stream.write_all(head.as_bytes()).await?;
        if method != "HEAD" && !resp_body.is_empty() {
            stream.write_all(&resp_body).await?;
        }
        stream.flush().await?;
        if close {
            return Ok(());
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_sink_request(
    state: &Arc<Mutex<SinkState>>,
    method: &str,
    path: &str,
    query: &HashMap<String, String>,
    headers: &HashMap<String, String>,
    body_len: u64,
    body_blake3: Blake3Hex,
    body_crc: Crc64Nvme,
    xml_body: &[u8],
) -> (u16, Vec<(String, String)>, Bytes) {
    let mut state = state.lock().unwrap();
    let has = |k: &str| query.contains_key(k);

    if method == "PUT" && !has("uploadId") {
        // PutObject
        let crc = if let Some(sent) = headers.get("x-amz-checksum-crc64nvme") {
            let parsed = Crc64Nvme::from_base64(sent).expect("valid CRC header");
            assert_eq!(parsed, body_crc, "PutObject CRC64NVME mismatch on {path}");
            Some(parsed)
        } else {
            None
        };
        let etag = format!("\"{}\"", &body_blake3.to_string()[..32]);
        let ver = format!("v-{}", state.next_version);
        state.next_version += 1;
        state.objects.insert(
            path.to_string(),
            SinkObject {
                total_len: body_len,
                crc64nvme: crc,
                parts: vec![(body_len, body_blake3)],
            },
        );
        let mut h = vec![("ETag".into(), etag), ("x-amz-version-id".into(), ver)];
        if let Some(crc) = crc {
            h.push(("x-amz-checksum-crc64nvme".into(), crc.to_base64()));
            h.push(("x-amz-checksum-type".into(), "FULL_OBJECT".into()));
        }
        return (200, h, Bytes::new());
    }

    if method == "POST" && has("uploads") {
        // CreateMultipartUpload
        let id = format!("sink-up-{}", state.next_upload);
        state.next_upload += 1;
        let checksummed = headers
            .get("x-amz-checksum-algorithm")
            .is_some_and(|v| v == "CRC64NVME");
        state.uploads.insert(
            id.clone(),
            OpenSinkUpload {
                path: path.to_string(),
                checksummed,
                parts: BTreeMap::new(),
            },
        );
        let (bucket, key) = path
            .trim_start_matches('/')
            .split_once('/')
            .unwrap_or((path, ""));
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
        );
        return (
            200,
            vec![("Content-Type".into(), "application/xml".into())],
            Bytes::from(xml),
        );
    }

    if method == "PUT" && has("uploadId") && has("partNumber") {
        // UploadPart
        let upload_id = &query["uploadId"];
        let number: u16 = query["partNumber"].parse().unwrap();
        let crc = if let Some(sent) = headers.get("x-amz-checksum-crc64nvme") {
            let parsed = Crc64Nvme::from_base64(sent).expect("valid CRC header");
            assert_eq!(
                parsed, body_crc,
                "UploadPart {number} CRC mismatch on {path}"
            );
            Some(parsed)
        } else {
            None
        };
        let etag = format!("\"{}\"", &body_blake3.to_string()[..32]);
        let upload = state.uploads.get_mut(upload_id).expect("upload exists");
        upload.parts.insert(
            number,
            PartDigest {
                len: body_len,
                blake3: body_blake3,
                crc64nvme: crc,
                etag: etag.clone(),
            },
        );
        let mut h = vec![("ETag".into(), etag)];
        if let Some(crc) = crc {
            h.push(("x-amz-checksum-crc64nvme".into(), crc.to_base64()));
        }
        return (200, h, Bytes::new());
    }

    if method == "POST" && has("uploadId") {
        // CompleteMultipartUpload
        let upload_id = &query["uploadId"];
        let requested = parse_complete_part_numbers(xml_body);
        let upload = state.uploads.remove(upload_id).expect("upload exists");
        assert_eq!(upload.path, path);
        let mut total_len = 0u64;
        let mut whole_crc: Option<Crc64Nvme> = None;
        let mut parts_out = Vec::with_capacity(requested.len());
        for (number, want_etag) in &requested {
            let part = upload.parts.get(number).expect("part uploaded");
            assert_eq!(&part.etag, want_etag, "ETag mismatch on complete");
            total_len += part.len;
            if let Some(pcrc) = part.crc64nvme {
                whole_crc = Some(match whole_crc {
                    None => pcrc,
                    Some(acc) => acc.combine(pcrc, part.len),
                });
            }
            parts_out.push((part.len, part.blake3));
        }
        if upload.checksummed {
            let sent = headers
                .get("x-amz-checksum-crc64nvme")
                .and_then(|s| Crc64Nvme::from_base64(s).ok())
                .expect("Complete carries full-object CRC");
            assert_eq!(Some(sent), whole_crc, "Complete full-object CRC mismatch");
        }
        let ver = format!("v-{}", state.next_version);
        state.next_version += 1;
        let etag = format!("\"mp-{}-{}\"", state.next_version, requested.len());
        state.objects.insert(
            path.to_string(),
            SinkObject {
                total_len,
                crc64nvme: whole_crc,
                parts: parts_out,
            },
        );
        let (bucket, key) = path
            .trim_start_matches('/')
            .split_once('/')
            .unwrap_or((path, ""));
        let checksum_xml = match whole_crc {
            Some(c) => format!(
                "<ChecksumCRC64NVME>{}</ChecksumCRC64NVME><ChecksumType>FULL_OBJECT</ChecksumType>",
                c.to_base64()
            ),
            None => String::new(),
        };
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult><Location>http://sink/{bucket}/{key}</Location><Bucket>{bucket}</Bucket><Key>{key}</Key><ETag>{}</ETag>{checksum_xml}</CompleteMultipartUploadResult>",
            etag.replace('"', "&quot;")
        );
        return (
            200,
            vec![
                ("Content-Type".into(), "application/xml".into()),
                ("x-amz-version-id".into(), ver),
            ],
            Bytes::from(xml),
        );
    }

    if method == "DELETE" && has("uploadId") {
        let upload_id = &query["uploadId"];
        state.uploads.remove(upload_id);
        return (204, Vec::new(), Bytes::new());
    }

    (400, Vec::new(), Bytes::from_static(b"unsupported"))
}

fn parse_query(raw: &str) -> HashMap<String, String> {
    raw.split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (k.to_string(), v.to_string())
        })
        .collect()
}

fn parse_complete_part_numbers(xml: &[u8]) -> Vec<(u16, String)> {
    let mut reader = Reader::from_reader(xml);
    let mut out = Vec::new();
    let mut cur_num = 0u16;
    let mut cur_etag = String::new();
    let mut text = String::new();
    loop {
        match reader.read_event().unwrap() {
            Event::Start(_) => text.clear(),
            Event::Text(chunk) => text.push_str(&chunk.decode().unwrap()),
            Event::GeneralRef(r) => {
                if r.decode().unwrap().as_ref() == "quot" {
                    text.push('"');
                }
            }
            Event::End(end) => {
                let name = String::from_utf8_lossy(end.local_name().as_ref()).into_owned();
                match name.as_str() {
                    "PartNumber" => cur_num = text.trim().parse().unwrap(),
                    "ETag" => cur_etag = text.trim().to_string(),
                    "Part" => out.push((cur_num, std::mem::take(&mut cur_etag))),
                    _ => {}
                }
                text.clear();
            }
            Event::Eof => break,
            _ => {}
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Deterministic synthetic dataset on disk, shaped like a real release's tree
// ---------------------------------------------------------------------------

struct ExpectedObject {
    key: String,
    source_path: PathBuf,
    range: Option<LocalRange>,
    total_len: u64,
    /// Expected `(len, blake3)` per uploaded part (or single PUT)
    part_hashes: Vec<(u64, Blake3Hex)>,
}

struct SplitFileSpec {
    objects: Vec<usize>, // indices into Dataset::objects
}

struct Dataset {
    objects: Vec<ExpectedObject>,
    /// Files represented as groups of object indices: split files have >1 object, normal files
    /// have 1 object
    files: Vec<SplitFileSpec>,
    total_bytes: u64,
}

fn write_deterministic_file(
    path: &Path,
    len: u64,
    seed: u64,
    ranges: &[(u64, u64)],
    part_size: u64,
    single_put_max: u64,
) -> Vec<Vec<(u64, Blake3Hex)>> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)
        .unwrap();

    // fast deterministic PRNG per 1 MiB block so every block has unique bytes
    let mut block = vec![0u8; MIB as usize];
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA076_1D64_78BD_642F;
    let mut written = 0u64;

    // track part hashes incrementally as we write so verification costs zero re-reads
    struct RangeTracker {
        offset: u64,
        len: u64,
        is_single: bool,
        part_size: u64,
        current_part_len: u64,
        hasher: blake3::Hasher,
        parts: Vec<(u64, Blake3Hex)>,
    }
    let mut trackers: Vec<RangeTracker> = ranges
        .iter()
        .map(|&(offset, rlen)| RangeTracker {
            offset,
            len: rlen,
            is_single: rlen <= single_put_max,
            part_size,
            current_part_len: 0,
            hasher: blake3::Hasher::new(),
            parts: Vec::new(),
        })
        .collect();

    while written < len {
        let take = ((len - written) as usize).min(block.len());
        for word in block[..take].as_chunks_mut::<8>().0 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *word = state.to_le_bytes();
        }
        let rem = take % 8;
        if rem > 0 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            block[take - rem..take].copy_from_slice(&state.to_le_bytes()[..rem]);
        }
        file.write_all(&block[..take]).unwrap();

        let blk_start = written;
        let blk_end = written + take as u64;
        for tr in &mut trackers {
            let r_start = tr.offset;
            let r_end = tr.offset + tr.len;
            let ov_start = blk_start.max(r_start);
            let ov_end = blk_end.min(r_end);
            if ov_start >= ov_end {
                continue;
            }
            let mut slice = &block[(ov_start - blk_start) as usize..(ov_end - blk_start) as usize];
            if tr.is_single {
                tr.hasher.update(slice);
                tr.current_part_len += slice.len() as u64;
            } else {
                while !slice.is_empty() {
                    let room = (tr.part_size - tr.current_part_len) as usize;
                    let chunk = slice.len().min(room);
                    tr.hasher.update(&slice[..chunk]);
                    tr.current_part_len += chunk as u64;
                    slice = &slice[chunk..];
                    if tr.current_part_len == tr.part_size {
                        let hash = Blake3Hex::from_bytes(*tr.hasher.finalize().as_bytes());
                        tr.parts.push((tr.current_part_len, hash));
                        tr.hasher = blake3::Hasher::new();
                        tr.current_part_len = 0;
                    }
                }
            }
        }
        written = blk_end;
    }
    file.flush().unwrap();

    trackers
        .into_iter()
        .map(|mut tr| {
            if tr.current_part_len > 0 || (tr.len == 0 && tr.parts.is_empty()) {
                let hash = Blake3Hex::from_bytes(*tr.hasher.finalize().as_bytes());
                tr.parts.push((tr.current_part_len, hash));
            }
            tr.parts
        })
        .collect()
}

fn generate_dataset(root: &Path) -> Dataset {
    let mut objects = Vec::new();
    let mut files = Vec::new();
    let mut total_bytes = 0u64;
    let mut seed = 1u64;

    // 1. 3 split files (~80% of total bytes, scaled from the release's 55.8 + 36.8 + 31.1 GiB)
    let split_specs: &[(&str, &[u64])] = &[
        ("records/blocks.zst", &[384 * MIB, 384 * MIB, 136 * MIB]),
        ("pos.bin", &[384 * MIB, 256 * MIB]),
        ("idx.bin", &[384 * MIB, 184 * MIB]),
    ];
    for (name, lens) in split_specs {
        let path = root.join(name);
        let mut ranges = Vec::new();
        let mut offset = 0u64;
        for &len in *lens {
            ranges.push((offset, len));
            offset += len;
        }
        let hashes = write_deterministic_file(&path, offset, seed, &ranges, PART_SIZE, PART_SIZE);
        seed += 1;
        let mut indices = Vec::new();
        for (i, (&(off, len), part_hashes)) in ranges.iter().zip(hashes).enumerate() {
            let idx = objects.len();
            indices.push(idx);
            total_bytes += len;
            objects.push(ExpectedObject {
                key: format!("{name}.part-{i:04}"),
                source_path: path.clone(),
                range: Some(LocalRange { offset: off, len }),
                total_len: len,
                part_hashes,
            });
        }
        files.push(SplitFileSpec { objects: indices });
    }

    // 2. 6 large single-object files (scaled from the release's 1.9–16.8 GiB)
    let large_sizes = [200 * MIB, 104 * MIB, 64 * MIB, 48 * MIB, 32 * MIB, 32 * MIB];
    for (i, &len) in large_sizes.iter().enumerate() {
        let name = format!("large/large-{i}.bin");
        let path = root.join(&name);
        let hashes = write_deterministic_file(&path, len, seed, &[(0, len)], PART_SIZE, PART_SIZE);
        seed += 1;
        let idx = objects.len();
        total_bytes += len;
        objects.push(ExpectedObject {
            key: name,
            source_path: path,
            range: None,
            total_len: len,
            part_hashes: hashes.into_iter().next().unwrap(),
        });
        files.push(SplitFileSpec { objects: vec![idx] });
    }

    // 3. 8 medium files (scaled from the release's 79–490 MiB -> 9–16 MiB, 2 parts each)
    let med_sizes = [
        16 * MIB,
        15 * MIB,
        14 * MIB,
        13 * MIB,
        12 * MIB,
        11 * MIB,
        10 * MIB,
        9 * MIB,
    ];
    for (i, &len) in med_sizes.iter().enumerate() {
        let name = format!("medium/med-{i}.bin");
        let path = root.join(&name);
        let hashes = write_deterministic_file(&path, len, seed, &[(0, len)], PART_SIZE, PART_SIZE);
        seed += 1;
        let idx = objects.len();
        total_bytes += len;
        objects.push(ExpectedObject {
            key: name,
            source_path: path,
            range: None,
            total_len: len,
            part_hashes: hashes.into_iter().next().unwrap(),
        });
        files.push(SplitFileSpec { objects: vec![idx] });
    }

    // 4. 2,000 small files (4 KiB..60 KiB)
    let small_dir = root.join("small");
    std::fs::create_dir_all(&small_dir).unwrap();
    for i in 0..2000u64 {
        let len = 4 * KIB + ((i * 7919) % (56 * KIB));
        let name = format!("small/s-{i:04}.parquet");
        let path = root.join(&name);
        let mut buf = vec![0u8; len as usize];
        let mut st = seed.wrapping_mul(0x517C_C1B7_2722_0A95) ^ i;
        for chunk in buf.as_chunks_mut::<8>().0 {
            st ^= st << 13;
            st ^= st >> 7;
            st ^= st << 17;
            *chunk = st.to_le_bytes();
        }
        std::fs::write(&path, &buf).unwrap();
        let hash = Blake3Hex::digest(&buf);
        seed += 1;
        let idx = objects.len();
        total_bytes += len;
        objects.push(ExpectedObject {
            key: name,
            source_path: path,
            range: None,
            total_len: len,
            part_hashes: vec![(len, hash)],
        });
        files.push(SplitFileSpec { objects: vec![idx] });
    }

    Dataset {
        objects,
        files,
        total_bytes,
    }
}

fn target(server: &SinkServer, key: &str) -> S3ObjectTarget {
    S3ObjectTarget {
        endpoint: S3Endpoint::new(Some(&server.base()), "us-east-1", Addressing::PathStyle)
            .unwrap(),
        bucket: "bench".parse().unwrap(),
        key: key.parse().unwrap(),
        auth: S3Auth::Unsigned,
        provider: S3Provider::Aws,
    }
}

fn make_job(obj: &ExpectedObject, server: &SinkServer) -> UploadJob {
    let source = match obj.range {
        Some(range) => UploadSource::deferred_range(&obj.source_path, range).unwrap(),
        None => UploadSource::deferred(&obj.source_path).unwrap(),
    };
    UploadJob {
        source,
        target: blob_beam::upload::UploadTarget::s3(target(server, &obj.key), Overwrite::Always),
        metadata: ObjectMetadata::new(),
        digest: ContentDigest::None,
    }
}

#[derive(Clone, Debug, Serialize)]
struct StreamStats {
    samples: usize,
    min: usize,
    p10: usize,
    median: usize,
    p90: usize,
    max: usize,
    mean: f64,
    /// Mean active streams in each decile (0–10%, 10–20%, …, 90–100%) of the run
    deciles: Vec<f64>,
}

#[derive(Clone, Debug, Serialize)]
struct RunMetrics {
    name: String,
    objects: usize,
    total_bytes: u64,
    elapsed_secs: f64,
    gb_per_sec: f64,
    files_per_sec: f64,
    active_streams: StreamStats,
    peak_active_parts: usize,
    peak_active_puts: usize,
}

#[derive(Clone, Debug, Serialize)]
struct BenchReport {
    per_connection_mb_per_sec: f64,
    request_latency_ms: u64,
    connections: usize,
    memory_mib: u64,
    part_size_mib: u64,
    total_bytes: u64,
    total_objects: usize,
    reference: RunMetrics,
    global: RunMetrics,
    global_digests: DigestSettings,
    speedup: f64,
}

fn summarize_samples(samples: &[usize]) -> StreamStats {
    if samples.is_empty() {
        return StreamStats {
            samples: 0,
            min: 0,
            p10: 0,
            median: 0,
            p90: 0,
            max: 0,
            mean: 0.0,
            deciles: Vec::new(),
        };
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let pct = |p: usize| sorted[(sorted.len() - 1) * p / 100];
    let mean = samples.iter().sum::<usize>() as f64 / samples.len() as f64;
    let mut deciles = Vec::with_capacity(10);
    for d in 0..10 {
        let lo = d * samples.len() / 10;
        let hi = ((d + 1) * samples.len() / 10)
            .max(lo + 1)
            .min(samples.len());
        let avg = samples[lo..hi].iter().sum::<usize>() as f64 / (hi - lo) as f64;
        deciles.push((avg * 10.0).round() / 10.0);
    }
    StreamStats {
        samples: samples.len(),
        min: *sorted.first().unwrap(),
        p10: pct(10),
        median: pct(50),
        p90: pct(90),
        max: *sorted.last().unwrap(),
        mean: (mean * 10.0).round() / 10.0,
        deciles,
    }
}

fn verify_all_objects(dataset: &Dataset, server: &SinkServer, label: &str) {
    assert_eq!(
        server.open_uploads(),
        0,
        "{label}: open uploads left behind"
    );
    let stored = server.objects();
    assert_eq!(
        stored.len(),
        dataset.objects.len(),
        "{label}: object count mismatch"
    );
    for expected in &dataset.objects {
        let path = format!("/bench/{}", expected.key);
        let actual = stored
            .get(&path)
            .unwrap_or_else(|| panic!("{label}: missing object {path}"));
        assert_eq!(
            actual.total_len, expected.total_len,
            "{label}: length mismatch on {path}"
        );
        assert!(
            actual.crc64nvme.is_some(),
            "{label}: missing CRC64NVME on {path}"
        );
        assert_eq!(
            actual.parts, expected.part_hashes,
            "{label}: byte digest mismatch on {path}"
        );
    }
}

/// Drops every unique dataset file from the OS page cache so both schedules start from the
/// same cold-cache state
fn drop_dataset_page_cache(dataset: &Dataset) {
    let mut seen = BTreeSet::new();
    for obj in &dataset.objects {
        if seen.insert(&obj.source_path)
            && let Ok(file) = File::open(&obj.source_path)
        {
            let _ = file.sync_data();
            drop_page_cache(&file, 0, 0);
        }
    }
}

struct ServerSampler {
    stop: Arc<AtomicBool>,
    samples: Arc<Mutex<Vec<usize>>>,
    peak_parts: Arc<AtomicUsize>,
    peak_puts: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl ServerSampler {
    /// Samples server-side active data streams (`UploadPart` + `PutObject`, excluding control
    /// requests) at `SAMPLE_INTERVAL` so both schedules are measured on the exact same counter
    fn start(server: &SinkServer) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let samples = Arc::new(Mutex::new(Vec::<usize>::new()));
        let peak_parts = Arc::new(AtomicUsize::new(0));
        let peak_puts = Arc::new(AtomicUsize::new(0));
        let stop_bg = stop.clone();
        let samples_bg = samples.clone();
        let ap = server.active_parts.clone();
        let aput = server.active_puts.clone();
        let pp = peak_parts.clone();
        let pput = peak_puts.clone();
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
            while !stop_bg.load(Ordering::Relaxed) {
                ticker.tick().await;
                let p = ap.load(Ordering::Relaxed);
                let put = aput.load(Ordering::Relaxed);
                pp.fetch_max(p, Ordering::Relaxed);
                pput.fetch_max(put, Ordering::Relaxed);
                samples_bg.lock().unwrap().push(p + put);
            }
        });
        Self {
            stop,
            samples,
            peak_parts,
            peak_puts,
            task,
        }
    }

    async fn finish(self) -> (StreamStats, usize, usize) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.task.await;
        let stats = summarize_samples(&self.samples.lock().unwrap());
        (
            stats,
            self.peak_parts.load(Ordering::Relaxed),
            self.peak_puts.load(Ordering::Relaxed),
        )
    }
}

async fn run_reference(dataset: &Dataset, state_dir: &Path) -> RunMetrics {
    let server = SinkServer::start(SinkOptions {
        per_conn_bps: PER_CONN_BYTES_PER_SEC,
        latency: REQUEST_LATENCY,
        blake3: true,
    })
    .await;
    let transport = Transport::new(TransportConfig {
        connections: NonZeroUsize::new(CONNECTIONS).unwrap(),
        stall_timeout: Duration::from_secs(60),
        http2: false,
        ..TransportConfig::default()
    })
    .unwrap();
    // Same 48-connection transport, 8 MiB parts, and 512 MiB total buffer cap as the global
    // scheduler: each multipart object is capped at 8 parts (64 MiB) and at most 7 multipart
    // objects run concurrently (448 MiB + <= 2 MiB for small PUTs stays strictly under 512 MiB
    // while still allowing 7 × 8 = 56 > 48 concurrent streams). Split objects of one file run
    // serially one after another, and up to 32 files run concurrently in directory order.
    let per_obj_mem = (REF_PARTS_PER_OBJECT as u64) * PART_SIZE;
    let multipart_slots = Arc::new(Semaphore::new(
        usize::try_from(TOTAL_MEMORY / per_obj_mem)
            .unwrap()
            .saturating_sub(1)
            .max(1),
    ));
    let state = StateDir::new(state_dir).unwrap();
    let sampler = ServerSampler::start(&server);

    let started = Instant::now();
    // small files and large/split files share the 32-file concurrency pool (unsorted, in
    // directory order as a per-file uploader walks it)
    let file_jobs: Vec<Vec<UploadJob>> = dataset
        .files
        .iter()
        .map(|f| {
            f.objects
                .iter()
                .map(|&idx| make_job(&dataset.objects[idx], &server))
                .collect()
        })
        .collect();

    futures::stream::iter(file_jobs)
        .map(|ranges| {
            let transport = transport.clone();
            let state = state.clone();
            let multipart_slots = multipart_slots.clone();
            async move {
                // split objects of one file run serially one after another
                for job in ranges {
                    let is_multipart = job.source.len() > PART_SIZE;
                    let _slot = if is_multipart {
                        Some(multipart_slots.acquire().await.unwrap())
                    } else {
                        None
                    };
                    let mem = if is_multipart { per_obj_mem } else { PART_SIZE };
                    let cfg = UploadConfig {
                        budget: UploadBudget::new(mem, PartSize::new(PART_SIZE).unwrap()).unwrap(),
                        single_put_max: SinglePutMax::new(PART_SIZE).unwrap(),
                        ..UploadConfig::new(state.clone())
                    };
                    let uploader = Uploader::with_transport(
                        transport.clone(),
                        cfg,
                        blob_beam::upload::silent(),
                    );
                    let prepared = uploader.prepare(job).unwrap();
                    let report = uploader.upload(&prepared).await.unwrap();
                    assert!(matches!(report.outcome, UploadOutcome::Uploaded { .. }));
                }
            }
        })
        .buffer_unordered(REF_FILE_CONCURRENCY)
        .collect::<Vec<()>>()
        .await;

    let elapsed = started.elapsed().as_secs_f64();
    let (stream_stats, peak_parts, peak_puts) = sampler.finish().await;

    verify_all_objects(dataset, &server, "reference");
    RunMetrics {
        name: "reference (8 parts/obj, serial splits, 32 files, 512 MiB cap)".into(),
        objects: dataset.objects.len(),
        total_bytes: dataset.total_bytes,
        elapsed_secs: elapsed,
        gb_per_sec: dataset.total_bytes as f64 / 1e9 / elapsed,
        files_per_sec: dataset.objects.len() as f64 / elapsed,
        active_streams: stream_stats,
        peak_active_parts: peak_parts,
        peak_active_puts: peak_puts,
    }
}

/// The global scheduler run's digest settings, from `BLOB_BEAM_BENCH_DIGEST` and
/// `BLOB_BEAM_BENCH_HASH_AHEAD`
#[derive(Clone, Copy, Debug, Serialize)]
struct DigestSettings {
    metadata: bool,
    hash_ahead_bytes: u64,
}

impl DigestSettings {
    fn from_env() -> Self {
        let metadata = match std::env::var("BLOB_BEAM_BENCH_DIGEST").as_deref() {
            Err(_) | Ok("none") => false,
            Ok("metadata") => true,
            Ok(other) => panic!("BLOB_BEAM_BENCH_DIGEST is `none` or `metadata`, not `{other}`"),
        };
        let hash_ahead_bytes = std::env::var("BLOB_BEAM_BENCH_HASH_AHEAD").map_or(
            BulkUploadOptions::default().hash_ahead_bytes,
            |bytes| {
                bytes
                    .parse()
                    .expect("BLOB_BEAM_BENCH_HASH_AHEAD is a byte count")
            },
        );
        Self {
            metadata,
            hash_ahead_bytes,
        }
    }
}

async fn run_global(dataset: &Dataset, state_dir: &Path, digests: DigestSettings) -> RunMetrics {
    let server = SinkServer::start(SinkOptions {
        per_conn_bps: PER_CONN_BYTES_PER_SEC,
        latency: REQUEST_LATENCY,
        blake3: true,
    })
    .await;
    let transport = Transport::new(TransportConfig {
        connections: NonZeroUsize::new(CONNECTIONS).unwrap(),
        stall_timeout: Duration::from_secs(60),
        http2: false,
        ..TransportConfig::default()
    })
    .unwrap();
    let cfg = UploadConfig {
        budget: UploadBudget::new(TOTAL_MEMORY, PartSize::new(PART_SIZE).unwrap()).unwrap(),
        single_put_max: SinglePutMax::new(PART_SIZE).unwrap(),
        ..UploadConfig::new(StateDir::new(state_dir).unwrap())
    };

    let progress_ticks = Arc::new(AtomicUsize::new(0));
    let sink_ticks = progress_ticks.clone();
    let uploader = Uploader::with_transport(
        transport,
        cfg,
        Arc::new(move |event| {
            if matches!(event, UploadEvent::Progress { .. }) {
                sink_ticks.fetch_add(1, Ordering::Relaxed);
            }
        }),
    );

    let mut plan = UploadPlan {
        jobs: dataset
            .objects
            .iter()
            .map(|obj| make_job(obj, &server))
            .collect(),
        whole_files: Vec::new(),
        growing: Vec::new(),
    };
    if digests.metadata {
        for job in &mut plan.jobs {
            job.digest = ContentDigest::metadata("blake3").unwrap();
        }
        plan.whole_files = dataset
            .files
            .iter()
            .filter(|file| file.objects.len() > 1)
            .map(|file| WholeFileDigest {
                jobs: file.objects.clone(),
                mode: WholeFileDigestMode::metadata("whole-blake3").unwrap(),
            })
            .collect();
    }
    let options = BulkUploadOptions {
        max_open_uploads: NonZeroUsize::new(16).unwrap(),
        small_streams: NonZeroUsize::new(64).unwrap(),
        hash_ahead_bytes: digests.hash_ahead_bytes,
        progress_interval: Some(SAMPLE_INTERVAL),
    };

    let sampler = ServerSampler::start(&server);
    let started = Instant::now();
    let report = uploader.upload_plan(&plan, options).await.unwrap();
    let elapsed = started.elapsed().as_secs_f64();
    let (stream_stats, peak_parts, peak_puts) = sampler.finish().await;
    assert!(!report.has_unsettled());
    assert!(
        progress_ticks.load(Ordering::Relaxed) > 0,
        "expected UploadEvent::Progress to fire during benchmark"
    );

    verify_all_objects(dataset, &server, "global");
    if digests.metadata {
        assert!(report.objects.iter().all(|object| object.blake3.is_some()));
        assert!(report.whole_files.iter().all(|file| file.blake3.is_some()));
    }
    RunMetrics {
        name: if digests.metadata {
            "global with BLAKE3 metadata (per object and whole file)".into()
        } else {
            "global (LPT queue, concurrent splits, 2 lanes, 512 MiB cap)".into()
        },
        objects: dataset.objects.len(),
        total_bytes: dataset.total_bytes,
        elapsed_secs: elapsed,
        gb_per_sec: dataset.total_bytes as f64 / 1e9 / elapsed,
        files_per_sec: dataset.objects.len() as f64 / elapsed,
        active_streams: stream_stats,
        peak_active_parts: peak_parts,
        peak_active_puts: peak_puts,
    }
}

fn format_markdown(report: &BenchReport) -> String {
    let deciles = |d: &[f64]| {
        d.iter()
            .map(|v| format!("{v:.1}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    format!(
        "# blob-beam local upload throughput harness\n\n\
         - **Server**: per-connection cap `{:.0} MB/s`, fixed request latency `{} ms`\n\
         - **Budget**: `{}` connections, `{} MiB` buffer pool, `{} MiB` parts\n\
         - **Dataset**: `{} objects`, `{:.2} GiB` (`{:.2} GB`) — release shape (3 split files, 6 large, 8 medium, 2,000 small)\n\
         - **Global digests**: BLAKE3 metadata `{}`, hash-ahead budget `{} MiB`\n\n\
         | Metric | Reference | Global | Ratio |\n\
         |---|---:|---:|---:|\n\
         | Elapsed (s) | {:.2} | {:.2} | {:.2}× faster |\n\
         | End-to-end GB/s | {:.2} | {:.2} | {:.2}× |\n\
         | Objects/s | {:.1} | {:.1} | {:.2}× |\n\
         | Active streams (min / p10 / median / p90 / max) | {} / {} / {} / {} / {} | {} / {} / {} / {} / {} | — |\n\
         | Active streams mean | {:.1} | {:.1} | {:.2}× |\n\
         | Peak parts / PUTs | {} / {} | {} / {} | — |\n\n\
         **Active-stream decile timeline (0% → 100% of elapsed time):**\n\
         - Reference: `[{}]`\n\
         - Global: `[{}]`\n",
        report.per_connection_mb_per_sec,
        report.request_latency_ms,
        report.connections,
        report.memory_mib,
        report.part_size_mib,
        report.total_objects,
        report.total_bytes as f64 / (1u64 << 30) as f64,
        report.total_bytes as f64 / 1e9,
        report.global_digests.metadata,
        report.global_digests.hash_ahead_bytes / MIB,
        report.reference.elapsed_secs,
        report.global.elapsed_secs,
        report.speedup,
        report.reference.gb_per_sec,
        report.global.gb_per_sec,
        report.speedup,
        report.reference.files_per_sec,
        report.global.files_per_sec,
        report.global.files_per_sec / report.reference.files_per_sec.max(1e-9),
        report.reference.active_streams.min,
        report.reference.active_streams.p10,
        report.reference.active_streams.median,
        report.reference.active_streams.p90,
        report.reference.active_streams.max,
        report.global.active_streams.min,
        report.global.active_streams.p10,
        report.global.active_streams.median,
        report.global.active_streams.p90,
        report.global.active_streams.max,
        report.reference.active_streams.mean,
        report.global.active_streams.mean,
        report.global.active_streams.mean / report.reference.active_streams.mean.max(1e-9),
        report.reference.peak_active_parts,
        report.reference.peak_active_puts,
        report.global.peak_active_parts,
        report.global.peak_active_puts,
        deciles(&report.reference.active_streams.deciles),
        deciles(&report.global.active_streams.deciles),
    )
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "local throughput benchmark; run with `just bench-upload`"]
async fn bench_upload_scheduler_vs_reference() {
    let scratch = ScratchDir::create();
    let data_dir = scratch.path().join("data");
    let gen_start = Instant::now();
    let dataset = generate_dataset(&data_dir);
    eprintln!(
        "generated {} objects ({:.2} GiB) in {:.2}s under {}",
        dataset.objects.len(),
        dataset.total_bytes as f64 / (1u64 << 30) as f64,
        gen_start.elapsed().as_secs_f64(),
        data_dir.display()
    );

    drop_dataset_page_cache(&dataset);
    let reference = run_reference(&dataset, &scratch.path().join("state-ref")).await;
    drop_dataset_page_cache(&dataset);
    let digests = DigestSettings::from_env();
    eprintln!("global digests: {digests:?}");
    let global = run_global(&dataset, &scratch.path().join("state-global"), digests).await;
    let speedup = reference.elapsed_secs / global.elapsed_secs.max(1e-9);

    let report = BenchReport {
        per_connection_mb_per_sec: PER_CONN_BYTES_PER_SEC as f64 / 1e6,
        request_latency_ms: REQUEST_LATENCY.as_millis() as u64,
        connections: CONNECTIONS,
        memory_mib: TOTAL_MEMORY / MIB,
        part_size_mib: PART_SIZE / MIB,
        total_bytes: dataset.total_bytes,
        total_objects: dataset.objects.len(),
        reference,
        global,
        global_digests: digests,
        speedup,
    };

    let md = format_markdown(&report);
    println!("\n{md}");

    let out_dir = std::env::var_os("BLOB_BEAM_BENCH_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("_scratch/bench-upload"));
    std::fs::create_dir_all(&out_dir).unwrap();
    let md_path = out_dir.join("report.md");
    let json_path = out_dir.join("report.json");
    let mut f_md = File::create(&md_path).unwrap();
    f_md.write_all(md.as_bytes()).unwrap();
    let mut f_json = File::create(&json_path).unwrap();
    f_json
        .write_all(serde_json::to_string_pretty(&report).unwrap().as_bytes())
        .unwrap();
    eprintln!(
        "wrote benchmark reports to {} and {}",
        md_path.display(),
        json_path.display()
    );

    // the global scheduler must beat the reference schedule clearly and hold higher median
    // active streams; with metadata digests only the global run hashes, so the two runs are
    // not comparable
    if report.global_digests.metadata {
        return;
    }
    assert!(
        report.global.gb_per_sec > report.reference.gb_per_sec,
        "expected global ({:.2} GB/s) to beat reference ({:.2} GB/s)",
        report.global.gb_per_sec,
        report.reference.gb_per_sec
    );
    assert!(
        report.global.active_streams.median >= report.reference.active_streams.median,
        "expected global median streams ({}) >= reference ({})",
        report.global.active_streams.median,
        report.reference.active_streams.median
    );
}

// ---------------------------------------------------------------------------
// Read-path harness: a few split files, six large files and 9,000 small files against a sink
// with a high per-connection cap, so the client's reads rather than the sink bound the run
// ---------------------------------------------------------------------------

/// The read-path tree's layout version; a tree on disk with another version is rebuilt
const READ_TREE_VERSION: u32 = 2;

/// One object of the read-path tree and the CRC-64/NVME its bytes must have
#[derive(Clone, Debug, Serialize, serde::Deserialize)]
struct ReadObject {
    key: String,
    path: PathBuf,
    range: Option<(u64, u64)>,
    len: u64,
    crc64nvme: String,
}

#[derive(Debug, Serialize, serde::Deserialize)]
struct ReadTree {
    version: u32,
    objects: Vec<ReadObject>,
    /// Object indices of each file split into several ranges
    split_files: Vec<Vec<usize>>,
    total_bytes: u64,
}

/// Writes `len` deterministic bytes to `path` and returns the CRC-64/NVME of each of `ranges`
fn write_read_file(path: &Path, len: u64, seed: u64, ranges: &[(u64, u64)]) -> Vec<Crc64Nvme> {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut file = File::create(path).unwrap();
    let mut block = vec![0u8; MIB as usize];
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut crcs = vec![Crc64Nvme::from_u64(0); ranges.len()];
    let mut written = 0u64;
    while written < len {
        let take = ((len - written) as usize).min(block.len());
        for word in block.as_chunks_mut::<8>().0 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *word = state.to_le_bytes();
        }
        file.write_all(&block[..take]).unwrap();
        let end = written + take as u64;
        for (crc, &(offset, range_len)) in crcs.iter_mut().zip(ranges) {
            let from = written.max(offset);
            let to = end.min(offset + range_len);
            if from < to {
                let slice = &block[(from - written) as usize..(to - written) as usize];
                *crc = crc.combine(Crc64Nvme::of(slice), slice.len() as u64);
            }
        }
        written = end;
    }
    file.sync_all().unwrap();
    crcs
}

/// The read-path tree under `root`, built once and reused while its manifest matches
///
/// Shaped like the real-S3 benchmark's tree at an eighth of its size: three files split into
/// 2 GiB ranges, the last range taking whatever is under 4 GiB (so the 3 GiB file is one
/// range), which hold most of the bytes, six large files and 9,000 small files (median about
/// 75 KiB). Sizes are not multiples of 4 KiB, so direct reads meet unaligned tails. A directory
/// that holds anything but an earlier tree (one with a manifest) is never replaced
fn read_tree(root: &Path) -> ReadTree {
    let manifest = root.join("manifest.json");
    if let Ok(text) = std::fs::read_to_string(&manifest)
        && let Ok(tree) = serde_json::from_str::<ReadTree>(&text)
        && tree.version == READ_TREE_VERSION
    {
        return tree;
    }
    if root.exists() {
        let empty = std::fs::read_dir(root).unwrap().next().is_none();
        assert!(
            empty || manifest.exists(),
            "{} is not a read-path tree (no manifest.json); refusing to replace it",
            root.display()
        );
        std::fs::remove_dir_all(root).unwrap();
    }
    std::fs::create_dir_all(root).unwrap();
    const GIB: u64 = 1 << 30;
    let split = 2 * GIB;
    let big: Vec<(String, u64, bool)> = [
        ("split/a.zst", 6 * GIB + 12_345, true),
        ("split/b.bin", 4 * GIB + 777, true),
        ("split/c.bin", 3 * GIB + 4_097, true),
        ("large/l0.bin", 2 * GIB + 1, false),
        ("large/l1.bin", 1536 * MIB + 513, false),
        ("large/l2.bin", GIB, false),
        ("large/l3.bin", 512 * MIB + 100, false),
        ("large/l4.bin", 300 * MIB + 4_095, false),
        ("large/l5.bin", 100 * MIB + 7, false),
    ]
    .into_iter()
    .map(|(name, len, split)| (name.to_string(), len, split))
    .collect();
    let handles: Vec<_> = big
        .into_iter()
        .enumerate()
        .map(|(seed, (name, len, is_split))| {
            let root = root.to_path_buf();
            std::thread::spawn(move || {
                let path = root.join(&name);
                let mut ranges = Vec::new();
                if is_split {
                    let mut offset = 0;
                    while offset < len {
                        let range_len = if len - offset < 2 * split {
                            len - offset
                        } else {
                            split
                        };
                        ranges.push((offset, range_len));
                        offset += range_len;
                    }
                } else {
                    ranges.push((0, len));
                }
                let crcs = write_read_file(&path, len, seed as u64 + 1, &ranges);
                (name, path, is_split, len, ranges, crcs)
            })
        })
        .collect();
    let mut objects = Vec::new();
    let mut split_files = Vec::new();
    let mut total_bytes = 0;
    for handle in handles {
        let (name, path, is_split, len, ranges, crcs) = handle.join().unwrap();
        let mut indices = Vec::new();
        for (i, (&(offset, range_len), crc)) in ranges.iter().zip(crcs).enumerate() {
            indices.push(objects.len());
            objects.push(ReadObject {
                key: if is_split {
                    format!("{name}.part-{i:04}")
                } else {
                    name.clone()
                },
                path: path.clone(),
                range: is_split.then_some((offset, range_len)),
                len: range_len,
                crc64nvme: crc.to_base64(),
            });
        }
        total_bytes += len;
        if is_split {
            split_files.push(indices);
        }
    }
    for i in 0..9000u64 {
        let len = ((i * 7919) % 150) * KIB + (i * 131) % 1000 + 1;
        let name = format!("small/s-{i:04}.parquet");
        let path = root.join(&name);
        let crc = write_read_file(&path, len, 1000 + i, &[(0, len)])[0];
        total_bytes += len;
        objects.push(ReadObject {
            key: name,
            path,
            range: None,
            len,
            crc64nvme: crc.to_base64(),
        });
    }
    let tree = ReadTree {
        version: READ_TREE_VERSION,
        objects,
        split_files,
        total_bytes,
    };
    std::fs::write(&manifest, serde_json::to_string(&tree).unwrap()).unwrap();
    tree
}

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not valid: {value}")),
        Err(_) => default,
    }
}

/// Process CPU seconds (user, system) and page faults (minor, major) so far
fn rusage() -> (f64, f64, i64, i64) {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: getrusage fills the struct it is handed
    let usage = unsafe {
        libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr());
        usage.assume_init()
    };
    let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    (
        secs(usage.ru_utime),
        secs(usage.ru_stime),
        usage.ru_minflt,
        usage.ru_majflt,
    )
}

/// TLB shootdown interrupts so far, summed over CPUs (host-wide)
fn tlb_shootdowns() -> u64 {
    std::fs::read_to_string("/proc/interrupts")
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|line| line.trim_start().starts_with("TLB:"))
                .map(|line| {
                    line.split_whitespace()
                        .skip(1)
                        .map_while(|field| field.parse::<u64>().ok())
                        .sum()
                })
        })
        .unwrap_or(0)
}

#[derive(Debug, Serialize)]
struct ReadPathRun {
    label: String,
    connections: usize,
    part_mib: u64,
    conn_mb_per_sec: u64,
    latency_ms: u64,
    small_streams: usize,
    blake3_metadata: bool,
    read_mode: ReadMode,
    /// Objects the uploader read directly
    direct_objects: usize,
    objects: usize,
    total_bytes: u64,
    elapsed_secs: f64,
    gib_per_sec: f64,
    /// Process CPU over the run as a share of every core (the in-process sink included)
    user_cpu_pct: f64,
    sys_cpu_pct: f64,
    minor_faults: i64,
    major_faults: i64,
    /// Host-wide, so other load on the machine counts too
    tlb_shootdowns: u64,
    peak_buffered_mib: u64,
    /// `None` when the lane sent nothing
    large_parts_end_secs: Option<f64>,
    small_puts_end_secs: Option<f64>,
    /// How long the last single PUT finished after the last part, when both lanes ran
    small_tail_secs: Option<f64>,
    /// Single PUTs on the wire while parts were (median, p10)
    small_while_large_median: usize,
    small_while_large_p10: usize,
    streams_median: usize,
}

/// The read path against a sink that is not the bottleneck; one run per invocation, appended
/// as a JSON line to `BLOB_BEAM_READ_BENCH_OUT` (default `_scratch/read-path/runs.jsonl`)
///
/// Knobs (defaults): `BLOB_BEAM_READ_BENCH_TREE` (`~/.cache/blob-beam-read-bench`, reused
/// across runs), `_LABEL`, `_CONNECTIONS` (96), `_PART_MIB` (64), `_CONN_MBPS` (400),
/// `_LATENCY_MS` (10), `_SMALL_STREAMS` (64), `_DIGEST` (`none` or `metadata`), `_READ`
/// (`direct` or `buffered`)
#[tokio::test(flavor = "multi_thread")]
#[ignore = "local read-path benchmark; run with `just bench-read-path`"]
async fn bench_read_path() {
    let tree_dir = std::env::var_os("BLOB_BEAM_READ_BENCH_TREE")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").expect("HOME set"))
                .join(".cache/blob-beam-read-bench")
        });
    let gen_start = Instant::now();
    let tree = read_tree(&tree_dir);
    eprintln!(
        "tree of {} objects ({:.2} GiB) ready in {:.1}s under {}",
        tree.objects.len(),
        tree.total_bytes as f64 / (1u64 << 30) as f64,
        gen_start.elapsed().as_secs_f64(),
        tree_dir.display()
    );
    let label: String = env_or("BLOB_BEAM_READ_BENCH_LABEL", "run".to_string());
    let connections: usize = env_or("BLOB_BEAM_READ_BENCH_CONNECTIONS", 96);
    let part_mib: u64 = env_or("BLOB_BEAM_READ_BENCH_PART_MIB", 64);
    let conn_mbps: u64 = env_or("BLOB_BEAM_READ_BENCH_CONN_MBPS", 400);
    let latency_ms: u64 = env_or("BLOB_BEAM_READ_BENCH_LATENCY_MS", 10);
    let small_streams: usize = env_or("BLOB_BEAM_READ_BENCH_SMALL_STREAMS", 64);
    let metadata = match env_or("BLOB_BEAM_READ_BENCH_DIGEST", "none".to_string()).as_str() {
        "none" => false,
        "metadata" => true,
        other => panic!("BLOB_BEAM_READ_BENCH_DIGEST is `none` or `metadata`, not `{other}`"),
    };
    let read_mode = match env_or("BLOB_BEAM_READ_BENCH_READ", "direct".to_string()).as_str() {
        "direct" => ReadMode::Direct,
        "buffered" => ReadMode::Buffered,
        other => panic!("BLOB_BEAM_READ_BENCH_READ is `direct` or `buffered`, not `{other}`"),
    };
    let part_size = part_mib * MIB;

    // every file starts cold
    for object in &tree.objects {
        if let Ok(file) = File::open(&object.path) {
            drop_page_cache(&file, 0, 0);
        }
    }

    let server = SinkServer::start(SinkOptions {
        per_conn_bps: conn_mbps * 1_000_000,
        latency: Duration::from_millis(latency_ms),
        blake3: false,
    })
    .await;
    let transport = Transport::new(TransportConfig {
        connections: NonZeroUsize::new(connections).unwrap(),
        stall_timeout: Duration::from_secs(60),
        http2: false,
        ..TransportConfig::default()
    })
    .unwrap();
    let state = ScratchDir::create();
    let cfg = UploadConfig {
        budget: UploadBudget::new(
            4 * connections as u64 * part_size,
            PartSize::new(part_size).unwrap(),
        )
        .unwrap(),
        single_put_max: SinglePutMax::new(part_size).unwrap(),
        read_mode,
        ..UploadConfig::new(StateDir::new(state.path()).unwrap())
    };
    let uploader = Uploader::with_transport(transport, cfg, blob_beam::upload::silent());
    let mut plan = UploadPlan {
        jobs: tree
            .objects
            .iter()
            .map(|object| {
                let source = match object.range {
                    Some((offset, len)) => {
                        UploadSource::deferred_range(&object.path, LocalRange { offset, len })
                    }
                    None => UploadSource::deferred(&object.path),
                }
                .unwrap();
                UploadJob {
                    source,
                    target: blob_beam::upload::UploadTarget::s3(
                        target(&server, &object.key),
                        Overwrite::Always,
                    ),
                    metadata: ObjectMetadata::new(),
                    digest: ContentDigest::None,
                }
            })
            .collect(),
        whole_files: Vec::new(),
        growing: Vec::new(),
    };
    if metadata {
        for job in &mut plan.jobs {
            job.digest = ContentDigest::metadata("blake3").unwrap();
        }
        plan.whole_files = tree
            .split_files
            .iter()
            .map(|jobs| WholeFileDigest {
                jobs: jobs.clone(),
                mode: WholeFileDigestMode::metadata("whole-blake3").unwrap(),
            })
            .collect();
    }
    let options = BulkUploadOptions {
        max_open_uploads: NonZeroUsize::new(16).unwrap(),
        small_streams: NonZeroUsize::new(small_streams).unwrap(),
        progress_interval: None,
        ..BulkUploadOptions::default()
    };

    // (parts, puts) on the wire at the sink
    let samples = Arc::new(Mutex::new(Vec::<(usize, usize)>::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (samples, stop) = (samples.clone(), stop.clone());
        let (parts, puts) = (server.active_parts.clone(), server.active_puts.clone());
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
            while !stop.load(Ordering::Relaxed) {
                ticker.tick().await;
                samples
                    .lock()
                    .unwrap()
                    .push((parts.load(Ordering::Relaxed), puts.load(Ordering::Relaxed)));
            }
        })
    };

    let (user0, sys0, minflt0, majflt0) = rusage();
    let tlb0 = tlb_shootdowns();
    let started = Instant::now();
    let report = uploader.upload_plan(&plan, options).await.unwrap();
    let elapsed = started.elapsed().as_secs_f64();
    let (user1, sys1, minflt1, majflt1) = rusage();
    let tlb1 = tlb_shootdowns();
    stop.store(true, Ordering::Relaxed);
    let _ = sampler.await;
    assert!(!report.has_unsettled());

    // every object is there with the bytes of its range
    let stored = server.objects();
    assert_eq!(stored.len(), tree.objects.len());
    for object in &tree.objects {
        let path = format!("/bench/{}", object.key);
        let actual = stored
            .get(&path)
            .unwrap_or_else(|| panic!("missing {path}"));
        assert_eq!(actual.total_len, object.len, "length of {path}");
        assert_eq!(
            actual.crc64nvme.map(Crc64Nvme::to_base64).as_deref(),
            Some(object.crc64nvme.as_str()),
            "CRC-64/NVME of {path}"
        );
    }
    if metadata {
        assert!(report.objects.iter().all(|object| object.blake3.is_some()));
    }

    let samples = samples.lock().unwrap().clone();
    let mut while_large: Vec<usize> = samples
        .iter()
        .filter(|(parts, _)| *parts > 0)
        .map(|&(_, puts)| puts)
        .collect();
    while_large.sort_unstable();
    let pct = |v: &[usize], p: usize| v.get(v.len().saturating_sub(1) * p / 100).copied();
    let mut streams: Vec<usize> = samples.iter().map(|(a, b)| a + b).collect();
    streams.sort_unstable();
    let (large_end, small_end) = server.done.last_since(started);
    let cores = std::thread::available_parallelism().unwrap().get() as f64;
    let run = ReadPathRun {
        label,
        connections,
        part_mib,
        conn_mb_per_sec: conn_mbps,
        latency_ms,
        small_streams,
        blake3_metadata: metadata,
        read_mode,
        direct_objects: report
            .objects
            .iter()
            .filter(|object| object.read_mode == Some(ReadMode::Direct))
            .count(),
        objects: tree.objects.len(),
        total_bytes: tree.total_bytes,
        elapsed_secs: elapsed,
        gib_per_sec: tree.total_bytes as f64 / (1u64 << 30) as f64 / elapsed,
        user_cpu_pct: 100.0 * (user1 - user0) / (elapsed * cores),
        sys_cpu_pct: 100.0 * (sys1 - sys0) / (elapsed * cores),
        minor_faults: minflt1 - minflt0,
        major_faults: majflt1 - majflt0,
        tlb_shootdowns: tlb1 - tlb0,
        peak_buffered_mib: uploader.counters().peak_buffered_bytes / MIB,
        large_parts_end_secs: large_end,
        small_puts_end_secs: small_end,
        small_tail_secs: large_end
            .zip(small_end)
            .map(|(large, small)| (small - large).max(0.0)),
        small_while_large_median: pct(&while_large, 50).unwrap_or(0),
        small_while_large_p10: pct(&while_large, 10).unwrap_or(0),
        streams_median: pct(&streams, 50).unwrap_or(0),
    };
    let line = serde_json::to_string(&run).unwrap();
    println!("{line}");
    let out = std::env::var_os("BLOB_BEAM_READ_BENCH_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("_scratch/read-path/runs.jsonl"));
    std::fs::create_dir_all(out.parent().unwrap()).unwrap();
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&out)
        .unwrap();
    writeln!(file, "{line}").unwrap();
}

#[path = "../examples/s3_bench/evidence.rs"]
pub mod evidence;

#[test]
fn gcs_upload_requires_one_complete_authenticated_route() {
    use blob_beam::gcs::{DirectPathPeer, GcsRoute, GcsRouteCounters, GcsRoutes, GcsTransportMode};
    use evidence::{Evidence, Flow, Rate};
    let bytes = 2u64 << 30;
    let routes = GcsRoutes {
        direct_path_alts: GcsRouteCounters {
            write_bytes: bytes + 100,
            write_rpcs: 257,
            ..Default::default()
        },
        last_route: Some(GcsRoute::DirectPathAlts),
        last_direct_peer: Some(DirectPathPeer::Ipv4),
        alts_record: Some("ALTSRP_GCM_AES128_REKEY"),
        ads_streams: 1,
        rls_requests: 1,
        alts_dials: 4,
        bound_calls: 257,
        ..Default::default()
    };
    let capture = |r| {
        Evidence::capture(
            GcsTransportMode::GrpcDirectPath,
            Flow::Upload,
            r,
            "a".repeat(64),
            bytes,
            bytes + 100,
        )
    };
    let proof = capture(routes).unwrap();
    let json = serde_json::to_value(&proof).unwrap();
    assert_eq!(json["route"], "DirectPathAlts");
    assert_eq!(json["retry_bytes"], 100);
    let measured = Rate::measured(bytes, 2.0, 50.0).unwrap();
    assert_eq!(measured.gib_per_sec, 1.0);
    assert_eq!(measured.gbps, 8.589934592);
    assert_eq!(measured.nic_fraction, 8.589934592 / 50.0);
    assert!(Rate::measured(bytes, 0.0, 50.0).is_err());
    assert!(
        capture(GcsRoutes {
            bound_calls: 0,
            ..routes
        })
        .is_err()
    );
    assert!(
        capture(GcsRoutes {
            last_direct_peer: None,
            ..routes
        })
        .is_err()
    );
    assert!(
        capture(GcsRoutes {
            http: GcsRouteCounters {
                write_bytes: 1,
                ..Default::default()
            },
            ..routes
        })
        .is_err()
    );
    assert!(
        capture(GcsRoutes {
            direct_path_alts: GcsRouteCounters {
                write_rpcs: 0,
                ..routes.direct_path_alts
            },
            ..routes
        })
        .is_err()
    );
}

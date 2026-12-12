//! Local download benchmark: a tree of split, large and small files served by an in-process
//! range server with a per-connection rate cap and per-request latency, pulled through
//! `run_bulk` the way `sync`, `manifest` and `pull-stage` pull it
//!
//! Run via `just bench-download` (excluded from default `cargo test` with `#[ignore]`). Object
//! bytes come from one shared random pattern, so the server never reads a disk and the run
//! measures the client's network, write, hash and join path. Results are appended as JSON lines
//! to `BLOB_BEAM_DL_BENCH_OUT` (default `_scratch/download-bench/runs.jsonl`)

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use blob_beam::bulk::{BulkFile, BulkJoin, BulkOptions, BulkPlan, run_bulk};
use blob_beam::cache::drop_page_cache;
use blob_beam::engine::{FetchConfig, Fetcher, Verification};
use blob_beam::source::RemoteObject;
use blob_beam::transport::{Transport, TransportConfig};
use blob_beam::types::{Blake3Hex, ExpectedDigest, RedactedUrl, SafeRelPath};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const KIB: u64 = 1 << 10;
const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// The shared pattern every object's bytes are cut from; an odd length, so no chunk of any
/// object repeats another's bytes at the same offset
const PATTERN_LEN: usize = (64 << 20) + 4093;
/// Objects at or below this many bytes count as small files on the server's clock
const SMALL_MAX: u64 = 4 * MIB;
/// The tree's layout version; cached digests of another version are recomputed
const TREE_VERSION: u32 = 1;
/// The largest single socket write, and the token bucket's burst
const SEND_SLICE: usize = 256 * 1024;
/// Active-stream sampling cadence
const SAMPLE_INTERVAL: Duration = Duration::from_millis(50);

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not valid: {value}")),
        Err(_) => default,
    }
}

/// Deterministic random bytes, the source of every object
fn pattern() -> Bytes {
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut bytes = vec![0u8; PATTERN_LEN.next_multiple_of(8)];
    for word in bytes.as_chunks_mut::<8>().0 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *word = state.to_le_bytes();
    }
    bytes.truncate(PATTERN_LEN);
    Bytes::from(bytes)
}

/// One object of the tree; its byte at `offset` is the pattern's byte at
/// `(base + offset) % PATTERN_LEN`
#[derive(Clone, Debug, Serialize, Deserialize)]
struct TreeObject {
    key: String,
    len: u64,
    base: u64,
    blake3: Blake3Hex,
}

/// A file split into parts, each its own object
#[derive(Clone, Debug, Serialize, Deserialize)]
struct TreeJoin {
    name: String,
    parts: Vec<String>,
    len: u64,
    blake3: Blake3Hex,
}

#[derive(Debug, Serialize, Deserialize)]
struct Tree {
    version: u32,
    scale_div: u64,
    small_files: u64,
    objects: Vec<TreeObject>,
    joins: Vec<TreeJoin>,
}

impl Tree {
    fn total_bytes(&self) -> u64 {
        self.objects.iter().map(|object| object.len).sum()
    }
}

/// Feeds `len` bytes of the pattern from `base` to `sink`, in slices
fn for_each_slice(pattern: &[u8], base: u64, len: u64, mut sink: impl FnMut(&[u8])) {
    let mut at = (base % PATTERN_LEN as u64) as usize;
    let mut left = len;
    while left > 0 {
        let take = ((PATTERN_LEN - at) as u64).min(left) as usize;
        sink(&pattern[at..at + take]);
        left -= take as u64;
        at = (at + take) % PATTERN_LEN;
    }
}

fn blake3_of(pattern: &[u8], base: u64, len: u64) -> Blake3Hex {
    let mut hasher = blake3::Hasher::new();
    for_each_slice(pattern, base, len, |slice| {
        hasher.update_rayon(slice);
    });
    Blake3Hex::from_bytes(*hasher.finalize().as_bytes())
}

/// The tree, shaped like the upload read-path tree: three files split into 2 GiB parts (the
/// last part taking whatever is under 4 GiB), six large files and `small_files` small ones
/// (median about 75 KiB); big sizes are divided by `scale_div` for quick runs. Digests are
/// cached under `cache`, since hashing 19 GiB takes a while
fn tree(pattern: &[u8], cache: &Path, scale_div: u64, small_files: u64) -> Tree {
    if let Ok(text) = std::fs::read_to_string(cache)
        && let Ok(tree) = serde_json::from_str::<Tree>(&text)
        && tree.version == TREE_VERSION
        && tree.scale_div == scale_div
        && tree.small_files == small_files
    {
        return tree;
    }
    let scale = |len: u64| (len / scale_div).max(1);
    let split = scale(2 * GIB);
    let mut objects = Vec::new();
    let mut joins = Vec::new();
    let mut base = 0u64;
    let mut next_base = |len: u64| {
        let at = base;
        // a prime step keeps every object's bytes distinct from its neighbours'
        base = (base + len + 7_654_321) % PATTERN_LEN as u64;
        at
    };
    for (name, len) in [
        ("split/a.zst", scale(6 * GIB) + 12_345),
        ("split/b.bin", scale(4 * GIB) + 777),
        ("split/c.bin", scale(3 * GIB) + 4_097),
    ] {
        // parts are cut from one continuous run of the pattern, so the joined file is too
        let file_base = next_base(len);
        let mut parts = Vec::new();
        let mut offset = 0;
        while offset < len {
            let part_len = if len - offset < 2 * split {
                len - offset
            } else {
                split
            };
            let key = format!("{name}.part-{:04}", parts.len());
            objects.push(TreeObject {
                key: key.clone(),
                len: part_len,
                base: file_base + offset,
                blake3: blake3_of(pattern, file_base + offset, part_len),
            });
            parts.push(key);
            offset += part_len;
        }
        joins.push(TreeJoin {
            name: name.to_string(),
            parts,
            len,
            blake3: blake3_of(pattern, file_base, len),
        });
    }
    for (name, len) in [
        ("large/l0.bin", scale(2 * GIB) + 1),
        ("large/l1.bin", scale(1536 * MIB) + 513),
        ("large/l2.bin", scale(GIB)),
        ("large/l3.bin", scale(512 * MIB) + 100),
        ("large/l4.bin", scale(300 * MIB) + 4_095),
        ("large/l5.bin", scale(100 * MIB) + 7),
    ] {
        let base = next_base(len);
        objects.push(TreeObject {
            key: name.to_string(),
            len,
            base,
            blake3: blake3_of(pattern, base, len),
        });
    }
    for i in 0..small_files {
        let len = ((i * 7919) % 150) * KIB + (i * 131) % 1000 + 1;
        let base = next_base(len);
        objects.push(TreeObject {
            key: format!("small/s-{i:04}.parquet"),
            len,
            base,
            blake3: blake3_of(pattern, base, len),
        });
    }
    let tree = Tree {
        version: TREE_VERSION,
        scale_div,
        small_files,
        objects,
        joins,
    };
    std::fs::create_dir_all(cache.parent().unwrap()).unwrap();
    std::fs::write(cache, serde_json::to_string(&tree).unwrap()).unwrap();
    tree
}

/// When the server last finished sending a small and a large object's bytes, in nanoseconds
/// since `epoch`
struct DoneTimes {
    epoch: Instant,
    small_ns: AtomicU64,
    large_ns: AtomicU64,
}

impl DoneTimes {
    fn mark(&self, small: bool) {
        let now = u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let slot = if small {
            &self.small_ns
        } else {
            &self.large_ns
        };
        slot.fetch_max(now, Ordering::Relaxed);
    }

    /// The last small and large body, in seconds since `since`
    fn last_since(&self, since: Instant) -> (Option<f64>, Option<f64>) {
        let base = since.duration_since(self.epoch).as_secs_f64();
        let secs = |slot: &AtomicU64| match slot.load(Ordering::Relaxed) {
            0 => None,
            ns => Some(ns as f64 / 1e9 - base),
        };
        (secs(&self.small_ns), secs(&self.large_ns))
    }
}

#[derive(Clone, Copy)]
struct ServeOptions {
    /// Each connection's rate cap, in bytes per second
    per_conn_bytes_per_sec: u64,
    latency: Duration,
}

struct Served {
    len: u64,
    base: u64,
}

/// Bodies on the wire for small and large objects
#[derive(Default)]
struct Active {
    small: AtomicUsize,
    large: AtomicUsize,
}

struct RangeServer {
    addr: SocketAddr,
    done: Arc<DoneTimes>,
    active: Arc<Active>,
    requests: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for RangeServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl RangeServer {
    async fn start(tree: &Tree, pattern: Bytes, options: ServeOptions) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let objects: Arc<HashMap<String, Served>> = Arc::new(
            tree.objects
                .iter()
                .map(|object| {
                    (
                        format!("/bench/{}", object.key),
                        Served {
                            len: object.len,
                            base: object.base,
                        },
                    )
                })
                .collect(),
        );
        let done = Arc::new(DoneTimes {
            epoch: Instant::now(),
            small_ns: AtomicU64::new(0),
            large_ns: AtomicU64::new(0),
        });
        let active = Arc::new(Active::default());
        let requests = Arc::new(AtomicU64::new(0));
        let task = {
            let (done, active, requests) = (done.clone(), active.clone(), requests.clone());
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let _ = stream.set_nodelay(true);
                    let conn = Conn {
                        objects: objects.clone(),
                        pattern: pattern.clone(),
                        done: done.clone(),
                        active: active.clone(),
                        requests: requests.clone(),
                        options,
                    };
                    tokio::spawn(async move {
                        let _ = conn.serve(stream).await;
                    });
                }
            })
        };
        Self {
            addr,
            done,
            active,
            requests,
            task,
        }
    }

    fn object(&self, key: &str) -> RemoteObject {
        RemoteObject::plain(
            RedactedUrl::parse(&format!("http://{}/bench/{key}", self.addr)).unwrap(),
        )
    }
}

/// A per-connection token bucket capping the send rate
struct TokenBucket {
    bytes_per_sec: f64,
    tokens: f64,
    last: Instant,
}

impl TokenBucket {
    fn new(bytes_per_sec: u64) -> Self {
        Self {
            bytes_per_sec: bytes_per_sec as f64,
            tokens: SEND_SLICE as f64,
            last: Instant::now(),
        }
    }

    async fn consume(&mut self, bytes: usize) {
        if self.bytes_per_sec <= 0.0 {
            return;
        }
        let now = Instant::now();
        self.tokens = (self.tokens
            + now.duration_since(self.last).as_secs_f64() * self.bytes_per_sec)
            .min(SEND_SLICE as f64);
        self.last = now;
        self.tokens -= bytes as f64;
        if self.tokens < 0.0 {
            // the debt stays: the next call credits the whole time since `last`, so a sleep
            // that overshoots (timers under load) is not lost from the rate
            tokio::time::sleep(Duration::from_secs_f64(-self.tokens / self.bytes_per_sec)).await;
        }
    }
}

struct Conn {
    objects: Arc<HashMap<String, Served>>,
    pattern: Bytes,
    done: Arc<DoneTimes>,
    active: Arc<Active>,
    requests: Arc<AtomicU64>,
    options: ServeOptions,
}

struct ActiveGuard<'a>(&'a AtomicUsize);

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn parse_range(value: &str, len: u64) -> Option<(u64, u64)> {
    let (start, end) = value.strip_prefix("bytes=")?.split_once('-')?;
    let start: u64 = start.parse().ok()?;
    let end: u64 = if end.is_empty() {
        len.checked_sub(1)?
    } else {
        end.parse::<u64>().ok()?.min(len.checked_sub(1)?)
    };
    (start <= end).then_some((start, end))
}

impl Conn {
    async fn serve(&self, stream: TcpStream) -> std::io::Result<()> {
        let mut reader = BufReader::new(stream);
        let mut bucket = TokenBucket::new(self.options.per_conn_bytes_per_sec);
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).await? == 0 {
                return Ok(());
            }
            let mut words = line.split_whitespace();
            let method = words.next().unwrap_or_default().to_string();
            let path = words.next().unwrap_or_default().to_string();
            if method.is_empty() {
                return Ok(());
            }
            let mut range = None;
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).await? == 0 {
                    return Ok(());
                }
                let header = header.trim_end();
                if header.is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.trim().eq_ignore_ascii_case("range")
                {
                    range = Some(value.trim().to_string());
                }
            }
            self.requests.fetch_add(1, Ordering::Relaxed);
            if !self.options.latency.is_zero() {
                tokio::time::sleep(self.options.latency).await;
            }
            let stream = reader.get_mut();
            let Some(object) = self.objects.get(&path) else {
                stream
                    .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                    .await?;
                continue;
            };
            let etag = format!("\"{:x}-{:x}\"", object.base, object.len);
            let common = format!(
                "Accept-Ranges: bytes\r\nETag: {etag}\r\nLast-Modified: Tue, 01 Dec 2026 00:00:00 GMT\r\n"
            );
            if method == "HEAD" {
                let head = format!(
                    "HTTP/1.1 200 OK\r\n{common}Content-Length: {}\r\n\r\n",
                    object.len
                );
                stream.write_all(head.as_bytes()).await?;
                continue;
            }
            let (status, start, len, extra) = match range {
                None => (200, 0, object.len, String::new()),
                Some(value) => match parse_range(&value, object.len) {
                    Some((start, end)) => (
                        206,
                        start,
                        end - start + 1,
                        format!("Content-Range: bytes {start}-{end}/{}\r\n", object.len),
                    ),
                    None => {
                        let head = format!(
                            "HTTP/1.1 416 Range Not Satisfiable\r\n{common}Content-Range: bytes */{}\r\nContent-Length: 0\r\n\r\n",
                            object.len
                        );
                        stream.write_all(head.as_bytes()).await?;
                        continue;
                    }
                },
            };
            let head =
                format!("HTTP/1.1 {status} OK\r\n{common}{extra}Content-Length: {len}\r\n\r\n");
            stream.write_all(head.as_bytes()).await?;
            let small = object.len <= SMALL_MAX;
            let counter = if small {
                &self.active.small
            } else {
                &self.active.large
            };
            counter.fetch_add(1, Ordering::Relaxed);
            let _guard = ActiveGuard(counter);
            let mut at = ((object.base + start) % PATTERN_LEN as u64) as usize;
            let mut left = len;
            while left > 0 {
                let take = ((PATTERN_LEN - at) as u64).min(left).min(SEND_SLICE as u64) as usize;
                bucket.consume(take).await;
                stream.write_all(&self.pattern[at..at + take]).await?;
                left -= take as u64;
                at = (at + take) % PATTERN_LEN;
            }
            stream.flush().await?;
            self.done.mark(small);
        }
    }
}

/// Process CPU seconds (user, system), page faults (minor, major) and peak RSS in KiB so far
fn rusage() -> (f64, f64, i64, i64, i64) {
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
        // macOS reports bytes where Linux reports KiB
        if cfg!(target_os = "macos") {
            usage.ru_maxrss / 1024
        } else {
            usage.ru_maxrss
        },
    )
}

/// Removes the output directory on drop, panics included
struct OutDir(PathBuf);

impl Drop for OutDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, Serialize)]
struct DownloadRun {
    label: String,
    /// `git describe` of the library under test, when the run sets it
    build: String,
    connections: usize,
    per_file: usize,
    file_concurrency: usize,
    chunk_mib: u64,
    conn_mbit_per_sec: u64,
    latency_ms: u64,
    blake3: bool,
    join: bool,
    sizes_known: bool,
    write_mode: String,
    objects: usize,
    total_bytes: u64,
    elapsed_secs: f64,
    gib_per_sec: f64,
    /// Process CPU over the run as a share of every core (the in-process server included)
    user_cpu_pct: f64,
    sys_cpu_pct: f64,
    minor_faults: i64,
    major_faults: i64,
    peak_rss_mib: i64,
    requests: u64,
    /// When the server finished its last small and large body
    small_end_secs: Option<f64>,
    large_end_secs: Option<f64>,
    /// How long after the last large body the last small one ended
    small_tail_secs: Option<f64>,
    /// How long `run_bulk` ran after the server sent its last byte: joins, final hashing and
    /// renames
    after_last_byte_secs: f64,
    /// Small bodies on the wire while large ones were (median, p10)
    small_while_large_median: usize,
    small_while_large_p10: usize,
}

/// One bulk download of the tree per invocation
///
/// Knobs (`BLOB_BEAM_DL_BENCH_*`, defaults): `LABEL`, `BUILD`, `DIR` (parent of the output
/// directory, `~/.cache/blob-beam-download-bench`; never a tmpfs if writes are to be measured),
/// `CONNECTIONS` (96), `PER_FILE` (range workers per file, 16), `FILE_CONCURRENCY` (8),
/// `CHUNK_MIB` (16), `CONN_MBPS` (400; 0 for no cap), `LATENCY_MS` (10), `DIGEST` (`none` or
/// `blake3`),
/// `JOIN` (1: join split files, dropping their parts; 0: keep parts as plain files), `SIZES`
/// (`known` or `unknown`, as in a `pull-stage`), `SCALE_DIV` (1), `SMALL_FILES` (9000),
/// `CHECK` (1: BLAKE3 every output file after the run when nothing verified it), `WRITE`
/// (`direct` or `buffered`) and `SMALL_STREAMS` (64)
#[tokio::test(flavor = "multi_thread")]
#[ignore = "local download benchmark; run with `just bench-download`"]
async fn bench_download() {
    let home = PathBuf::from(std::env::var_os("HOME").expect("HOME set"));
    let dir: PathBuf = std::env::var_os("BLOB_BEAM_DL_BENCH_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".cache/blob-beam-download-bench"));
    let label: String = env_or("BLOB_BEAM_DL_BENCH_LABEL", "run".to_string());
    let build: String = env_or("BLOB_BEAM_DL_BENCH_BUILD", String::new());
    let connections: usize = env_or("BLOB_BEAM_DL_BENCH_CONNECTIONS", 96);
    let per_file: usize = env_or("BLOB_BEAM_DL_BENCH_PER_FILE", 16);
    let file_concurrency: usize = env_or("BLOB_BEAM_DL_BENCH_FILE_CONCURRENCY", 8);
    let chunk_mib: u64 = env_or("BLOB_BEAM_DL_BENCH_CHUNK_MIB", 16);
    let conn_mbps: u64 = env_or("BLOB_BEAM_DL_BENCH_CONN_MBPS", 400);
    let latency_ms: u64 = env_or("BLOB_BEAM_DL_BENCH_LATENCY_MS", 10);
    let blake3 = match env_or("BLOB_BEAM_DL_BENCH_DIGEST", "none".to_string()).as_str() {
        "none" => false,
        "blake3" => true,
        other => panic!("BLOB_BEAM_DL_BENCH_DIGEST is `none` or `blake3`, not `{other}`"),
    };
    let join = env_or("BLOB_BEAM_DL_BENCH_JOIN", 1u8) == 1;
    let sizes_known = match env_or("BLOB_BEAM_DL_BENCH_SIZES", "known".to_string()).as_str() {
        "known" => true,
        "unknown" => false,
        other => panic!("BLOB_BEAM_DL_BENCH_SIZES is `known` or `unknown`, not `{other}`"),
    };
    let scale_div: u64 = env_or("BLOB_BEAM_DL_BENCH_SCALE_DIV", 1);
    let small_files: u64 = env_or("BLOB_BEAM_DL_BENCH_SMALL_FILES", 9000);
    let check = env_or("BLOB_BEAM_DL_BENCH_CHECK", 1u8) == 1;

    let pattern = pattern();
    let started_tree = Instant::now();
    let tree = tree(
        &pattern,
        &dir.join(format!(
            "tree-v{TREE_VERSION}-{scale_div}-{small_files}.json"
        )),
        scale_div,
        small_files,
    );
    eprintln!(
        "tree of {} objects ({:.2} GiB) ready in {:.1}s",
        tree.objects.len(),
        tree.total_bytes() as f64 / GIB as f64,
        started_tree.elapsed().as_secs_f64()
    );

    let out = OutDir(dir.join(format!("out-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&out.0);
    std::fs::create_dir_all(&out.0).unwrap();

    let server = RangeServer::start(
        &tree,
        pattern.clone(),
        ServeOptions {
            // megabits to bytes
            per_conn_bytes_per_sec: conn_mbps * 1_000_000 / 8,
            latency: Duration::from_millis(latency_ms),
        },
    )
    .await;
    let transport = Transport::new(TransportConfig {
        connections: NonZeroUsize::new(connections).unwrap(),
        stall_timeout: Duration::from_secs(60),
        http2: false,
        ..TransportConfig::default()
    })
    .unwrap();
    let mut config = FetchConfig {
        concurrency: NonZeroUsize::new(per_file).unwrap(),
        chunk_size: NonZeroU64::new(chunk_mib * MIB).unwrap(),
        ..FetchConfig::default()
    };
    let write_mode = bench_write_mode(&mut config);
    let fetcher = Fetcher::with_transport(transport, config, blob_beam::engine::silent());

    let digest = |hash: Blake3Hex| {
        if blake3 {
            Verification::Digest(ExpectedDigest::Blake3(hash))
        } else {
            Verification::None
        }
    };
    let rel = |key: &str| key.parse::<SafeRelPath>().unwrap();
    let plan = BulkPlan {
        files: tree
            .objects
            .iter()
            .map(|object| BulkFile {
                object: server.object(&object.key),
                rel_path: rel(&object.key),
                verification: digest(object.blake3),
                size: sizes_known.then_some(object.len),
            })
            .collect(),
        joins: if join {
            tree.joins
                .iter()
                .map(|joined| BulkJoin {
                    rel_path: rel(&joined.name),
                    parts: joined.parts.iter().map(|part| rel(part)).collect(),
                    verification: digest(joined.blake3),
                })
                .collect()
        } else {
            Vec::new()
        },
    };
    let options = bench_options(file_concurrency);

    // (small, large) bodies on the wire at the server
    let samples = Arc::new(Mutex::new(Vec::<(usize, usize)>::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (samples, stop, active) = (samples.clone(), stop.clone(), server.active.clone());
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
            while !stop.load(Ordering::Relaxed) {
                ticker.tick().await;
                samples.lock().unwrap().push((
                    active.small.load(Ordering::Relaxed),
                    active.large.load(Ordering::Relaxed),
                ));
            }
        })
    };

    let (user0, sys0, minflt0, majflt0, _) = rusage();
    let started = Instant::now();
    let report = run_bulk(&fetcher, plan, &out.0, options).await.unwrap();
    let elapsed = started.elapsed().as_secs_f64();
    let (user1, sys1, minflt1, majflt1, maxrss) = rusage();
    stop.store(true, Ordering::Relaxed);
    let _ = sampler.await;
    let (small_end, large_end) = server.done.last_since(started);
    let last_byte = small_end.unwrap_or(0.0).max(large_end.unwrap_or(0.0));
    assert_eq!(report.joined.len(), if join { tree.joins.len() } else { 0 });

    // every output file is there with the right length, and the right bytes when checked
    let mut expected: Vec<(String, u64, Blake3Hex)> = Vec::new();
    let joined_parts: std::collections::HashSet<&str> = if join {
        tree.joins
            .iter()
            .flat_map(|joined| joined.parts.iter().map(String::as_str))
            .collect()
    } else {
        Default::default()
    };
    for object in &tree.objects {
        if !joined_parts.contains(object.key.as_str()) {
            expected.push((object.key.clone(), object.len, object.blake3));
        }
    }
    if join {
        for joined in &tree.joins {
            expected.push((joined.name.clone(), joined.len, joined.blake3));
        }
    }
    for (key, len, hash) in &expected {
        let path = out.0.join(key);
        let meta = std::fs::metadata(&path).unwrap_or_else(|err| panic!("{key}: {err}"));
        assert_eq!(meta.len(), *len, "length of {key}");
        if check && !blake3 {
            let actual = blob_beam::digest::blake3_file(&path).unwrap();
            assert_eq!(actual, *hash, "BLAKE3 of {key}");
            if let Ok(file) = std::fs::File::open(&path) {
                drop_page_cache(&file, 0, 0);
            }
        }
    }
    for part in &joined_parts {
        assert!(!out.0.join(part).exists(), "{part} was left behind");
    }

    let samples = samples.lock().unwrap().clone();
    let mut while_large: Vec<usize> = samples
        .iter()
        .filter(|(_, large)| *large > 0)
        .map(|&(small, _)| small)
        .collect();
    while_large.sort_unstable();
    let pct = |v: &[usize], p: usize| v.get(v.len().saturating_sub(1) * p / 100).copied();
    let cores = std::thread::available_parallelism().unwrap().get() as f64;
    let total_bytes = tree.total_bytes();
    let run = DownloadRun {
        label,
        build,
        connections,
        per_file,
        file_concurrency,
        chunk_mib,
        conn_mbit_per_sec: conn_mbps,
        latency_ms,
        blake3,
        join,
        sizes_known,
        write_mode,
        objects: tree.objects.len(),
        total_bytes,
        elapsed_secs: elapsed,
        gib_per_sec: total_bytes as f64 / GIB as f64 / elapsed,
        user_cpu_pct: 100.0 * (user1 - user0) / (elapsed * cores),
        sys_cpu_pct: 100.0 * (sys1 - sys0) / (elapsed * cores),
        minor_faults: minflt1 - minflt0,
        major_faults: majflt1 - majflt0,
        peak_rss_mib: maxrss / 1024,
        requests: server.requests.load(Ordering::Relaxed),
        small_end_secs: small_end,
        large_end_secs: large_end,
        small_tail_secs: small_end
            .zip(large_end)
            .map(|(small, large)| (small - large).max(0.0)),
        after_last_byte_secs: (elapsed - last_byte).max(0.0),
        small_while_large_median: pct(&while_large, 50).unwrap_or(0),
        small_while_large_p10: pct(&while_large, 10).unwrap_or(0),
    };
    let line = serde_json::to_string(&run).unwrap();
    println!("{line}");
    let jsonl = std::env::var_os("BLOB_BEAM_DL_BENCH_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("_scratch/download-bench/runs.jsonl"));
    std::fs::create_dir_all(jsonl.parent().unwrap()).unwrap();
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&jsonl)
        .unwrap();
    writeln!(file, "{line}").unwrap();
}

/// The write mode asked for, from `BLOB_BEAM_DL_BENCH_WRITE` (`direct` or `buffered`)
fn bench_write_mode(config: &mut FetchConfig) -> String {
    let mode: String = env_or("BLOB_BEAM_DL_BENCH_WRITE", "direct".to_string());
    config.write_mode = mode.parse().unwrap();
    mode
}

/// `BLOB_BEAM_DL_BENCH_SMALL_STREAMS` (64) small files at once
fn bench_options(file_concurrency: usize) -> BulkOptions {
    BulkOptions {
        file_concurrency: NonZeroUsize::new(file_concurrency).unwrap(),
        small_streams: NonZeroUsize::new(env_or("BLOB_BEAM_DL_BENCH_SMALL_STREAMS", 64)).unwrap(),
        keep_parts: false,
        force: false,
    }
}

#[path = "../examples/s3_bench/evidence.rs"]
pub mod evidence;

#[test]
fn gcs_download_excludes_incomplete_or_mixed_payloads() {
    use blob_beam::gcs::{GcsRoute, GcsRouteCounters, GcsRoutes, GcsTransportMode};
    use evidence::{Evidence, Flow};
    let routes = GcsRoutes {
        last_route: Some(GcsRoute::GrpcTls),
        grpc_tls: GcsRouteCounters {
            read_rpcs: 2,
            read_bytes: 8192,
            ..Default::default()
        },
        ..Default::default()
    };
    let sample = |r, total| {
        Evidence::capture(
            GcsTransportMode::GrpcTls,
            Flow::Download,
            r,
            "f".repeat(64),
            total,
            8192,
        )
    };
    let result = sample(routes, 8192).unwrap();
    assert!(
        Evidence::capture(
            GcsTransportMode::Auto,
            Flow::Download,
            routes,
            "f".repeat(64),
            8192,
            8192
        )
        .is_err()
    );
    assert_eq!(serde_json::to_value(&result).unwrap()["route"], "GrpcTls");
    assert_eq!((result.payload_bytes(), result.retry_bytes()), (8192, 0));
    assert!(sample(routes, 8193).is_err());
    assert!(
        sample(
            GcsRoutes {
                http: GcsRouteCounters {
                    read_rpcs: 1,
                    ..Default::default()
                },
                ..routes
            },
            8192
        )
        .is_err()
    );
    assert!(
        sample(
            GcsRoutes {
                last_route: Some(GcsRoute::Http),
                ..routes
            },
            8192
        )
        .is_err()
    );
    assert!(sample(GcsRoutes::default(), 8192).is_err());
}

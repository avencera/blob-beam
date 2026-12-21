//! The download engine: metadata probe, work-stealing range workers with mid-chunk resume,
//! crash-safe checkpoints, verification and atomic finalization
//!
//! A download writes a file made of one or more remote objects ("sources"): one for an
//! ordinary download, or each part of a split file in order, which a bulk run writes straight
//! into the joined file. The file is cut into chunks that never span two sources; each chunk is
//! one ranged `GET`, and workers pull chunks from a shared queue.
//!
//! Chunks are written around the page cache by default ([`WriteMode::Direct`]). A file checked
//! against a BLAKE3 has each chunk hashed in memory as its bytes arrive, as one subtree of the
//! file's BLAKE3 tree (chunk sizes are powers of two for this), so a fresh download never reads
//! its file back. A resumed download hashes its finished chunks again from disk rather than
//! trusting the hashes in the resume state, which only say what arrived: a chunk whose bytes
//! changed since is fetched again, and the new chunks are hashed as they arrive. The file is
//! read back when a chunk is not one of those subtrees (a joined file whose part, other than
//! the last, is not a whole number of chunks)

use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::fs::File;
use std::io;
use std::num::{NonZeroU64, NonZeroUsize};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use eyre::{Result, WrapErr, bail, eyre};
use http::header::{
    ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, ETAG, IF_MATCH, LAST_MODIFIED, RANGE,
};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::cache::drop_page_cache;
use crate::checksum::Crc32c;
use crate::client::{Response, status_error};
use crate::digest::{HASH_BUFFER, PartHash, PartTree, digest_file_like};
use crate::gcs::{
    GcsSelection, GcsSnapshot,
    http::{GcsRequestTarget, check_range},
};
use crate::pool::{BUFFER_ALIGN, BufferPool};
use crate::retry::{AttemptError, GaveUp, RetryNotice, RetryPolicy, retry};
use crate::source::RemoteObject;
use crate::state::{ResumeState, SourceRecord, SourceVersion, Validator};
use crate::transport::{
    LaneCap, LaneGate, LaneShare, ObjectReply, RequestSlot, Transport, TransportConfig,
    WorkerDemandGuard,
};
use crate::types::{ByteRange, ContentRange, ExpectedDigest, RedactedUrl, parse_decimal};
use crate::writer::{ChunkHasher, ChunkWriter, PartFile, Sink};

pub(crate) mod sink;

pub use sink::{BytesSink, ObjectLen, RangeSink, SinkJob, SinkReport, SinkVerification};

/// The smallest chunk the auto-scaler picks for a medium file
pub const MIN_AUTO_CHUNK: u64 = 2 << 20;

/// How downloads write their files
///
/// [`WriteMode::Direct`] writes ranged downloads around the page cache: `O_DIRECT` on Linux,
/// `F_NOCACHE` on macOS. Many range workers writing one large file through the page cache
/// contend on that file's mapping lock, inserting pages that are only dropped again; a direct
/// write goes from an aligned buffer straight to the file system with neither. A download
/// writes through the page cache instead when its file system reports no direct-I/O alignment
/// (on Linux, `statx` `STATX_DIOALIGN`, which tmpfs, most network and FUSE file systems and
/// kernels before 6.1 lack), when its chunks are off that alignment, when it streams one
/// response (small files, servers without ranges), and when it must read the file back to
/// check it (a SHA-256, or a BLAKE3 whose chunk hashes are not all known), so that read finds
/// the pages it just wrote. The file's unaligned last block is always written through the
/// cache. [`DownloadReport::write_mode`] says which mode a download used
///
/// [`WriteMode::Mmap`] is an opt-in for downloads into a Linux tmpfs (such as `/dev/shm`), which
/// has no direct I/O; see its own documentation for when it applies and the risk it carries
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    /// Around the page cache where the file system allows it
    #[default]
    Direct,
    /// Through the page cache, dropping each file's pages once it is finished (with
    /// [`FetchConfig::drop_page_cache`])
    Buffered,
    /// Copied by every range worker into one shared memory mapping of the file, on Linux tmpfs
    /// only
    ///
    /// On tmpfs, `pwrite` holds the file's exclusive write lock, so a single large file written
    /// through the page cache tops out at about one core's copy rate (around 2.2 GiB/s); copies
    /// from bounded 512 KiB pool buffers into disjoint parts of a `MAP_SHARED` mapping run on
    /// every core at once.
    ///
    /// A ranged download maps its file only on Linux, when the file is on tmpfs, is not empty,
    /// and tmpfs has room for every byte not yet allocated across concurrent mapped and buffered
    /// downloads (including checkpoint files) in this process on that filesystem plus 64 MiB.
    /// Anywhere else (another file system or OS, too little free space, a failed `mmap`), and for
    /// downloads streamed in one response, it writes as [`WriteMode::Buffered`] does, which
    /// [`DownloadReport::write_mode`] then reports.
    ///
    /// The risk: a mapped page that tmpfs has no room for when it is first written raises
    /// `SIGBUS`, which kills the process rather than failing the download. Concurrent downloads
    /// in this process share a per-filesystem tmpfs reservation (a buffered download or fallback
    /// that would encroach on a live mapping's reserved space fails with storage-full instead of
    /// writing), so only an unrelated process filling the same tmpfs while it runs (or a tmpfs
    /// size lowered with `mount -o remount`) can crash it; so can another process truncating the
    /// locked `.blob-beam.part` file
    Mmap,
}

impl FromStr for WriteMode {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        match text {
            "direct" => Ok(Self::Direct),
            "buffered" => Ok(Self::Buffered),
            "mmap" => Ok(Self::Mmap),
            other => bail!("a write mode is `direct`, `buffered` or `mmap`, not `{other}`"),
        }
    }
}

impl fmt::Display for WriteMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Direct => "direct",
            Self::Buffered => "buffered",
            Self::Mmap => "mmap",
        })
    }
}

/// Download engine settings; client-level settings (connection budget, stall timeout, HTTP/2)
/// live in [`TransportConfig`]
#[derive(Clone, Copy, Debug)]
pub struct FetchConfig {
    /// Range workers per file
    pub concurrency: NonZeroUsize,
    /// The largest range one request covers; ranged downloads use the largest power of two
    /// that fits
    pub chunk_size: NonZeroU64,
    /// Files at or below this size use one stream
    pub min_parallel_size: u64,
    /// Retry and backoff settings
    pub retry: RetryPolicy,
    /// Bytes coalesced per positional write (direct writes use the full size; buffered and
    /// mapped writes cap at 512 KiB)
    pub write_buffer: NonZeroUsize,
    /// How often completed chunks are synced and recorded in the resume state
    pub checkpoint_interval: Duration,
    /// Drop downloaded bytes from the page cache once nothing reads them back
    pub drop_page_cache: bool,
    /// Whether ranged downloads write around the page cache, through it, or (on Linux tmpfs)
    /// through a shared mapping
    pub write_mode: WriteMode,
}

impl Default for FetchConfig {
    fn default() -> Self {
        Self {
            concurrency: NonZeroUsize::new(16).expect("non-zero"),
            chunk_size: NonZeroU64::new(16 << 20).expect("non-zero"),
            min_parallel_size: 4 << 20,
            retry: RetryPolicy::default(),
            write_buffer: NonZeroUsize::new(2 << 20).expect("non-zero"),
            checkpoint_interval: Duration::from_secs(1),
            drop_page_cache: true,
            write_mode: WriteMode::Direct,
        }
    }
}

/// The largest power of two at or below `value` (which is positive)
fn floor_power_of_two(value: u64) -> u64 {
    1 << (63 - value.max(1).leading_zeros())
}

impl FetchConfig {
    /// The chunk size for a file of `total` bytes, always a power of two (so chunks are
    /// subtrees of the file's BLAKE3 and land on direct-I/O boundaries): the smallest one
    /// holding the whole file at or below `min_parallel_size`, else the largest at or below
    /// `chunk_size`, scaled down towards `max(2 MiB, total / concurrency)` when fewer than
    /// `concurrency` full chunks would fit
    pub fn chunk_size_for(&self, total: u64) -> u64 {
        if total <= self.min_parallel_size {
            // past 2^63 no power of two holds the file, so it takes two chunks
            return total.max(1).checked_next_power_of_two().unwrap_or(1 << 63);
        }
        let chunk = floor_power_of_two(self.chunk_size.get());
        let workers = self.concurrency.get() as u64;
        if total < workers.saturating_mul(chunk) {
            return floor_power_of_two(total.div_ceil(workers))
                .max(MIN_AUTO_CHUNK)
                .min(chunk);
        }
        chunk
    }
}

/// Progress and problems reported while downloading; every URL is redacted
#[derive(Clone, Debug)]
pub enum FetchEvent {
    /// A request failed transiently and will be retried
    Retrying {
        /// The source
        source: RedactedUrl,
        /// The retry number since the last progress
        attempt: u32,
        /// The wait before it
        delay: Duration,
        /// Why
        reason: String,
    },
    /// A download continues from a previous run's `.part`
    Resuming {
        /// The source
        source: RedactedUrl,
        /// Chunks already on disk
        completed_chunks: u64,
        /// All chunks
        total_chunks: u64,
    },
    /// Previous partial state was thrown away
    Restarting {
        /// The source
        source: RedactedUrl,
        /// Why
        reason: String,
    },
}

impl fmt::Display for FetchEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Retrying {
                source,
                attempt,
                delay,
                reason,
            } => {
                write!(
                    f,
                    "retry {attempt} in {:.1}s for {source}: {reason}",
                    delay.as_secs_f64()
                )
            }
            Self::Resuming {
                source,
                completed_chunks,
                total_chunks,
            } => {
                write!(
                    f,
                    "resuming {source}: {completed_chunks}/{total_chunks} chunks already on disk"
                )
            }
            Self::Restarting { source, reason } => write!(f, "restarting {source}: {reason}"),
        }
    }
}

/// A callback for [`FetchEvent`]s
pub type EventSink = Arc<dyn Fn(&FetchEvent) + Send + Sync>;

/// An [`EventSink`] that ignores everything
pub fn silent() -> EventSink {
    Arc::new(|_| {})
}

/// How a downloaded file is checked before it is moved into place
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verification {
    /// Hash it and require this digest
    Digest(ExpectedDigest),
    /// No user digest (GCS CRC32C, lengths and version checks still apply)
    None,
}

impl Verification {
    /// The digest to check, if any
    pub fn digest(&self) -> Option<&ExpectedDigest> {
        match self {
            Self::Digest(digest) => Some(digest),
            Self::None => None,
        }
    }
}

/// One file to download
#[derive(Clone, Debug)]
pub struct DownloadJob {
    /// Where from
    pub object: RemoteObject,
    /// The final path; `<dest>.blob-beam.part` and `<dest>.blob-beam.state.json` sit beside it
    pub dest: PathBuf,
    /// The content check
    pub verification: Verification,
    /// The expected size, when known in advance; a known size at or below
    /// [`FetchConfig::min_parallel_size`] is fetched with one `GET` and no probe
    pub size: Option<u64>,
    /// Download again even when `dest` already looks complete
    pub force: bool,
}

/// What happened to one job
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadOutcome {
    /// Bytes were fetched and the file moved into place
    Downloaded,
    /// `dest` already matched, so nothing was fetched
    AlreadyPresent,
}

/// The summary of one job
#[derive(Clone, Debug, Serialize)]
pub struct DownloadReport {
    /// The redacted source (the first part, for a file joined from parts)
    pub source: RedactedUrl,
    /// The final path
    pub dest: PathBuf,
    /// Downloaded or already present
    pub outcome: DownloadOutcome,
    /// The file size
    pub size: u64,
    /// Bytes fetched over the network by this run
    pub fetched_bytes: u64,
    /// Wall time in seconds
    pub elapsed_secs: f64,
    /// Chunks in the plan (0 for a single stream without ranges)
    pub chunks_total: u64,
    /// Chunks a previous run had already completed
    pub chunks_resumed: u64,
    /// Transient failures retried
    pub retries: u64,
    /// The digest checked, if any
    pub verified: Option<String>,
    /// How this run wrote the file: [`WriteMode::Mmap`] if any write went through a mapping,
    /// else [`WriteMode::Direct`] if any went around the page cache, else
    /// [`WriteMode::Buffered`]; `None` when it wrote nothing (a file already in place, an empty
    /// one, or a resume that found every chunk done)
    pub write_mode: Option<WriteMode>,
    /// The remote objects the file was made of: 1, or a joined file's part count
    pub sources: usize,
}

impl DownloadReport {
    /// Fetched megabytes (10^6) per second
    pub fn mb_per_sec(&self) -> f64 {
        if self.elapsed_secs > 0.0 {
            self.fetched_bytes as f64 / 1e6 / self.elapsed_secs
        } else {
            0.0
        }
    }
}

/// The suffix of the partial download beside its destination
pub const PART_SUFFIX: &str = ".blob-beam.part";
/// The suffix of the resume record beside its destination
pub const STATE_SUFFIX: &str = ".blob-beam.state.json";
/// Every suffix blob-beam puts beside a destination while working on it: the partial
/// download, its resume record and that record's temp file, and a join's or list's `.partial`
pub const WORKING_SUFFIXES: [&str; 4] = [
    PART_SUFFIX,
    STATE_SUFFIX,
    ".blob-beam.state.json.tmp",
    PARTIAL_SUFFIX,
];
/// The suffix of a joined file or downloaded list before it is moved into place
pub const PARTIAL_SUFFIX: &str = ".blob-beam.partial";

/// `<dest>.blob-beam.part` and `<dest>.blob-beam.state.json`; the long suffixes keep a
/// download of `data` from colliding with an object really named `data.part`
#[derive(Clone, Debug)]
pub struct PartPaths {
    /// The final path
    pub dest: PathBuf,
    /// The partial download, locked while a download works on it
    pub part: PathBuf,
    /// Its resume record
    pub state: PathBuf,
}

/// `path` with `suffix` appended to its file name
pub(crate) fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

impl PartPaths {
    /// The working paths for `dest`
    pub fn for_dest(dest: &Path) -> Self {
        Self {
            dest: dest.to_path_buf(),
            part: with_suffix(dest, PART_SUFFIX),
            state: with_suffix(dest, STATE_SUFFIX),
        }
    }
}

/// Remote size, range support and validators
#[derive(Clone, Debug)]
pub(crate) struct RemoteMeta {
    total: u64,
    accepts_ranges: bool,
    version: SourceVersion<GcsSnapshot>,
}

impl RemoteMeta {
    /// Whether bytes from separate requests can be stitched together: ranges need a strong
    /// `ETag` (sent as `If-Match`) or a content digest to catch a version change between
    /// requests, so without either the file comes from one whole-body GET
    fn ranges_are_safe(&self, verification: &Verification) -> bool {
        self.accepts_ranges
            && (verification.digest().is_some()
                || match &self.version {
                    SourceVersion::Http(v) => v.strong_etag().is_some(),
                    SourceVersion::Gcs(_) => true,
                })
    }

    /// The object's size
    pub(crate) fn total(&self) -> u64 {
        self.total
    }
}

/// The probe's verdict
enum Probe {
    Known(RemoteMeta),
    /// The server answered the range probe with the whole body (`200`); stream it as is
    Streaming {
        response: Response,
        slot: RequestSlot,
        total: Option<u64>,
    },
}

fn header_u64(response: &Response, name: &str) -> Option<u64> {
    response
        .header(name)
        .and_then(|value| parse_decimal(value.trim()))
}

fn validator_of(response: &Response) -> Validator {
    Validator {
        etag: response.header(ETAG.as_str()).map(str::to_string),
        last_modified: response.header(LAST_MODIFIED.as_str()).map(str::to_string),
    }
}

/// Fails closed when a response names a different version than the one being assembled
fn check_validator(expected: &Validator, response: &Response) -> Result<(), AttemptError> {
    let got = validator_of(response);
    if let (Some(want), Some(have)) = (&expected.etag, &got.etag)
        && want != have
    {
        return Err(AttemptError::fatal(eyre!(
            "{} changed while downloading (ETag {want} became {have}); rerun to start over",
            response.url
        )));
    }
    if expected.etag.is_none()
        && let (Some(want), Some(have)) = (&expected.last_modified, &got.last_modified)
        && want != have
    {
        return Err(AttemptError::fatal(eyre!(
            "{} changed while downloading (Last-Modified {want} became {have}); rerun to start over",
            response.url
        )));
    }
    Ok(())
}

/// Per-download counters
#[derive(Default, Debug)]
struct RunStats {
    fetched: AtomicU64,
    retries: AtomicU64,
}

struct Inner {
    transport: Transport,
    config: FetchConfig,
    /// Write buffers for every download, bounded by one budget
    pool: BufferPool,
    events: EventSink,
    bytes_total: AtomicU64,
}

/// The shared downloader: one [`Transport`] (HTTP client and request budget) and one disk write
/// budget for every file
#[derive(Clone)]
pub struct Fetcher {
    inner: Arc<Inner>,
}

impl fmt::Debug for Fetcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fetcher")
            .field("transport", &self.inner.transport)
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

/// One file made of a split object's parts, downloaded straight into place: `sources` in
/// order, each with the size and validators its probe found
pub(crate) struct JoinedJob {
    /// The joined file
    pub(crate) dest: PathBuf,
    /// The parts in order, probed
    pub(crate) sources: Vec<ProbedSource>,
    /// The check on the joined file
    pub(crate) verification: Verification,
}

/// A remote object and what its probe found
#[derive(Clone)]
pub(crate) struct ProbedSource {
    pub(crate) object: RemoteObject,
    pub(crate) meta: RemoteMeta,
}

/// One source of a download and where its bytes start in the file
struct Segment {
    object: RemoteObject,
    meta: RemoteMeta,
    offset: u64,
}

impl Segment {
    fn record(&self) -> SourceRecord {
        let url = self.object.url();
        match &self.meta.version {
            SourceVersion::Http(v) => SourceRecord::new(url, self.meta.total, v.clone()),
            SourceVersion::Gcs(snapshot) => SourceRecord::gcs(url, snapshot),
        }
    }
}

#[derive(Clone, Copy)]
struct ChunkDigest {
    hash: Option<PartHash>,
    crc: Option<Crc32c>,
}

impl ChunkDigest {
    fn finish(tree: Option<PartTree>, hasher: ChunkHasher) -> Self {
        Self {
            hash: tree.zip(hasher.blake3).map(|(tree, h)| tree.close(&h)),
            crc: hasher.crc,
        }
    }
}

/// What [`Fetcher::download_ranges`] did
struct RangeOutcome {
    chunks_total: u64,
    chunks_resumed: u64,
    /// The file's digest when its chunk hashes made it, so finalizing reads nothing back
    digest: Option<ExpectedDigest>,
}

impl Fetcher {
    /// Builds a fetcher on its own transport with [`TransportConfig::default`]
    pub fn new(config: FetchConfig, events: EventSink) -> Result<Self> {
        Ok(Self::with_transport(
            Transport::new(TransportConfig::default())?,
            config,
            events,
        ))
    }

    /// Builds a fetcher on `transport`, sharing its client and request budget with whatever
    /// else uses it
    pub fn with_transport(transport: Transport, config: FetchConfig, events: EventSink) -> Self {
        // per request in flight: one buffer filling from the network and two being written keep
        // the network ahead of the disk
        // saturating, so an absurd write_buffer fails each download with a clear error
        // instead of overflowing into a zero budget
        let buffer = (config.write_buffer.get() as u64)
            .checked_next_multiple_of(BUFFER_ALIGN as u64)
            .unwrap_or(u64::MAX);
        let pool = BufferPool::new(
            (transport.config().connections.get() as u64)
                .saturating_mul(3)
                .saturating_mul(buffer),
        );
        Self {
            inner: Arc::new(Inner {
                transport,
                config,
                pool,
                events,
                bytes_total: AtomicU64::new(0),
            }),
        }
    }

    /// The engine settings
    pub fn config(&self) -> &FetchConfig {
        &self.inner.config
    }

    /// The transport, to share with other engines
    pub fn transport(&self) -> &Transport {
        &self.inner.transport
    }

    /// Bytes received so far by every download of this fetcher
    pub fn bytes_received(&self) -> u64 {
        self.inner.bytes_total.load(Ordering::Relaxed)
    }

    pub(crate) fn emit(&self, event: FetchEvent) {
        (self.inner.events)(&event);
    }

    /// Runs `attempt` until it succeeds, fails fatally, or exhausts retries
    async fn with_retries<T, F, Fut>(
        &self,
        source: &RedactedUrl,
        stats: Option<&RunStats>,
        mut attempt: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, AttemptError>>,
    {
        let notify = |notice: RetryNotice| {
            if let Some(stats) = stats {
                stats.retries.fetch_add(1, Ordering::Relaxed);
            }
            self.emit(FetchEvent::Retrying {
                source: source.clone(),
                attempt: notice.attempt,
                delay: notice.delay,
                reason: notice.reason,
            });
        };
        retry(&self.inner.config.retry, notify, |_| attempt())
            .await
            .map_err(GaveUp::into_report)
    }

    /// Fetches a whole small object into memory (manifests, checksum lists, listings), with
    /// retries, refusing bodies over `limit` bytes
    ///
    /// A `404` or `403` comes back as [`ObjectReply::Missing`] or [`ObjectReply::Forbidden`],
    /// neither retried, so the caller picks the policy (say, treat `404` as gone but retry a
    /// `403`); [`ObjectReply::into_found`] turns both into errors
    pub async fn fetch_bytes(
        &self,
        object: &RemoteObject,
        limit: usize,
    ) -> Result<ObjectReply<Bytes>> {
        let headers = HeaderMap::new();
        self.with_retries(object.url(), None, || {
            self.inner.transport.get_bytes(object, &headers, limit)
        })
        .await
    }

    /// Probes `object`, holding each request's slot under `lane` as well as the budget
    async fn probe(&self, object: &RemoteObject, lane: Option<&LaneGate>) -> Result<Probe> {
        self.with_retries(object.url(), None, || self.probe_once(object, lane))
            .await
    }

    /// The size a probe of `object` finds, if it finds one; a failed probe is `None`, and the
    /// download that follows reports why
    pub(crate) async fn probe_size(&self, object: &mut RemoteObject) -> Option<u64> {
        match self.probe(object, None).await {
            Ok(Probe::Known(meta)) => {
                if let SourceVersion::Gcs(snapshot) = meta.version {
                    object.bind_snapshot(snapshot);
                }
                Some(meta.total)
            }
            Ok(Probe::Streaming { total, .. }) => total,
            Err(_) => None,
        }
    }

    /// Probes `object` for a ranged download into a joined file: `None` when its bytes cannot
    /// be fetched in ranges safely (no range support, or neither a strong `ETag` nor
    /// `verification` to catch a change between requests)
    pub(crate) async fn probe_part(
        &self,
        object: &RemoteObject,
        verification: &Verification,
        lane: Option<&Arc<LaneCap>>,
    ) -> Result<Option<ProbedSource>> {
        let gate = lane.cloned().map(LaneGate::Cap);
        Ok(match self.probe(object, gate.as_ref()).await? {
            Probe::Known(meta) if meta.ranges_are_safe(verification) => Some(ProbedSource {
                object: object.clone(),
                meta,
            }),
            _ => None,
        })
    }

    async fn probe_once(
        &self,
        object: &RemoteObject,
        lane: Option<&LaneGate>,
    ) -> Result<Probe, AttemptError> {
        let client = self.inner.transport.client();
        let slot = self
            .inner
            .transport
            .request_slot_in(lane)
            .await
            .map_err(AttemptError::Fatal)?;
        if let Some((identity, selection)) = object.gcs() {
            let gcs = self.inner.transport.gcs(object.auth()).await?;
            #[cfg(feature = "gcs-grpc")]
            if let Some(grpc) = gcs.grpc {
                let snapshot = grpc
                    .snapshot(identity, selection, object.url())
                    .await?
                    .into_found()
                    .map_err(AttemptError::Fatal)?;
                return Ok(Probe::Known(RemoteMeta {
                    total: snapshot.stored_size(),
                    accepts_ranges: true,
                    version: SourceVersion::Gcs(snapshot),
                }));
            }
            let head = gcs
                .send(
                    Method::HEAD,
                    object,
                    HeaderMap::new(),
                    GcsRequestTarget::from_selection(selection),
                )
                .await?;
            if head.status() != StatusCode::OK {
                return Err(status_error(client, head, "GCS HEAD").await);
            }
            let snapshot = gcs.snapshot(identity, selection, &head).await?;
            return Ok(Probe::Known(RemoteMeta {
                total: snapshot.stored_size(),
                accepts_ranges: true,
                version: SourceVersion::Gcs(snapshot),
            }));
        }
        let head = client.send(Method::HEAD, object, &HeaderMap::new()).await?;
        match head.status() {
            status if status.is_success() => {
                let total = header_u64(&head, CONTENT_LENGTH.as_str());
                let accepts_ranges = head.header(ACCEPT_RANGES.as_str()).is_some_and(|value| {
                    value
                        .split(',')
                        .any(|unit| unit.trim().eq_ignore_ascii_case("bytes"))
                });
                if let Some(total) = total
                    && (accepts_ranges || total <= self.inner.config.min_parallel_size)
                {
                    return Ok(Probe::Known(RemoteMeta {
                        total,
                        accepts_ranges,
                        version: SourceVersion::Http(validator_of(&head)),
                    }));
                }
            }
            // the presigned-GET trap: HEAD is outside the signature, so ask with a 1-byte GET
            StatusCode::FORBIDDEN
            | StatusCode::METHOD_NOT_ALLOWED
            | StatusCode::NOT_IMPLEMENTED => {}
            _ => return Err(status_error(client, head, "HEAD").await),
        }

        let mut headers = HeaderMap::new();
        headers.insert(RANGE, HeaderValue::from_static("bytes=0-0"));
        let response = client.send(Method::GET, object, &headers).await?;
        match response.status() {
            StatusCode::PARTIAL_CONTENT => {
                let content_range = parse_content_range(&response)?;
                let ContentRange::Bytes { range, total } = content_range else {
                    return Err(AttemptError::fatal(eyre!(
                        "{} sent 206 without a byte range",
                        response.url
                    )));
                };
                if range.start() != 0 {
                    return Err(AttemptError::fatal(eyre!(
                        "{} answered bytes=0-0 with {range:?}",
                        response.url
                    )));
                }
                Ok(Probe::Known(RemoteMeta {
                    total,
                    accepts_ranges: true,
                    version: SourceVersion::Http(validator_of(&response)),
                }))
            }
            StatusCode::RANGE_NOT_SATISFIABLE => match parse_content_range(&response)? {
                ContentRange::Unsatisfied { total: 0 } => Ok(Probe::Known(RemoteMeta {
                    total: 0,
                    accepts_ranges: true,
                    version: SourceVersion::Http(validator_of(&response)),
                })),
                other => Err(AttemptError::fatal(eyre!(
                    "{} refused bytes=0-0 with Content-Range {other:?}",
                    response.url
                ))),
            },
            StatusCode::OK => {
                let total = header_u64(&response, CONTENT_LENGTH.as_str());
                Ok(Probe::Streaming {
                    response,
                    slot,
                    total,
                })
            }
            _ => Err(status_error(client, response, "GET bytes=0-0").await),
        }
    }

    /// Initial fair-share connection estimate for a file of `size` bytes before workers spawn
    fn estimated_lane_demand(&self, size: Option<u64>) -> usize {
        size.map_or(self.inner.config.concurrency.get(), |size| {
            let chunk = self.inner.config.chunk_size_for(size).max(1);
            size.div_ceil(chunk)
                .clamp(1, self.inner.config.concurrency.get() as u64) as usize
        })
    }

    /// Downloads one file: probe, resume or start, verify, then rename into place
    pub async fn download(&self, job: &DownloadJob) -> Result<DownloadReport> {
        self.download_in(job, None).await
    }

    /// [`Fetcher::download`] with the range requests of a chunked download held under `lane`
    /// as well as the request budget
    pub(crate) async fn download_in(
        &self,
        job: &DownloadJob,
        lane: Option<&Arc<LaneCap>>,
    ) -> Result<DownloadReport> {
        let started = Instant::now();
        let paths = PartPaths::for_dest(&job.dest);
        create_parent(&job.dest).await?;
        let stats = Arc::new(RunStats::default());
        let present = |size: u64| DownloadReport {
            source: job.object.url().clone(),
            dest: job.dest.clone(),
            outcome: DownloadOutcome::AlreadyPresent,
            size,
            fetched_bytes: 0,
            elapsed_secs: started.elapsed().as_secs_f64(),
            chunks_total: 0,
            chunks_resumed: 0,
            retries: 0,
            verified: job.verification.digest().map(ToString::to_string),
            write_mode: None,
            sources: 1,
        };

        // the same local length cannot prove which GCS generation is on disk
        let existing_len = match (job.force, tokio::fs::metadata(&job.dest).await) {
            (false, Ok(meta)) if meta.is_file() => Some(meta.len()),
            _ => None,
        };
        let mut compare_remote_size = None;
        if let Some(len) = existing_len {
            match (&job.verification, job.size) {
                (Verification::Digest(expected), _) => {
                    if self.digest_matches(&job.dest, expected).await? {
                        return Ok(present(len));
                    }
                }
                (Verification::None, _) if job.object.gcs().is_some() => {}
                (Verification::None, Some(size)) if size == len => return Ok(present(len)),
                (Verification::None, Some(_)) => {}
                (Verification::None, None) => compare_remote_size = Some(len),
            }
        }

        let share = lane.map(|cap| cap.join(self.estimated_lane_demand(job.size)));
        let gate = share.as_ref().cloned().map(LaneGate::Share);

        // a small file of known size is one GET: no probe, no ranges, nothing to resume
        let probe = match job.size {
            Some(size) if size <= self.inner.config.min_parallel_size => {
                if job.object.gcs().is_some() && self.transport().config().gcs_transport.grpc() {
                    Some(self.probe(&job.object, gate.as_ref()).await?)
                } else {
                    None
                }
            }
            _ => Some(self.probe(&job.object, gate.as_ref()).await?),
        };
        let remote_total = match &probe {
            None => job.size,
            Some(Probe::Known(meta)) => Some(meta.total),
            Some(Probe::Streaming { total, .. }) => *total,
        };
        if let (Some(expected), Some(remote)) = (job.size, remote_total)
            && expected != remote
        {
            bail!(
                "{} is {remote} bytes but {expected} were expected",
                job.object.url()
            );
        }
        if let (Some(local), Some(remote)) = (compare_remote_size, remote_total)
            && local == remote
        {
            return Ok(present(local));
        }

        // held until the file is renamed into place or the download gives up, and taken before
        // the resume state is read or the part is resized
        let part = Arc::new(self.lock_part(&paths)?);
        let (size, outcome) = match probe {
            None => {
                let size = self
                    .stream_whole(job, &part, None, job.size, share.as_ref(), &stats)
                    .await?;
                (size, RangeOutcome::streamed())
            }
            Some(Probe::Streaming {
                response,
                slot,
                total,
            }) => {
                let size = self
                    .stream_whole(
                        job,
                        &part,
                        Some((response, slot)),
                        total,
                        share.as_ref(),
                        &stats,
                    )
                    .await?;
                (size, RangeOutcome::streamed())
            }
            Some(Probe::Known(meta)) if meta.total == 0 => {
                remove_if_exists(&paths.state)?;
                part.reset(Some(0))?;
                (0, RangeOutcome::streamed())
            }
            Some(Probe::Known(meta)) if !meta.ranges_are_safe(&job.verification) => {
                let size = self
                    .stream_whole(job, &part, None, Some(meta.total), share.as_ref(), &stats)
                    .await?;
                (size, RangeOutcome::streamed())
            }
            Some(Probe::Known(meta)) => {
                let total = meta.total;
                let segments = vec![Segment {
                    object: job.object.clone(),
                    meta,
                    offset: 0,
                }];
                let outcome = self
                    .download_ranges(
                        &paths,
                        &part,
                        segments,
                        &job.verification,
                        share.as_ref(),
                        &stats,
                    )
                    .await?;
                (total, outcome)
            }
        };
        // release this file's fair-share membership before local verification and rename
        drop(gate);
        drop(share);
        if let Some(expected) = job.size
            && expected != size
        {
            bail!(
                "{} delivered {size} bytes but {expected} were expected",
                job.object.url()
            );
        }

        let write_mode = part.written_mode();
        self.finalize(
            &paths,
            job.object.url(),
            &job.verification,
            outcome.digest,
            part,
        )
        .await?;
        Ok(DownloadReport {
            source: job.object.url().clone(),
            dest: job.dest.clone(),
            outcome: DownloadOutcome::Downloaded,
            size,
            fetched_bytes: stats.fetched.load(Ordering::Relaxed),
            elapsed_secs: started.elapsed().as_secs_f64(),
            chunks_total: outcome.chunks_total,
            chunks_resumed: outcome.chunks_resumed,
            retries: stats.retries.load(Ordering::Relaxed),
            verified: job.verification.digest().map(ToString::to_string),
            write_mode,
            sources: 1,
        })
    }

    /// Downloads a file joined from parts straight into place: each part's bytes are fetched
    /// in ranges and written at their offset of the joined file, which is checked and renamed
    /// like any download (the caller has decided it is not already in place). The parts never
    /// touch the disk on their own
    pub(crate) async fn download_joined(
        &self,
        job: JoinedJob,
        lane: Option<&Arc<LaneCap>>,
    ) -> Result<DownloadReport> {
        let started = Instant::now();
        let first = job
            .sources
            .first()
            .ok_or_else(|| eyre!("{} has no parts", job.dest.display()))?
            .object
            .url()
            .clone();
        let paths = PartPaths::for_dest(&job.dest);
        create_parent(&job.dest).await?;
        let stats = Arc::new(RunStats::default());
        let count = job.sources.len();
        let mut offset = 0u64;
        let mut segments = Vec::with_capacity(count);
        for source in job.sources {
            let next = offset.checked_add(source.meta.total).ok_or_else(|| {
                eyre!(
                    "the parts of {} add up to more bytes than a file holds",
                    job.dest.display()
                )
            })?;
            segments.push(Segment {
                object: source.object,
                offset,
                meta: source.meta,
            });
            offset = next;
        }
        let size = offset;
        let part = Arc::new(self.lock_part(&paths)?);
        let outcome = if size == 0 {
            remove_if_exists(&paths.state)?;
            part.reset(Some(0))?;
            RangeOutcome::streamed()
        } else {
            let share = lane.map(|cap| cap.join(self.estimated_lane_demand(Some(size))));
            let outcome = self
                .download_ranges(
                    &paths,
                    &part,
                    segments,
                    &job.verification,
                    share.as_ref(),
                    &stats,
                )
                .await?;
            drop(share);
            outcome
        };
        let write_mode = part.written_mode();
        self.finalize(&paths, &first, &job.verification, outcome.digest, part)
            .await?;
        Ok(DownloadReport {
            source: first,
            dest: job.dest,
            outcome: DownloadOutcome::Downloaded,
            size,
            fetched_bytes: stats.fetched.load(Ordering::Relaxed),
            elapsed_secs: started.elapsed().as_secs_f64(),
            chunks_total: outcome.chunks_total,
            chunks_resumed: outcome.chunks_resumed,
            retries: stats.retries.load(Ordering::Relaxed),
            verified: job.verification.digest().map(ToString::to_string),
            write_mode,
            sources: count,
        })
    }

    /// Locks `<dest>.blob-beam.part`, with a direct descriptor when direct writes are wanted
    fn lock_part(&self, paths: &PartPaths) -> Result<PartFile> {
        PartFile::lock(
            &paths.part,
            self.inner.pool.clone(),
            self.inner.config.write_mode == WriteMode::Direct,
        )
    }

    async fn digest_matches(&self, path: &Path, expected: &ExpectedDigest) -> Result<bool> {
        let path = path.to_path_buf();
        let expected = *expected;
        let drop_cache = self.inner.config.drop_page_cache;
        let actual =
            tokio::task::spawn_blocking(move || digest_file_like(&path, &expected, drop_cache))
                .await??;
        Ok(actual == expected)
    }

    /// Checks the content (with `computed` when the chunks were hashed as they arrived, else by
    /// reading the part back), renames the part into place and removes the resume state, all
    /// under the part's lock, which goes once `part` is dropped
    async fn finalize(
        &self,
        paths: &PartPaths,
        source: &RedactedUrl,
        verification: &Verification,
        computed: Option<ExpectedDigest>,
        part: Arc<PartFile>,
    ) -> Result<()> {
        let drop_cache = self.inner.config.drop_page_cache;
        if let Verification::Digest(expected) = verification {
            let expected = *expected;
            let actual = match computed {
                Some(actual) => actual,
                None => {
                    let part = paths.part.clone();
                    tokio::task::spawn_blocking(move || {
                        digest_file_like(&part, &expected, drop_cache)
                    })
                    .await??
                }
            };
            if actual != expected {
                remove_if_exists(&paths.part)?;
                remove_if_exists(&paths.state)?;
                bail!(
                    "{} from {source} does not match its {}: expected {expected}, got {actual}; the partial download was removed",
                    paths.dest.display(),
                    expected.algorithm()
                );
            }
        }
        let read_back = verification.digest().is_some() && computed.is_none();
        let paths = paths.clone();
        // the rename and the directory sync wait on the file system's journal, so they run on
        // the blocking pool rather than stalling a runtime thread that other downloads share
        tokio::task::spawn_blocking(move || -> Result<()> {
            if drop_cache && !read_back {
                // nothing read the file back (which drops its pages itself), so its pages (a
                // direct download's last block, or every page of a buffered one) go once here
                // rather than chunk by chunk
                part.drop_cache(0, 0);
            }
            std::fs::rename(&paths.part, &paths.dest)
                .wrap_err_with(|| format!("moving {} into place", paths.part.display()))?;
            remove_if_exists(&paths.state)?;
            if let Some(parent) = paths
                .dest
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                && let Ok(dir) = std::fs::File::open(parent)
            {
                // best effort: make the rename itself durable
                let _ = dir.sync_all();
            }
            // the lock is held until the file is in place
            drop(part);
            Ok(())
        })
        .await?
    }

    /// Streams the whole body from offset 0 (a small file of known size, no range support, no
    /// way to stitch ranges safely, or a `200` to the range probe); a failure restarts from
    /// the beginning
    async fn stream_whole(
        &self,
        job: &DownloadJob,
        part: &PartFile,
        mut first: Option<(Response, RequestSlot)>,
        total: Option<u64>,
        lane: Option<&Arc<LaneShare>>,
        stats: &RunStats,
    ) -> Result<u64> {
        let _worker_demand = lane.map(|share| share.enter_active(1));
        let gate = lane.cloned().map(LaneGate::Share);
        // a stream is never resumed, so no state may outlive it
        remove_if_exists(&PartPaths::for_dest(&job.dest).state)?;
        let client = self.inner.transport.client();
        self.with_retries(job.object.url(), Some(stats), || {
            let first = first.take();
            let gate = gate.as_ref();
            async move {
                let (mut response, _slot, snapshot) = match first {
                    Some((response, slot)) => (response, slot, None),
                    None => {
                        let slot = self
                            .inner
                            .transport
                            .request_slot_in(gate)
                            .await
                            .map_err(AttemptError::Fatal)?;
                        let (response, snapshot) = self
                            .inner
                            .transport
                            .whole(&job.object, &HeaderMap::new())
                            .await?;
                        if response.status() != StatusCode::OK {
                            return Err(status_error(client, response, "GET").await);
                        }
                        (response, slot, snapshot)
                    }
                };
                let length = snapshot
                    .as_ref()
                    .map(GcsSnapshot::stored_size)
                    .or_else(|| header_u64(&response, CONTENT_LENGTH.as_str()));
                if let (Some(length), Some(total)) = (length, total)
                    && length != total
                {
                    return Err(AttemptError::fatal(eyre!(
                        "{} sent {length} bytes but its size is {total}",
                        response.url
                    )));
                }
                let expected = total.or(length);
                // a failed attempt's writes have all landed before the part is cut back
                part.quiesce().await;
                part.reset(expected)?;
                part.reserve_buffered(expected)?;
                let mut writer = part.writer(
                    0,
                    self.inner.config.write_buffer.get(),
                    Sink::Buffered,
                    ChunkHasher::new(None, snapshot.is_some()),
                );
                let streamed: Result<(), AttemptError> = async {
                    while let Some(data) = client.next_chunk(&mut response).await? {
                        if expected.is_some_and(|expected| {
                            writer.next_offset() + data.len() as u64 > expected
                        }) {
                            return Err(AttemptError::fatal(eyre!(
                                "{} sent more bytes than announced",
                                response.url
                            )));
                        }
                        self.count(stats, data.len());
                        writer.push(&data).await?;
                    }
                    Ok(())
                }
                .await;
                let received = writer.next_offset();
                let landed = writer.finish().await;
                streamed?;
                let hashes = landed?;
                if let Some(expected) = expected
                    && received != expected
                {
                    return Err(AttemptError::transient(format!(
                        "{} ended after {received} of {expected} bytes",
                        response.url
                    )));
                }
                if let Some(snapshot) = snapshot
                    && hashes.crc != Some(snapshot.crc32c())
                {
                    return Err(AttemptError::fatal(eyre!("GCS CRC32C mismatch")));
                }
                part.set_len(received)?;
                part.sync().await?;
                Ok(received)
            }
        })
        .await
    }

    fn count(&self, stats: &RunStats, bytes: usize) {
        stats.fetched.fetch_add(bytes as u64, Ordering::Relaxed);
        self.inner
            .bytes_total
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Why the resume state at hand cannot continue this download, if it cannot
    fn resume_mismatch(state: &ResumeState, segments: &[Segment]) -> Option<String> {
        if state.sources.len() != segments.len() {
            return Some(format!(
                "the partial download was made of {} sources, not {}",
                state.sources.len(),
                segments.len()
            ));
        }
        for (saved, segment) in state.sources.iter().zip(segments) {
            if saved.source_fingerprint != segment.object.url().fingerprint() {
                return Some(format!(
                    "the partial download came from another source, {}",
                    saved.source
                ));
            }
            if saved.size != segment.meta.total {
                return Some(format!(
                    "remote size is {} but the partial download expected {}",
                    segment.meta.total, saved.size
                ));
            }
            match (&segment.meta.version, &saved.version) {
                (SourceVersion::Http(current), SourceVersion::Http(old))
                    if current.same_version(old) => {}
                (SourceVersion::Gcs(_), SourceVersion::Gcs(_)) => {}
                (SourceVersion::Http(_), _) => {
                    return Some("the remote ETag/Last-Modified changed".to_string());
                }
                _ => return Some("the partial download has no GCS generation".into()),
            }
        }
        None
    }

    /// Hashes every finished chunk of a resumed download again from the part on disk, since a
    /// saved hash only says what arrived from the network, not what the part holds now. A
    /// chunk whose bytes no longer match its saved hash is marked unfinished so it is fetched
    /// again; one without a saved hash (a version 2 state) keeps its hash from disk, which the
    /// file's digest then judges. Returns how many chunks were marked unfinished
    async fn rehash_finished(
        &self,
        paths: &PartPaths,
        plan: &ChunkPlan,
        tree: Option<PartTree>,
        state: &mut ResumeState,
        flags: &mut [bool],
        hashes: &mut [Option<PartHash>],
    ) -> Result<u64> {
        let finished: Vec<u64> = (0..plan.count())
            .filter(|index| flags[*index as usize] && (tree.is_some() || plan.chunk(*index).gcs))
            .collect();
        if finished.is_empty() {
            return Ok(0);
        }
        let path = paths.part.clone();
        let plan = plan.clone();
        let drop_cache = self.inner.config.drop_page_cache;
        let on_disk = tokio::task::spawn_blocking(move || {
            hash_chunks_on_disk(&path, &plan, tree, &finished, drop_cache)
        })
        .await??;
        let mut changed = 0;
        for (index, digest) in on_disk {
            let slot = index as usize;
            let hash_changed = digest.hash.is_some_and(|hash| {
                state
                    .chunk_hashes
                    .get(&index)
                    .is_some_and(|saved| *saved != hash)
            });
            let crc_changed = digest.crc.is_some_and(|crc| {
                state
                    .chunk_crc32c
                    .get(&index)
                    .is_some_and(|saved| *saved != crc)
            });
            if hash_changed || crc_changed {
                flags[slot] = false;
                changed += 1;
            } else {
                hashes[slot] = digest.hash;
                if let Some(crc) = digest.crc {
                    state.chunk_crc32c.insert(index, crc);
                }
            }
        }
        Ok(changed)
    }

    /// Downloads every unfinished chunk of `segments` with work-stealing workers
    async fn download_ranges(
        &self,
        paths: &PartPaths,
        part: &Arc<PartFile>,
        segments: Vec<Segment>,
        verification: &Verification,
        lane: Option<&Arc<LaneShare>>,
        stats: &Arc<RunStats>,
    ) -> Result<RangeOutcome> {
        let source = segments[0].object.url().clone();
        // segment offsets were checked when the segments were laid out
        let total = segments
            .last()
            .map_or(0, |segment| segment.offset + segment.meta.total);
        let fresh_chunk = self.inner.config.chunk_size_for(total);

        let resumed = match ResumeState::load(&paths.state) {
            Some(state) => {
                let plan = ChunkPlan::new(&segments, state.chunk_size);
                match (Self::resume_mismatch(&state, &segments), plan) {
                    (None, Ok(plan)) => {
                        let flags = state.completed_flags(plan.count());
                        match flags.filter(|_| part.len().is_ok_and(|len| len == total)) {
                            Some(flags) => Some((state, plan, flags)),
                            _ => {
                                self.emit(FetchEvent::Restarting {
                                    source: source.clone(),
                                    reason: "the partial download does not match its state".into(),
                                });
                                None
                            }
                        }
                    }
                    (Some(reason), _) | (None, Err(reason)) => {
                        self.emit(FetchEvent::Restarting {
                            source: source.clone(),
                            reason,
                        });
                        None
                    }
                }
            }
            None => None,
        };

        let (mut state, plan, mut flags) = match resumed {
            Some(resumed) => resumed,
            None => {
                remove_if_exists(&paths.state)?;
                // sized first: a size no file can have fails here rather than in the plan
                part.reset(Some(total)).wrap_err_with(|| {
                    format!("sizing {} to {total} bytes", paths.part.display())
                })?;
                let plan = ChunkPlan::new(&segments, fresh_chunk)
                    .map_err(|reason| eyre!("{source} cannot be downloaded in chunks: {reason}"))?;
                let state = ResumeState::new(
                    segments.iter().map(Segment::record).collect(),
                    plan.chunk_size,
                );
                let count = plan.count() as usize;
                (state, plan, vec![false; count])
            }
        };
        // a BLAKE3 comes from the chunks' hashes when the chunks are the subtrees of the file's
        // tree; anything else reads the file back
        let tree = match verification.digest() {
            Some(ExpectedDigest::Blake3(_)) => plan.tree(),
            _ => None,
        };
        let mut hashes: Vec<Option<PartHash>> = vec![None; flags.len()];
        let has_gcs = segments
            .iter()
            .any(|s| matches!(s.meta.version, SourceVersion::Gcs(_)));
        if has_gcs {
            let current: Vec<_> = segments.iter().map(Segment::record).collect();
            for (index, chunk) in plan.chunks.iter().enumerate() {
                if chunk.gcs
                    && state.sources[chunk.segment].version != current[chunk.segment].version
                {
                    flags[index] = false;
                }
            }
            state.sources = current;
        }
        if tree.is_some() || has_gcs {
            if let Some(share) = lane
                && flags.iter().any(|done| *done)
            {
                // release startup connection reservation while reading finished chunks from disk
                share.set_starting(0);
            }
            let changed = self
                .rehash_finished(paths, &plan, tree, &mut state, &mut flags, &mut hashes)
                .await?;
            if changed > 0 {
                self.emit(FetchEvent::Restarting {
                    source: source.clone(),
                    reason: format!(
                        "{changed} of the finished chunks changed on disk since they were downloaded; fetching them again"
                    ),
                });
            }
        }
        let already = flags.iter().filter(|done| **done).count() as u64;
        if already > 0 {
            self.emit(FetchEvent::Resuming {
                source: source.clone(),
                completed_chunks: already,
                total_chunks: plan.count(),
            });
        }

        let has_gcs_crc = segments
            .iter()
            .any(|segment| matches!(segment.meta.version, SourceVersion::Gcs(_)));
        let checkpoint_reserve =
            checkpoint_storage_bound(&state, plan.count(), tree.is_some(), has_gcs_crc)?;
        // held on `part` across `part.unmap()` until `part` drops after all checkpoint writes end
        part.reserve_checkpoint(checkpoint_reserve)?;
        let reads_back = verification.digest().is_some() && tree.is_none();
        let sink = match (self.inner.config.write_mode, part.direct_align()) {
            (WriteMode::Direct, Some(align))
                if !reads_back
                    && align.get() <= self.inner.config.write_buffer.get() as u64
                    && plan.aligned_to(align.get()) =>
            {
                Sink::Direct(align)
            }
            (WriteMode::Mmap, _) => part.map_shared(total).unwrap_or(Sink::Buffered),
            _ => Sink::Buffered,
        };
        if matches!(sink, Sink::Buffered) {
            part.reserve_buffered(Some(total))?;
        }

        state
            .chunk_crc32c
            .retain(|index, _| flags.get(*index as usize) == Some(&true));
        state.set_completed(&flags);
        state.set_chunk_hashes(&flags, &hashes);
        {
            let state = state.clone();
            let path = paths.state.clone();
            // the save keeps the part locked, so a download dropped while it runs cannot let
            // another reset the part before this state lands
            let locked = part.clone();
            tokio::task::spawn_blocking(move || {
                let saved = state.save_atomic(&path);
                drop(locked);
                saved
            })
            .await??;
        }

        let pending: VecDeque<u64> = (0..plan.count())
            .filter(|index| !flags[*index as usize])
            .collect();
        let workers = pending.len().min(self.inner.config.concurrency.get());
        let (done_tx, done_rx) = mpsc::unbounded_channel();
        let checkpointer = tokio::spawn(checkpoint_loop(
            done_rx,
            plan.clone(),
            part.clone(),
            Checkpoint {
                state,
                flags,
                hashes,
                invalid: BTreeSet::new(),
            },
            paths.state.clone(),
            self.inner.config.checkpoint_interval,
        ));

        let mut demand_guards: Vec<Option<WorkerDemandGuard>> = match lane {
            Some(share) => share.enter_active(workers).into_iter().map(Some).collect(),
            None => (0..workers).map(|_| None).collect(),
        };
        let task = Arc::new(RangeTask {
            fetcher: self.clone(),
            segments,
            plan: plan.clone(),
            part: part.clone(),
            queue: Mutex::new(pending),
            done: done_tx,
            stats: stats.clone(),
            sink,
            tree,
            lane: lane.cloned().map(LaneGate::Share),
        });
        let mut set = JoinSet::new();
        for guard in demand_guards.drain(..) {
            set.spawn(task.clone().run(guard));
        }
        drop(task);
        let mut first_error = None;
        while let Some(joined) = set.join_next().await {
            let failure = match joined {
                Ok(Ok(())) => None,
                Ok(Err(err)) => Some(err),
                Err(err) if err.is_cancelled() => None,
                Err(err) => Some(eyre!("range worker panicked: {err}")),
            };
            if let Some(err) = failure
                && first_error.is_none()
            {
                first_error = Some(err);
                set.abort_all();
            }
        }
        // an aborted worker may have left writes on the blocking pool; they land before the
        // error goes up, so nothing writes into the part once this download has given up
        part.quiesce().await;
        // every mapped write has let the mapping go, so this unmaps before the file is checked,
        // renamed or removed
        part.unmap();
        // every sender is gone now, so the checkpointer records what finished and exits
        let checkpoint = checkpointer
            .await
            .map_err(|err| eyre!("checkpoint task failed: {err}"))?;
        if let Some(err) = first_error {
            return Err(err);
        }
        let mut checkpoint = checkpoint?;
        if let Err(invalid) = checkpoint.verify(&plan) {
            checkpoint.invalidate(&plan, invalid);
            persist(part, &mut checkpoint, &paths.state).await?;
            bail!("GCS CRC32C mismatch for source {}", invalid + 1);
        }
        let hashes = checkpoint.hashes;
        let digest = match tree {
            Some(tree) => {
                let hashes = hashes
                    .into_iter()
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| eyre!("a finished chunk of {source} has no hash"))?;
                Some(ExpectedDigest::Blake3(tree.finish(&hashes)?))
            }
            None => None,
        };
        Ok(RangeOutcome {
            chunks_total: plan.count(),
            chunks_resumed: already,
            digest,
        })
    }
}

impl RangeOutcome {
    /// A file written by one stream, or an empty one
    fn streamed() -> Self {
        Self {
            chunks_total: 0,
            chunks_resumed: 0,
            digest: None,
        }
    }
}

async fn create_parent(dest: &Path) -> Result<()> {
    if let Some(parent) = dest
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent)
            .await
            .wrap_err_with(|| format!("creating {}", parent.display()))?;
    }
    Ok(())
}

/// One chunk: a range of the file inside one segment
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PlannedChunk {
    gcs: bool,
    segment: usize,
    /// The file range
    range: ByteRange,
}

/// Chunks of at most `chunk_size` bytes over each segment in turn, in file order; a chunk never
/// spans two segments, so a segment's last chunk may be short
#[derive(Clone, Debug)]
struct ChunkPlan {
    total: u64,
    chunk_size: u64,
    chunks: Arc<[PlannedChunk]>,
}

/// The most chunks one download plans; past it the per-chunk records (plan, flags, hashes)
/// would take more memory than a download should, about 1 GiB
const MAX_CHUNKS: u64 = 1 << 24;

impl ChunkPlan {
    /// The chunks of `segments`, laid end to end, or why there can be none: a zero chunk size
    /// (a damaged state), or more than [`MAX_CHUNKS`]
    fn new(segments: &[Segment], chunk_size: u64) -> Result<Self, String> {
        if chunk_size == 0 {
            return Err("the saved chunk size is invalid".into());
        }
        let count: u64 = segments
            .iter()
            .map(|segment| segment.meta.total.div_ceil(chunk_size))
            .fold(0, u64::saturating_add);
        if count > MAX_CHUNKS {
            return Err(format!(
                "{count} chunks of {chunk_size} bytes is more than {MAX_CHUNKS}; use a larger chunk size"
            ));
        }
        let mut chunks = Vec::with_capacity(count as usize);
        for (index, segment) in segments.iter().enumerate() {
            let end = segment.offset + segment.meta.total;
            let mut start = segment.offset;
            while start < end {
                // bounded before adding, so a huge saved chunk size cannot overflow
                let last = start + chunk_size.min(end - start) - 1;
                chunks.push(PlannedChunk {
                    gcs: matches!(segment.meta.version, SourceVersion::Gcs(_)),
                    segment: index,
                    range: ByteRange::new(start, last).expect("a non-empty chunk"),
                });
                start = last + 1;
            }
        }
        Ok(Self {
            total: segments
                .last()
                .map_or(0, |segment| segment.offset + segment.meta.total),
            chunk_size,
            chunks: chunks.into(),
        })
    }

    fn count(&self) -> u64 {
        self.chunks.len() as u64
    }

    fn chunk(&self, index: u64) -> PlannedChunk {
        self.chunks[usize::try_from(index).expect("chunk index fits usize")]
    }

    /// The file's BLAKE3 tree, when every chunk is one of its subtrees: a power-of-two chunk
    /// size and every chunk but the last full, which holds when every segment but the last is
    /// a whole number of chunks
    fn tree(&self) -> Option<PartTree> {
        let tree = PartTree::new(self.total, self.chunk_size).ok()?;
        let uniform = tree.parts() == self.count()
            && self.chunks.iter().enumerate().all(|(index, chunk)| {
                chunk.range.start() == index as u64 * self.chunk_size
                    && (chunk.range.len() == self.chunk_size || index + 1 == self.chunks.len())
            });
        uniform.then_some(tree)
    }

    /// Whether every chunk starts on an `align` boundary and ends on one or at the file's end,
    /// so direct writes never meet an unaligned block but the last
    fn aligned_to(&self, align: u64) -> bool {
        self.chunks.iter().all(|chunk| {
            let end = chunk.range.end() + 1;
            chunk.range.start().is_multiple_of(align)
                && (end.is_multiple_of(align) || end == self.total)
        })
    }
}

struct RangeTask {
    fetcher: Fetcher,
    segments: Vec<Segment>,
    plan: ChunkPlan,
    part: Arc<PartFile>,
    queue: Mutex<VecDeque<u64>>,
    done: mpsc::UnboundedSender<ChunkEvent>,
    stats: Arc<RunStats>,
    sink: Sink,
    /// The file's BLAKE3 tree, when chunks are hashed as they arrive
    tree: Option<PartTree>,
    lane: Option<LaneGate>,
}

impl RangeTask {
    async fn run(self: Arc<Self>, mut demand: Option<WorkerDemandGuard>) -> Result<()> {
        loop {
            let next = self.queue.lock().expect("queue lock").pop_front();
            let Some(index) = next else {
                return Ok(());
            };
            let hash = self.download_chunk(index, demand.as_mut()).await?;
            // the checkpointer only goes away once every worker is done
            let _ = self.done.send(ChunkEvent::Complete(index, hash));
        }
    }

    async fn download_chunk(
        &self,
        index: u64,
        mut demand: Option<&mut WorkerDemandGuard>,
    ) -> Result<ChunkDigest> {
        let chunk = self.plan.chunk(index);
        let range = chunk.range;
        let segment = &self.segments[chunk.segment];
        let config = &self.fetcher.inner.config;
        let hasher = || ChunkHasher::new(self.tree.map(|tree| tree.part_hasher(index)), chunk.gcs);
        let mut writer = self.part.writer(
            range.start(),
            config.write_buffer.get(),
            self.sink,
            hasher(),
        );
        let mut retries = 0u32;
        let mut furthest = range.start();
        loop {
            if writer.next_offset() > range.end() {
                // every byte arrived but the body still failed (say a chunked reply cut before its
                // last chunk), which a truncated reply also looks like, so fetch the chunk again
                writer.rewind(range.start(), hasher()).await?;
            }
            let before = writer.next_offset();
            let remaining =
                ByteRange::new(before, range.end()).expect("a complete chunk was rewound above");
            let result = {
                let _slot = self
                    .fetcher
                    .inner
                    .transport
                    .request_slot_in(self.lane.as_ref())
                    .await?;
                let fetched = self
                    .fetch_range(chunk.segment, remaining, &mut writer)
                    .await;
                // the buffer goes to a write before the connection goes back
                let parked = writer.park().await;
                attempt_outcome(fetched, parked)
            };
            match result {
                Ok(()) => break,
                Err(AttemptError::Fatal(err)) => {
                    return Err(err.wrap_err(format!("chunk {index} ({range:?})")));
                }
                Err(AttemptError::Transient {
                    reason,
                    retry_after,
                }) => {
                    // an attempt that got further than any before starts the count again
                    if writer.next_offset() > furthest {
                        furthest = writer.next_offset();
                        retries = 0;
                    }
                    if retries >= config.retry.max_retries {
                        // a write that failed after its request did is the real cause
                        writer
                            .settle()
                            .await
                            .wrap_err_with(|| format!("writing chunk {index} ({range:?})"))?;
                        bail!(
                            "{reason} (chunk {index}, gave up after {} attempts without progress)",
                            retries + 1
                        );
                    }
                    retries += 1;
                    self.stats.retries.fetch_add(1, Ordering::Relaxed);
                    let delay = config.retry.delay(retries, retry_after);
                    self.fetcher.emit(FetchEvent::Retrying {
                        source: segment.object.url().clone(),
                        attempt: retries,
                        delay,
                        reason: format!(
                            "{reason} (resuming chunk {index} at byte {})",
                            writer.next_offset() - segment.offset
                        ),
                    });
                    if let Some(guard) = demand.as_deref_mut() {
                        guard.pause();
                    }
                    tokio::time::sleep(delay).await;
                    if let Some(guard) = demand.as_deref_mut() {
                        guard.resume();
                    }
                }
            }
        }
        Ok(ChunkDigest::finish(self.tree, writer.finish().await?))
    }

    /// Fetches the file range `range` of `segment`'s object
    async fn fetch_range(
        &self,
        segment_index: usize,
        range: ByteRange,
        writer: &mut ChunkWriter<'_>,
    ) -> Result<(), AttemptError> {
        let segment = &self.segments[segment_index];
        let invalidate = || {
            let _ = self.done.send(ChunkEvent::Invalid(segment_index));
        };
        let remote = ByteRange::new(range.start() - segment.offset, range.end() - segment.offset)
            .expect("a chunk lies inside its segment");
        let reply = self
            .fetcher
            .open_range(segment, remote, &invalidate)
            .await?;
        #[cfg(feature = "gcs-grpc")]
        let mut response = match reply {
            RangeReply::Http(response) => response,
            RangeReply::Grpc(grpc) => {
                let (SourceVersion::Gcs(snapshot), Some((_, selection))) =
                    (&segment.meta.version, segment.object.gcs())
                else {
                    unreachable!("only a GCS segment is read over gRPC");
                };
                return grpc
                    .read(
                        self.fetcher.transport().config().gcs_transport,
                        snapshot,
                        selection,
                        remote,
                        crate::gcs::grpc::Sink::File(writer, &|len| {
                            self.fetcher.count(&self.stats, len)
                        }),
                    )
                    .await
                    .inspect_err(|e| {
                        if e.invalidates_snapshot() {
                            invalidate();
                        }
                    })
                    .map_err(AttemptError::from);
            }
        };
        #[cfg(not(feature = "gcs-grpc"))]
        let RangeReply::Http(mut response) = reply;
        let client = self.fetcher.inner.transport.client();

        let mut received = 0u64;
        loop {
            match client.next_chunk(&mut response).await {
                Ok(Some(data)) => {
                    if received + data.len() as u64 > range.len() {
                        return Err(AttemptError::fatal(eyre!(
                            "{} sent more bytes than the range holds",
                            response.url
                        )));
                    }
                    received += data.len() as u64;
                    self.fetcher.count(&self.stats, data.len());
                    // bytes that arrived intact are kept, so a retry resumes after them
                    writer.push(&data).await?;
                }
                Ok(None) if received < range.len() => {
                    return Err(AttemptError::transient(format!(
                        "{} ended after {received} of {} bytes",
                        response.url,
                        range.len()
                    )));
                }
                Ok(None) => return Ok(()),
                Err(err) => return Err(err),
            }
        }
    }
}

/// A range request's reply: an HTTP `206` already checked against the range and the version
/// being assembled, ready for its body, or the Cloud Storage gRPC client that reads the range
enum RangeReply {
    Http(Response),
    #[cfg(feature = "gcs-grpc")]
    Grpc(crate::gcs::grpc::Client),
}

impl Fetcher {
    /// Requests the object range `remote` of `segment`, pinned to the version its probe found
    /// (`If-Match` on a strong `ETag`, or the GCS generation), and checks the reply's status,
    /// `Content-Range` and validators; `invalidate` runs when the reply shows the pinned GCS
    /// generation is gone or changed
    async fn open_range(
        &self,
        segment: &Segment,
        remote: ByteRange,
        invalidate: &(dyn Fn() + Sync),
    ) -> Result<RangeReply, AttemptError> {
        let client = self.inner.transport.client();
        let mut headers = HeaderMap::new();
        headers.insert(
            RANGE,
            HeaderValue::from_str(&remote.header_value())
                .map_err(|err| AttemptError::fatal(eyre!("{err}")))?,
        );
        let response = match &segment.meta.version {
            SourceVersion::Http(validator) => {
                if let Some(etag) = validator.strong_etag()
                    && let Ok(value) = HeaderValue::from_str(etag)
                {
                    headers.insert(IF_MATCH, value);
                }
                client.send(Method::GET, &segment.object, &headers).await?
            }
            SourceVersion::Gcs(snapshot) => {
                let gcs = self.transport().gcs(segment.object.auth()).await?;
                #[cfg(feature = "gcs-grpc")]
                if let Some(grpc) = gcs.grpc {
                    return Ok(RangeReply::Grpc(grpc));
                }
                let target = match segment.object.gcs() {
                    Some((_, GcsSelection::Pinned(_))) => {
                        GcsRequestTarget::PinnedGeneration(snapshot.generation())
                    }
                    _ => GcsRequestTarget::LiveGeneration(snapshot.generation()),
                };
                let response = gcs
                    .send(Method::GET, &segment.object, headers, target)
                    .await?;
                if matches!(
                    response.status(),
                    StatusCode::NOT_FOUND | StatusCode::PRECONDITION_FAILED
                ) {
                    invalidate();
                }
                response
            }
        };
        match response.status() {
            StatusCode::PARTIAL_CONTENT => {}
            StatusCode::PRECONDITION_FAILED => {
                return Err(AttemptError::fatal(eyre!(
                    "{} changed while downloading (version precondition failed); rerun to start over",
                    response.url
                )));
            }
            StatusCode::OK => {
                return Err(AttemptError::fatal(eyre!(
                    "{} ignored a Range request after advertising range support",
                    response.url
                )));
            }
            _ => return Err(status_error(client, response, "GET range").await),
        }
        let content_range = parse_content_range(&response)?;
        let wanted = ContentRange::Bytes {
            range: remote,
            total: segment.meta.total,
        };
        if content_range != wanted {
            return Err(AttemptError::fatal(eyre!(
                "{} answered {} with Content-Range {content_range:?}",
                response.url,
                remote.header_value()
            )));
        }
        match &segment.meta.version {
            SourceVersion::Http(validator) => check_validator(validator, &response)?,
            SourceVersion::Gcs(snapshot) => check_range(&response, snapshot, remote.len())
                .inspect_err(|_| invalidate())
                .map_err(AttemptError::Fatal)?,
        }
        Ok(RangeReply::Http(response))
    }
}

/// One range request's outcome: a failed write wins over whatever the network did, since a
/// retry resumes after the bytes that write held and would leave them unwritten
fn attempt_outcome(
    fetched: Result<(), AttemptError>,
    parked: io::Result<()>,
) -> Result<(), AttemptError> {
    match parked {
        Err(err) => Err(AttemptError::from(err)),
        Ok(()) => fetched,
    }
}

fn parse_content_range(response: &Response) -> Result<ContentRange, AttemptError> {
    let raw = response.header(CONTENT_RANGE.as_str()).ok_or_else(|| {
        AttemptError::fatal(eyre!(
            "{} sent {} without Content-Range",
            response.url,
            response.status()
        ))
    })?;
    raw.parse().map_err(AttemptError::Fatal)
}

/// What the checkpointer records: the state on disk, which chunks are done and their hashes
struct Checkpoint {
    state: ResumeState,
    flags: Vec<bool>,
    hashes: Vec<Option<PartHash>>,
    invalid: BTreeSet<usize>,
}

/// The most reader threads one resumed download hashes its finished chunks with: enough to
/// keep an NVMe queue busy, few enough that a bulk run resuming several files at once stays
/// within a few hundred MiB of read buffers
const MAX_REHASH_READERS: usize = 8;

/// The hash of each chunk in `indices` as the part file at `path` holds it now, read by up to
/// [`MAX_REHASH_READERS`] threads
fn hash_chunks_on_disk(
    path: &Path,
    plan: &ChunkPlan,
    tree: Option<PartTree>,
    indices: &[u64],
    drop_cache: bool,
) -> Result<Vec<(u64, ChunkDigest)>> {
    let file = File::open(path).wrap_err_with(|| format!("opening {}", path.display()))?;
    let block = usize::try_from(plan.chunk_size).map_or(HASH_BUFFER, |size| size.min(HASH_BUFFER));
    let hash_chunk = |index: u64, buffer: &mut [u8]| -> Result<ChunkDigest> {
        let range = plan.chunk(index).range;
        let mut hasher =
            ChunkHasher::new(tree.map(|t| t.part_hasher(index)), plan.chunk(index).gcs);
        let mut offset = range.start();
        while offset <= range.end() {
            let take = usize::try_from(range.end() - offset + 1)
                .map_or(buffer.len(), |left| left.min(buffer.len()));
            file.read_exact_at(&mut buffer[..take], offset)
                .wrap_err_with(|| format!("reading {} at byte {offset}", path.display()))?;
            hasher.update(&buffer[..take]);
            offset += take as u64;
        }
        if drop_cache {
            drop_page_cache(&file, range.start(), range.len());
        }
        Ok(ChunkDigest::finish(tree, hasher))
    };
    let readers = std::thread::available_parallelism()
        .map_or(1, NonZeroUsize::get)
        .min(MAX_REHASH_READERS)
        .min(indices.len());
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(readers);
        for reader in 0..readers {
            let hash_chunk = &hash_chunk;
            let handle = std::thread::Builder::new()
                .name("blob-beam-rehash".into())
                .spawn_scoped(scope, move || {
                    let mut buffer = vec![0u8; block];
                    indices
                        .iter()
                        .skip(reader)
                        .step_by(readers)
                        .map(|&index| Ok((index, hash_chunk(index, &mut buffer)?)))
                        .collect::<Result<Vec<_>>>()
                })
                .wrap_err("starting a thread to hash the partial download")?;
            handles.push(handle);
        }
        let mut hashes = Vec::with_capacity(indices.len());
        for handle in handles {
            let joined = handle
                .join()
                .map_err(|_| eyre!("hashing {} panicked", path.display()))?;
            hashes.extend(joined?);
        }
        Ok(hashes)
    })
}

enum ChunkEvent {
    Complete(u64, ChunkDigest),
    Invalid(usize),
}

impl Checkpoint {
    fn record(&mut self, plan: &ChunkPlan, event: ChunkEvent) {
        match event {
            ChunkEvent::Invalid(segment) => self.invalidate(plan, segment),
            ChunkEvent::Complete(index, digest) => {
                // another worker may finish after this segment lost its generation evidence
                if self.invalid.contains(&plan.chunk(index).segment) {
                    return;
                }
                self.flags[index as usize] = true;
                self.hashes[index as usize] = digest.hash;
                if let Some(crc) = digest.crc {
                    self.state.chunk_crc32c.insert(index, crc);
                }
            }
        }
    }

    fn invalidate(&mut self, plan: &ChunkPlan, segment: usize) {
        if !self.invalid.insert(segment) {
            return;
        }
        for (index, chunk) in plan.chunks.iter().enumerate() {
            if chunk.segment == segment {
                self.flags[index] = false;
                self.hashes[index] = None;
                self.state.chunk_crc32c.remove(&(index as u64));
            }
        }
    }

    fn verify(&self, plan: &ChunkPlan) -> Result<(), usize> {
        let mut crcs = vec![Crc32c::default(); self.state.sources.len()];
        for (index, chunk) in plan
            .chunks
            .iter()
            .enumerate()
            .filter(|(_, chunk)| chunk.gcs)
        {
            let span = self
                .state
                .chunk_crc32c
                .get(&(index as u64))
                .ok_or(chunk.segment)?;
            let crc = &mut crcs[chunk.segment];
            *crc = crc.combine(*span, chunk.range.len());
        }
        for (i, source) in self.state.sources.iter().enumerate() {
            if let SourceVersion::Gcs(record) = &source.version
                && crcs[i] != record.crc32c
            {
                return Err(i);
            }
        }
        Ok(())
    }
}

/// Syncs the part before each periodic checkpoint and again after the last worker stops
async fn checkpoint_loop(
    mut done: mpsc::UnboundedReceiver<ChunkEvent>,
    plan: ChunkPlan,
    part: Arc<PartFile>,
    mut checkpoint: Checkpoint,
    path: PathBuf,
    interval: Duration,
) -> Result<Checkpoint> {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut dirty = false;
    loop {
        tokio::select! {
            finished = done.recv() => match finished {
                Some(event) => {
                    checkpoint.record(&plan, event);
                    dirty = true;
                }
                None => break,
            },
            _ = ticker.tick() => {
                if dirty {
                    persist(&part, &mut checkpoint, &path).await?;
                    dirty = false;
                }
            }
        }
    }
    persist(&part, &mut checkpoint, &path).await?;
    Ok(checkpoint)
}

async fn persist(part: &Arc<PartFile>, checkpoint: &mut Checkpoint, path: &Path) -> Result<()> {
    part.sync().await.wrap_err("syncing the partial download")?;
    checkpoint.state.set_completed(&checkpoint.flags);
    checkpoint
        .state
        .set_chunk_hashes(&checkpoint.flags, &checkpoint.hashes);
    let snapshot = checkpoint.state.clone();
    let path = path.to_path_buf();
    // keep the part locked and its checkpoint reservation alive until `save_atomic` finishes even
    // if the download future is cancelled mid-save
    let locked = part.clone();
    tokio::task::spawn_blocking(move || {
        let saved = snapshot.save_atomic(&path);
        drop(locked);
        saved
    })
    .await?
    .wrap_err("writing resume state")?;
    Ok(())
}

/// Upper bound for two copies of `<dest>.blob-beam.state.json` (the existing file plus the
/// replacement temp file during `write_atomic`) on the same filesystem, measuring the actual
/// serialized sources and validators
fn checkpoint_storage_bound(
    state: &ResumeState,
    chunks: u64,
    has_blake3: bool,
    has_gcs_crc: bool,
) -> Result<u64> {
    let sources_bytes = serde_json::to_vec_pretty(&state.sources)
        .wrap_err("measuring resume state sources")?
        .len() as u64;
    let base = sources_bytes.saturating_add(64 * 1024);
    let per_chunk = 64u64 + if has_blake3 { 320 } else { 0 } + if has_gcs_crc { 64 } else { 0 };
    Ok(base
        .saturating_add(chunks.saturating_mul(per_chunk))
        .saturating_mul(2))
}

/// Removes a file, treating "already gone" as success
pub(crate) fn remove_if_exists(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).wrap_err_with(|| format!("removing {}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Blake3Hex;

    /// The BLAKE3 the plan's tree gives from each chunk hashed on its own
    fn plan_tree_hash(plan: &ChunkPlan, data: &[u8]) -> Option<Blake3Hex> {
        let tree = plan.tree()?;
        let hashes: Vec<PartHash> = plan
            .chunks
            .iter()
            .enumerate()
            .map(|(index, chunk)| {
                let mut hasher = tree.part_hasher(index as u64);
                hasher.update(&data[chunk.range.start() as usize..=chunk.range.end() as usize]);
                tree.close(&hasher)
            })
            .collect();
        tree.finish(&hashes).ok()
    }

    fn segments(sizes: &[u64]) -> Vec<Segment> {
        let mut offset = 0;
        sizes
            .iter()
            .map(|&total| {
                let segment = Segment {
                    object: RemoteObject::plain(RedactedUrl::parse("https://h/o").unwrap()),
                    meta: RemoteMeta {
                        total,
                        accepts_ranges: true,
                        version: SourceVersion::Http(Validator::default()),
                    },
                    offset,
                };
                offset += total;
                segment
            })
            .collect()
    }

    #[test]
    fn chunk_sizes_are_powers_of_two_and_scale_for_medium_files() {
        let config = FetchConfig::default();
        assert_eq!(config.chunk_size_for(0), 1);
        assert_eq!(config.chunk_size_for(3 << 20), 4 << 20);
        assert_eq!(config.chunk_size_for(4 << 20), 4 << 20);
        // 20 MiB over 16 workers: 1.25 MiB, floored at 2 MiB
        assert_eq!(config.chunk_size_for(20 << 20), 2 << 20);
        // 100 MiB over 16 workers: 6.25 MiB, rounded down to 4 MiB
        assert_eq!(config.chunk_size_for(100 << 20), 4 << 20);
        assert_eq!(config.chunk_size_for(128 << 20), 8 << 20);
        assert_eq!(config.chunk_size_for(1 << 30), 16 << 20);
        // no power of two holds a file past 2^63, so it takes the largest one
        let unlimited = FetchConfig {
            min_parallel_size: u64::MAX,
            ..FetchConfig::default()
        };
        assert_eq!(unlimited.chunk_size_for(5), 8);
        assert_eq!(unlimited.chunk_size_for((1 << 63) + 1), 1 << 63);
        // a chunk size off a power of two is rounded down to one
        let odd = FetchConfig {
            chunk_size: NonZeroU64::new(24 << 20).unwrap(),
            ..config
        };
        assert_eq!(odd.chunk_size_for(10 << 30), 16 << 20);
        for total in [1, 5_000, 7 << 20, 333 << 20, 5 << 30] {
            assert!(odd.chunk_size_for(total).is_power_of_two(), "{total}");
        }

        let plan = ChunkPlan::new(&segments(&[10]), 4).unwrap();
        assert_eq!(plan.count(), 3);
        assert_eq!(plan.chunk(2).range, ByteRange::new(8, 9).unwrap());
    }

    #[test]
    fn chunks_never_span_two_segments_and_merge_into_the_files_blake3() {
        let data: Vec<u8> = (0..20_000u32).map(|i| (i * 31 % 251) as u8).collect();
        // parts that are whole chunks: the chunks are the subtrees of the joined file's tree
        let plan = ChunkPlan::new(&segments(&[8192, 4096, 7712]), 2048).unwrap();
        assert_eq!(plan.count(), 10);
        assert_eq!(plan.chunk(4).segment, 1);
        assert_eq!(plan.chunk(4).range, ByteRange::new(8192, 10_239).unwrap());
        assert!(plan.aligned_to(2048) && !plan.aligned_to(4096));
        assert_eq!(plan_tree_hash(&plan, &data), Some(Blake3Hex::digest(&data)));

        // a part off the chunk size leaves a short chunk in the middle: no tree, and no direct
        // writes on an alignment it breaks
        let plan = ChunkPlan::new(&segments(&[5000, 15_000]), 2048).unwrap();
        assert_eq!(plan.chunk(2).range, ByteRange::new(4096, 4999).unwrap());
        assert_eq!(plan.chunk(3).range, ByteRange::new(5000, 7047).unwrap());
        assert!(plan.tree().is_none());
        assert!(!plan.aligned_to(512) && plan.aligned_to(8));

        // a chunk size that is no power of two (from an old resume state) has no tree either
        assert!(
            ChunkPlan::new(&segments(&[20_000]), 3000)
                .unwrap()
                .tree()
                .is_none()
        );
    }

    #[test]
    fn joined_chunks_cover_each_source_byte_once() {
        for a in 0..=6 {
            for b in 0..=6 {
                for size in [1, 2, 3, 4, u64::MAX] {
                    let sources = segments(&[0, a, 0, b, 0]);
                    let plan = ChunkPlan::new(&sources, size).unwrap();
                    let mut next = 0;
                    for chunk in plan.chunks.iter() {
                        let source = &sources[chunk.segment];
                        assert_eq!(chunk.range.start(), next);
                        assert!(chunk.range.len() <= size);
                        assert!(next >= source.offset);
                        assert!(chunk.range.end() < source.offset + source.meta.total);
                        next = chunk.range.end() + 1;
                    }
                    assert_eq!(next, a + b);
                    assert_eq!(plan.count(), a.div_ceil(size) + b.div_ceil(size));
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn periodic_checkpoint_excludes_invalid_segment_and_late_completions() {
        let dir = tempfile::tempdir().unwrap();
        let paths = PartPaths::for_dest(&dir.path().join("joined"));
        std::fs::write(&paths.part, b"ab\0d").unwrap();
        let part = Arc::new(PartFile::lock(&paths.part, BufferPool::new(4096), false).unwrap());
        let sources = segments(&[3, 1]);
        let mut plan = ChunkPlan::new(&sources, 1).unwrap();
        let mut records: Vec<_> = sources.iter().map(Segment::record).collect();
        records[0].version = SourceVersion::Gcs(crate::state::GcsRecord {
            generation: 7.try_into().unwrap(),
            crc32c: Crc32c::of(b"abc"),
        });
        for chunk in Arc::make_mut(&mut plan.chunks) {
            chunk.gcs = chunk.segment == 0;
        }
        let checkpoint = Checkpoint {
            state: ResumeState::new(records, 1),
            flags: vec![false; 4],
            hashes: vec![None; 4],
            invalid: BTreeSet::new(),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(checkpoint_loop(
            rx,
            plan,
            part,
            checkpoint,
            paths.state.clone(),
            Duration::from_secs(10),
        ));
        // let the interval consume its immediate tick while the channel is empty
        tokio::time::sleep(Duration::from_secs(1)).await;

        let complete = |index, crc| ChunkEvent::Complete(index, ChunkDigest { hash: None, crc });
        tx.send(complete(0, Some(Crc32c::of(b"a")))).unwrap();
        // chunk 2 failed while chunk 1 was still in flight
        tx.send(ChunkEvent::Invalid(0)).unwrap();
        tx.send(complete(1, Some(Crc32c::of(b"b")))).unwrap();
        tx.send(complete(3, None)).unwrap();

        // drain all queued events before the periodic tick fires
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!paths.state.exists());

        // a tick while the channel stays open can be the last save before a crash
        tokio::time::sleep(Duration::from_secs(10)).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !paths.state.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "periodic checkpoint did not save"
            );
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(5));
        }

        let saved = ResumeState::load(&paths.state).unwrap();
        assert_eq!(saved.completed, [[3, 3]]);
        assert!(saved.chunk_crc32c.is_empty());

        drop(tx);
        let final_checkpoint = task.await.unwrap().unwrap();
        assert_eq!(final_checkpoint.flags, [false, false, false, true]);
        assert!(final_checkpoint.state.chunk_crc32c.is_empty());
    }

    #[test]
    fn a_plan_refuses_more_chunks_than_it_can_hold_and_a_zero_chunk_size() {
        // a server claiming 2^62 bytes would need 2^46 chunks of 64 KiB
        assert!(ChunkPlan::new(&segments(&[1 << 62]), 64 << 10).is_err());
        // one chunk past the limit, counted across segments
        let half = MAX_CHUNKS / 2 * 4096;
        assert!(ChunkPlan::new(&segments(&[half, half + 1]), 4096).is_err());
        assert!(ChunkPlan::new(&segments(&[100]), 0).is_err());
        // a damaged state's huge chunk size still ends each chunk inside its segment
        let plan = ChunkPlan::new(&segments(&[3, 3]), u64::MAX - 1).unwrap();
        assert_eq!(plan.count(), 2);
        assert_eq!(plan.chunk(1).range, ByteRange::new(3, 5).unwrap());
    }

    #[test]
    fn a_failed_write_outranks_the_network_error_of_its_attempt() {
        let eio = || io::Error::from_raw_os_error(libc::EIO);
        // a retry would resume past the bytes the failed write held
        let outcome = attempt_outcome(Err(AttemptError::transient("reset")), Err(eio()));
        assert!(matches!(outcome, Err(AttemptError::Fatal(_))));
        let outcome = attempt_outcome(Ok(()), Err(eio()));
        assert!(matches!(outcome, Err(AttemptError::Fatal(_))));
        let outcome = attempt_outcome(Err(AttemptError::transient("reset")), Ok(()));
        assert!(matches!(outcome, Err(AttemptError::Transient { .. })));
        assert!(attempt_outcome(Ok(()), Ok(())).is_ok());
    }

    #[test]
    fn write_modes_parse_and_print() {
        for mode in [WriteMode::Direct, WriteMode::Buffered, WriteMode::Mmap] {
            assert_eq!(mode.to_string().parse::<WriteMode>().unwrap(), mode);
        }
        assert!("o_direct".parse::<WriteMode>().is_err());
    }

    #[test]
    fn checkpoint_storage_bound_covers_long_sources_validators_and_two_copies() {
        let long_path = "a".repeat(4096);
        let long_etag = format!("\"{}\"", "e".repeat(2048));
        let sources: Vec<SourceRecord> = (0..16)
            .map(|i| {
                let url =
                    RedactedUrl::parse(&format!("https://example.test/{i}/{long_path}")).unwrap();
                SourceRecord::new(
                    &url,
                    1 << 20,
                    Validator {
                        etag: Some(long_etag.clone()),
                        last_modified: Some("Wed, 21 Oct 2015 07:28:00 GMT".into()),
                    },
                )
            })
            .collect();
        let mut state = ResumeState::new(sources, 4096);
        let chunks = 64u64;
        // populate worst-case checkerboard runs, BLAKE3 hashes, and GCS CRCs
        let flags: Vec<bool> = (0..chunks).map(|i| i % 2 == 0).collect();
        let hash = PartHash::whole(b"chunk");
        let hashes: Vec<Option<PartHash>> = flags.iter().map(|&d| d.then_some(hash)).collect();
        state.set_completed(&flags);
        state.set_chunk_hashes(&flags, &hashes);
        for i in 0..chunks {
            state.chunk_crc32c.insert(i, Crc32c::of(b"test"));
        }
        let actual_two_copies = (serde_json::to_vec_pretty(&state).unwrap().len() as u64) * 2;
        let bound = checkpoint_storage_bound(&state, chunks, true, true).unwrap();
        assert!(
            bound >= actual_two_copies,
            "bound {bound} must cover two serialized state copies ({actual_two_copies})"
        );
    }
}

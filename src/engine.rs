//! The download engine: metadata probe, work-stealing range workers with mid-chunk resume,
//! crash-safe checkpoints, verification and atomic finalization

use std::collections::VecDeque;
use std::fmt;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use eyre::{Result, WrapErr, bail, eyre};
use http::header::{
    ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, ETAG, IF_MATCH, LAST_MODIFIED, RANGE,
};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::JoinSet;

use crate::client::{Response, status_error};
use crate::digest::digest_file_like;
use crate::retry::{AttemptError, GaveUp, RetryNotice, RetryPolicy, retry};
use crate::source::RemoteObject;
use crate::state::{ResumeState, Validator};
use crate::transport::{Transport, TransportConfig};
use crate::types::{ByteRange, ContentRange, ExpectedDigest, RedactedUrl, parse_decimal};
use crate::writer::PartFile;

/// The smallest chunk the auto-scaler picks for a medium file
pub const MIN_AUTO_CHUNK: u64 = 2 << 20;

/// Download engine settings; client-level settings (connection budget, stall timeout, HTTP/2)
/// live in [`TransportConfig`]
#[derive(Clone, Copy, Debug)]
pub struct FetchConfig {
    /// Range workers per file (64 by default: one S3 connection moves about 100 MB/s, so it
    /// takes about that many to fill a 25 Gbit/s link)
    pub concurrency: NonZeroUsize,
    /// The largest range one request covers
    pub chunk_size: NonZeroU64,
    /// Files at or below this size use one stream
    pub min_parallel_size: u64,
    /// Retry and backoff settings
    pub retry: RetryPolicy,
    /// Bytes coalesced per positional write
    pub write_buffer: NonZeroUsize,
    /// How often completed chunks are synced and recorded in the resume state
    pub checkpoint_interval: Duration,
    /// Drop downloaded bytes from the page cache once nothing reads them back
    pub drop_page_cache: bool,
}

impl Default for FetchConfig {
    fn default() -> Self {
        Self {
            concurrency: NonZeroUsize::new(64).expect("non-zero"),
            chunk_size: NonZeroU64::new(16 << 20).expect("non-zero"),
            min_parallel_size: 4 << 20,
            retry: RetryPolicy::default(),
            write_buffer: NonZeroUsize::new(2 << 20).expect("non-zero"),
            checkpoint_interval: Duration::from_secs(1),
            drop_page_cache: true,
        }
    }
}

impl FetchConfig {
    /// The chunk size for a file of `total` bytes: the whole file at or below
    /// `min_parallel_size`, else `chunk_size`, scaled down to
    /// `max(2 MiB, total / concurrency)` when fewer than `concurrency` full chunks would fit
    pub fn chunk_size_for(&self, total: u64) -> u64 {
        let chunk = self.chunk_size.get();
        if total <= self.min_parallel_size {
            return total.max(1);
        }
        let workers = self.concurrency.get() as u64;
        if total < workers.saturating_mul(chunk) {
            return total.div_ceil(workers).max(MIN_AUTO_CHUNK).min(chunk);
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
    /// No content hash (byte counts, ranges and validators are still enforced)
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
    /// The expected size, when known in advance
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
    /// The redacted source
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
struct RemoteMeta {
    total: u64,
    accepts_ranges: bool,
    validator: Validator,
}

impl RemoteMeta {
    /// Whether bytes from separate requests can be stitched together: ranges need a strong
    /// `ETag` (sent as `If-Match`) or a content digest to catch a version change between
    /// requests, so without either the file comes from one whole-body GET
    fn ranges_are_safe(&self, verification: &Verification) -> bool {
        self.accepts_ranges
            && (verification.digest().is_some() || self.validator.strong_etag().is_some())
    }
}

/// The probe's verdict
enum Probe {
    Known(RemoteMeta),
    /// The opening range request came back `206`: the object's size and validators, and the
    /// response still streaming its first bytes
    Opened {
        meta: RemoteMeta,
        first: Opened,
    },
    /// The server answered the range probe with the whole body (`200`); stream it as is
    Streaming {
        response: Response,
        permit: OwnedSemaphorePermit,
        total: Option<u64>,
    },
}

/// A `206` whose headers have been checked and whose body has not been read yet
struct Opened {
    response: Response,
    permit: OwnedSemaphorePermit,
    /// The bytes the body holds
    range: ByteRange,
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
    write_permits: Arc<Semaphore>,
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
        // two buffered writes per request in flight keep the network ahead of the disk
        let write_permits = transport.config().connections.get() * 2;
        Self {
            inner: Arc::new(Inner {
                transport,
                config,
                write_permits: Arc::new(Semaphore::new(write_permits)),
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

    fn emit(&self, event: FetchEvent) {
        (self.inner.events)(&event);
    }

    async fn connection(&self) -> Result<OwnedSemaphorePermit> {
        self.inner.transport.request_permit().await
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
    pub async fn fetch_bytes(&self, object: &RemoteObject, limit: usize) -> Result<Bytes> {
        let headers = HeaderMap::new();
        self.with_retries(&object.url, None, || {
            self.inner.transport.get_bytes(object, &headers, limit)
        })
        .await
    }

    /// Learns the object's size and validators: with `opening`, from a `GET` of its first
    /// `opening` bytes whose body becomes the start of chunk 0, so a fresh download spends no
    /// round trip on a `HEAD`; without, from a `HEAD`
    async fn probe(&self, object: &RemoteObject, opening: Option<u64>) -> Result<Probe> {
        self.with_retries(&object.url, None, || async move {
            match opening {
                Some(len) => self.open_once(object, len).await,
                None => self.probe_once(object).await,
            }
        })
        .await
    }

    async fn open_once(&self, object: &RemoteObject, len: u64) -> Result<Probe, AttemptError> {
        let client = self.inner.transport.client();
        let permit = self.connection().await.map_err(AttemptError::Fatal)?;
        let mut headers = HeaderMap::new();
        let wanted = ByteRange::new(0, len.max(1) - 1).expect("start <= end");
        headers.insert(
            RANGE,
            HeaderValue::from_str(&wanted.header_value()).expect("a range is a valid header"),
        );
        let response = client.send(Method::GET, object, &headers).await?;
        match response.status() {
            StatusCode::PARTIAL_CONTENT => {
                let ContentRange::Bytes { range, total } = parse_content_range(&response)? else {
                    return Err(AttemptError::fatal(eyre!(
                        "{} sent 206 without a byte range",
                        response.url
                    )));
                };
                // the store may only shorten the range to the object's end
                let expected = ByteRange::new(0, wanted.end().min(total - 1));
                if Some(range) != expected {
                    return Err(AttemptError::fatal(eyre!(
                        "{} answered {} with {range:?} of {total}",
                        response.url,
                        wanted.header_value()
                    )));
                }
                if header_u64(&response, CONTENT_LENGTH.as_str())
                    .is_some_and(|length| length != range.len())
                {
                    return Err(AttemptError::fatal(eyre!(
                        "{} sent a Content-Length that disagrees with its Content-Range",
                        response.url
                    )));
                }
                Ok(Probe::Opened {
                    meta: RemoteMeta {
                        total,
                        accepts_ranges: true,
                        validator: validator_of(&response),
                    },
                    first: Opened {
                        response,
                        permit,
                        range,
                    },
                })
            }
            StatusCode::RANGE_NOT_SATISFIABLE => match parse_content_range(&response) {
                Ok(ContentRange::Unsatisfied { total: 0 }) => Ok(Probe::Known(RemoteMeta {
                    total: 0,
                    accepts_ranges: true,
                    validator: validator_of(&response),
                })),
                // a 416 that does not say the object is empty leaves its size unknown, so ask
                // the way a resumable download does, on the connection this one frees
                _ => {
                    drop((response, permit));
                    self.probe_once(object).await
                }
            },
            StatusCode::OK => {
                let total = header_u64(&response, CONTENT_LENGTH.as_str());
                Ok(Probe::Streaming {
                    response,
                    permit,
                    total,
                })
            }
            _ => Err(status_error(client, response, "GET").await),
        }
    }

    async fn probe_once(&self, object: &RemoteObject) -> Result<Probe, AttemptError> {
        let client = self.inner.transport.client();
        let permit = self.connection().await.map_err(AttemptError::Fatal)?;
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
                        validator: validator_of(&head),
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
                    validator: validator_of(&response),
                }))
            }
            StatusCode::RANGE_NOT_SATISFIABLE => match parse_content_range(&response)? {
                ContentRange::Unsatisfied { total: 0 } => Ok(Probe::Known(RemoteMeta {
                    total: 0,
                    accepts_ranges: true,
                    validator: validator_of(&response),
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
                    permit,
                    total,
                })
            }
            _ => Err(status_error(client, response, "GET bytes=0-0").await),
        }
    }

    /// Downloads one file: probe, resume or start, verify, then rename into place
    pub async fn download(&self, job: &DownloadJob) -> Result<DownloadReport> {
        let started = Instant::now();
        let paths = PartPaths::for_dest(&job.dest);
        if let Some(parent) = job
            .dest
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            tokio::fs::create_dir_all(parent)
                .await
                .wrap_err_with(|| format!("creating {}", parent.display()))?;
        }
        let stats = Arc::new(RunStats::default());
        let present = |size: u64| DownloadReport {
            source: job.object.url.clone(),
            dest: job.dest.clone(),
            outcome: DownloadOutcome::AlreadyPresent,
            size,
            fetched_bytes: 0,
            elapsed_secs: started.elapsed().as_secs_f64(),
            chunks_total: 0,
            chunks_resumed: 0,
            retries: 0,
            verified: job.verification.digest().map(ToString::to_string),
        };

        // an existing destination only ever got there after a full download and check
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
                (Verification::None, Some(size)) if size == len => return Ok(present(len)),
                (Verification::None, Some(_)) => {}
                (Verification::None, None) => compare_remote_size = Some(len),
            }
        }

        // a fresh download opens with its first bytes; one that may resume asks with a HEAD,
        // since its first chunk may well be on disk already
        let opening = (!paths.state.exists()).then(|| {
            // never past the end of chunk 0, whatever the plan turns out to be (see
            // `FetchConfig::chunk_size_for`)
            MIN_AUTO_CHUNK.min(self.inner.config.chunk_size.get())
        });
        let probe = self.probe(&job.object, opening).await?;
        let remote_total = match &probe {
            Probe::Known(meta) | Probe::Opened { meta, .. } => Some(meta.total),
            Probe::Streaming { total, .. } => *total,
        };
        if let (Some(expected), Some(remote)) = (job.size, remote_total)
            && expected != remote
        {
            bail!(
                "{} is {remote} bytes but {expected} were expected",
                job.object.url
            );
        }
        if let (Some(local), Some(remote)) = (compare_remote_size, remote_total)
            && local == remote
        {
            return Ok(present(local));
        }

        // held until the file is renamed into place or the download gives up, and taken before
        // the resume state is read or the part is resized
        let part = Arc::new(PartFile::lock(
            &paths.part,
            self.inner.write_permits.clone(),
        )?);
        let (size, chunks_total, chunks_resumed) = match probe {
            Probe::Streaming {
                response,
                permit,
                total,
            } => {
                let size = self
                    .stream_whole(job, &paths, &part, Some((response, permit)), total, &stats)
                    .await?;
                (size, 0, 0)
            }
            Probe::Known(meta) if meta.total == 0 => {
                remove_if_exists(&paths.state)?;
                part.reset(Some(0))?;
                (0, 0, 0)
            }
            // one response holding the whole object needs no stitching, so no validator
            Probe::Opened { meta, first }
                if !meta.ranges_are_safe(&job.verification) && first.range.len() == meta.total =>
            {
                let first = Some((first.response, first.permit));
                let size = self
                    .stream_whole(job, &paths, &part, first, Some(meta.total), &stats)
                    .await?;
                (size, 0, 0)
            }
            Probe::Known(meta) if !meta.ranges_are_safe(&job.verification) => {
                let size = self
                    .stream_whole(job, &paths, &part, None, Some(meta.total), &stats)
                    .await?;
                (size, 0, 0)
            }
            Probe::Opened { meta, first } if !meta.ranges_are_safe(&job.verification) => {
                // the whole-body GET needs a connection, so the opening one must go first:
                // with a budget of one it would otherwise wait on itself forever
                drop(first);
                let size = self
                    .stream_whole(job, &paths, &part, None, Some(meta.total), &stats)
                    .await?;
                (size, 0, 0)
            }
            Probe::Known(meta) => {
                let (total_chunks, resumed) = self
                    .download_ranges(job, &paths, &part, &meta, &stats, None)
                    .await?;
                (meta.total, total_chunks, resumed)
            }
            Probe::Opened { meta, first } => {
                let (total_chunks, resumed) = self
                    .download_ranges(job, &paths, &part, &meta, &stats, Some(first))
                    .await?;
                (meta.total, total_chunks, resumed)
            }
        };
        if let Some(expected) = job.size
            && expected != size
        {
            bail!(
                "{} delivered {size} bytes but {expected} were expected",
                job.object.url
            );
        }

        self.finalize(job, &paths, part).await?;
        Ok(DownloadReport {
            source: job.object.url.clone(),
            dest: job.dest.clone(),
            outcome: DownloadOutcome::Downloaded,
            size,
            fetched_bytes: stats.fetched.load(Ordering::Relaxed),
            elapsed_secs: started.elapsed().as_secs_f64(),
            chunks_total,
            chunks_resumed,
            retries: stats.retries.load(Ordering::Relaxed),
            verified: job.verification.digest().map(ToString::to_string),
        })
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

    /// Checks the content, renames the part into place and removes the resume state, all under
    /// the part's lock, which goes once `part` is dropped
    async fn finalize(
        &self,
        job: &DownloadJob,
        paths: &PartPaths,
        part: Arc<PartFile>,
    ) -> Result<()> {
        if let Verification::Digest(expected) = &job.verification {
            let part = paths.part.clone();
            let expected = *expected;
            let drop_cache = self.inner.config.drop_page_cache;
            let actual =
                tokio::task::spawn_blocking(move || digest_file_like(&part, &expected, drop_cache))
                    .await??;
            if actual != expected {
                remove_if_exists(&paths.part)?;
                remove_if_exists(&paths.state)?;
                bail!(
                    "{} from {} does not match its {}: expected {expected}, got {actual}; the partial download was removed",
                    job.dest.display(),
                    job.object.url,
                    expected.algorithm()
                );
            }
        } else if self.inner.config.drop_page_cache {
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
        drop(part);
        Ok(())
    }

    /// Streams the whole body from offset 0 (no range support, no way to stitch ranges safely,
    /// or a `200` to the range probe); a failure restarts from the beginning
    async fn stream_whole(
        &self,
        job: &DownloadJob,
        paths: &PartPaths,
        part: &PartFile,
        mut first: Option<(Response, OwnedSemaphorePermit)>,
        total: Option<u64>,
        stats: &RunStats,
    ) -> Result<u64> {
        remove_if_exists(&paths.state)?;
        let client = self.inner.transport.client();
        self.with_retries(&job.object.url, Some(stats), || {
            let first = first.take();
            async move {
                let (mut response, _permit) = match first {
                    Some(pair) => pair,
                    None => {
                        let permit = self.connection().await.map_err(AttemptError::Fatal)?;
                        let response = client
                            .send(Method::GET, &job.object, &HeaderMap::new())
                            .await?;
                        if response.status() != StatusCode::OK {
                            return Err(status_error(client, response, "GET").await);
                        }
                        (response, permit)
                    }
                };
                let length = header_u64(&response, CONTENT_LENGTH.as_str());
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
                let mut writer = part.writer(0, self.inner.config.write_buffer.get());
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
                        writer.push(data).await?;
                    }
                    Ok(())
                }
                .await;
                let received = writer.next_offset();
                let landed = writer.finish().await;
                streamed?;
                landed?;
                if let Some(expected) = expected
                    && received != expected
                {
                    return Err(AttemptError::transient(format!(
                        "{} ended after {received} of {expected} bytes",
                        response.url
                    )));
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

    /// Downloads every unfinished chunk with work-stealing workers; returns (chunks, resumed)
    async fn download_ranges(
        &self,
        job: &DownloadJob,
        paths: &PartPaths,
        part: &Arc<PartFile>,
        meta: &RemoteMeta,
        stats: &Arc<RunStats>,
        first: Option<Opened>,
    ) -> Result<(u64, u64)> {
        let source = &job.object.url;
        let fresh_chunk = self.inner.config.chunk_size_for(meta.total);

        let resumed = match ResumeState::load(&paths.state) {
            Some(state) => {
                let plan = (state.chunk_size > 0).then_some(ChunkPlan {
                    total: meta.total,
                    chunk_size: state.chunk_size,
                });
                let reason = if state.source_fingerprint != source.fingerprint() {
                    Some(format!(
                        "the partial download came from another source, {}",
                        state.source
                    ))
                } else if state.total_size != meta.total {
                    Some(format!(
                        "remote size is {} but the partial download expected {}",
                        meta.total, state.total_size
                    ))
                } else if !meta.validator.same_version(&state.validator) {
                    Some("the remote ETag/Last-Modified changed".to_string())
                } else {
                    None
                };
                match (reason, plan) {
                    (None, Some(plan)) => {
                        let flags = state.completed_flags(plan.count());
                        match flags.filter(|_| part.len().is_ok_and(|len| len == meta.total)) {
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
                    (reason, _) => {
                        self.emit(FetchEvent::Restarting {
                            source: source.clone(),
                            reason: reason
                                .unwrap_or_else(|| "the saved chunk size is invalid".into()),
                        });
                        None
                    }
                }
            }
            None => None,
        };

        let (mut state, plan, flags) = match resumed {
            Some(resumed) => resumed,
            None => {
                remove_if_exists(&paths.state)?;
                let plan = ChunkPlan {
                    total: meta.total,
                    chunk_size: fresh_chunk,
                };
                part.reset(Some(meta.total))?;
                let state =
                    ResumeState::new(source, meta.total, plan.chunk_size, meta.validator.clone());
                (state, plan, vec![false; plan.count() as usize])
            }
        };
        let already = flags.iter().filter(|done| **done).count() as u64;
        // the opening response is the start of chunk 0, as long as chunk 0 is still to fetch
        // and holds all of it
        let first = first.filter(|first| {
            !flags[0] && first.range.start() == 0 && first.range.end() <= plan.range(0).end()
        });
        if already > 0 {
            self.emit(FetchEvent::Resuming {
                source: source.clone(),
                completed_chunks: already,
                total_chunks: plan.count(),
            });
        }
        state.set_completed(&flags);
        {
            let state = state.clone();
            let path = paths.state.clone();
            tokio::task::spawn_blocking(move || state.save_atomic(&path)).await??;
        }

        let pending: VecDeque<u64> = (0..plan.count())
            .filter(|index| !flags[*index as usize])
            .collect();
        let workers = pending.len().min(self.inner.config.concurrency.get());
        let (done_tx, done_rx) = mpsc::unbounded_channel();
        let checkpointer = tokio::spawn(checkpoint_loop(
            done_rx,
            part.clone(),
            state,
            flags,
            paths.state.clone(),
            self.inner.config.checkpoint_interval,
        ));

        let task = Arc::new(RangeTask {
            fetcher: self.clone(),
            object: job.object.clone(),
            plan,
            validator: meta.validator.clone(),
            part: part.clone(),
            queue: Mutex::new(pending),
            first: Mutex::new(first),
            done: done_tx,
            stats: stats.clone(),
            drop_cache: self.inner.config.drop_page_cache && job.verification.digest().is_none(),
        });
        let mut set = JoinSet::new();
        for _ in 0..workers {
            set.spawn(task.clone().run());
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
        // every sender is gone now, so the checkpointer records what finished and exits
        let checkpoint = checkpointer
            .await
            .map_err(|err| eyre!("checkpoint task failed: {err}"))?;
        if let Some(err) = first_error {
            return Err(err);
        }
        checkpoint?;
        Ok((plan.count(), already))
    }
}

/// Fixed-size chunks over `[0, total)`
#[derive(Clone, Copy, Debug)]
struct ChunkPlan {
    total: u64,
    chunk_size: u64,
}

impl ChunkPlan {
    fn count(&self) -> u64 {
        self.total.div_ceil(self.chunk_size)
    }

    fn range(&self, index: u64) -> ByteRange {
        let start = index * self.chunk_size;
        let end = (start + self.chunk_size).min(self.total) - 1;
        ByteRange::new(start, end).expect("chunk index inside the plan")
    }
}

struct RangeTask {
    fetcher: Fetcher,
    object: RemoteObject,
    plan: ChunkPlan,
    validator: Validator,
    part: Arc<PartFile>,
    queue: Mutex<VecDeque<u64>>,
    /// The probe's response with the first bytes of chunk 0, until chunk 0 takes it
    first: Mutex<Option<Opened>>,
    done: mpsc::UnboundedSender<u64>,
    stats: Arc<RunStats>,
    drop_cache: bool,
}

impl RangeTask {
    async fn run(self: Arc<Self>) -> Result<()> {
        loop {
            let next = self.queue.lock().expect("queue lock").pop_front();
            let Some(index) = next else {
                return Ok(());
            };
            self.download_chunk(index).await?;
            // the checkpointer only goes away once every worker is done
            let _ = self.done.send(index);
        }
    }

    async fn download_chunk(&self, index: u64) -> Result<()> {
        let range = self.plan.range(index);
        let config = &self.fetcher.inner.config;
        let mut writer = self.part.writer(range.start(), config.write_buffer.get());
        let mut retries = 0u32;
        let mut furthest = range.start();
        loop {
            if writer.next_offset() > range.end() {
                // every byte arrived but the body still failed (say a chunked reply cut before its
                // last chunk), which a truncated reply also looks like, so fetch the chunk again
                writer.rewind(range.start()).await?;
            }
            let before = writer.next_offset();
            let remaining =
                ByteRange::new(before, range.end()).expect("a complete chunk was rewound above");
            let opened = if index == 0 {
                self.first.lock().expect("first lock").take()
            } else {
                None
            };
            let result = match opened {
                Some(Opened {
                    response,
                    permit: _permit,
                    range: opened,
                }) if opened.start() == before => {
                    self.read_range(response, opened, &mut writer).await
                }
                _ => {
                    let _permit = self.fetcher.connection().await?;
                    self.fetch_range(remaining, &mut writer).await
                }
            };
            match result {
                Ok(()) if writer.next_offset() > range.end() => break,
                // the opening response held only the start of the chunk
                Ok(()) => {}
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
                        bail!(
                            "{reason} (chunk {index}, gave up after {} attempts without progress)",
                            retries + 1
                        );
                    }
                    retries += 1;
                    self.stats.retries.fetch_add(1, Ordering::Relaxed);
                    let delay = config.retry.delay(retries, retry_after);
                    self.fetcher.emit(FetchEvent::Retrying {
                        source: self.object.url.clone(),
                        attempt: retries,
                        delay,
                        reason: format!(
                            "{reason} (resuming chunk {index} at byte {})",
                            writer.next_offset()
                        ),
                    });
                    tokio::time::sleep(delay).await;
                }
            }
        }
        writer.finish().await?;
        if self.drop_cache {
            self.part.drop_cache(range.start(), range.len());
        }
        Ok(())
    }

    async fn fetch_range(
        &self,
        range: ByteRange,
        writer: &mut crate::writer::ChunkWriter<'_>,
    ) -> Result<(), AttemptError> {
        let client = self.fetcher.inner.transport.client();
        let mut headers = HeaderMap::new();
        headers.insert(
            RANGE,
            HeaderValue::from_str(&range.header_value())
                .map_err(|err| AttemptError::fatal(eyre!("{err}")))?,
        );
        if let Some(etag) = self.validator.strong_etag()
            && let Ok(value) = HeaderValue::from_str(etag)
        {
            headers.insert(IF_MATCH, value);
        }
        let response = client.send(Method::GET, &self.object, &headers).await?;
        match response.status() {
            StatusCode::PARTIAL_CONTENT => {}
            StatusCode::PRECONDITION_FAILED => {
                return Err(AttemptError::fatal(eyre!(
                    "{} changed while downloading (If-Match failed); rerun to start over",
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
            range,
            total: self.plan.total,
        };
        if content_range != wanted {
            return Err(AttemptError::fatal(eyre!(
                "{} answered {} with Content-Range {content_range:?}",
                response.url,
                range.header_value()
            )));
        }
        check_validator(&self.validator, &response)?;
        self.read_range(response, range, writer).await
    }

    /// Streams the body of a checked `206` for `range` into `writer`
    async fn read_range(
        &self,
        mut response: Response,
        range: ByteRange,
        writer: &mut crate::writer::ChunkWriter<'_>,
    ) -> Result<(), AttemptError> {
        let client = self.fetcher.inner.transport.client();
        let mut received = 0u64;
        let outcome = loop {
            match client.next_chunk(&mut response).await {
                Ok(Some(data)) => {
                    if received + data.len() as u64 > range.len() {
                        break Err(AttemptError::fatal(eyre!(
                            "{} sent more bytes than the range holds",
                            response.url
                        )));
                    }
                    received += data.len() as u64;
                    self.fetcher.count(&self.stats, data.len());
                    writer.push(data).await?;
                }
                Ok(None) if received < range.len() => {
                    break Err(AttemptError::transient(format!(
                        "{} ended after {received} of {} bytes",
                        response.url,
                        range.len()
                    )));
                }
                Ok(None) => break Ok(()),
                Err(err) => break Err(err),
            }
        };
        // bytes that arrived intact are kept, so a retry resumes after them
        writer.flush().await?;
        outcome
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

/// Records finished chunks: every `interval`, syncs the `.part` data and then atomically rewrites
/// the state, so the state never lists a chunk whose bytes might not be on disk; a final
/// checkpoint runs once every worker has stopped
async fn checkpoint_loop(
    mut done: mpsc::UnboundedReceiver<u64>,
    part: Arc<PartFile>,
    mut state: ResumeState,
    mut flags: Vec<bool>,
    path: PathBuf,
    interval: Duration,
) -> Result<()> {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut dirty = false;
    loop {
        tokio::select! {
            index = done.recv() => match index {
                Some(index) => {
                    flags[index as usize] = true;
                    dirty = true;
                }
                None => break,
            },
            _ = ticker.tick() => {
                if dirty {
                    persist(&part, &mut state, &flags, &path).await?;
                    dirty = false;
                }
            }
        }
    }
    persist(&part, &mut state, &flags, &path).await
}

async fn persist(
    part: &PartFile,
    state: &mut ResumeState,
    flags: &[bool],
    path: &Path,
) -> Result<()> {
    part.sync().await.wrap_err("syncing the partial download")?;
    state.set_completed(flags);
    let snapshot = state.clone();
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || snapshot.save_atomic(&path))
        .await?
        .wrap_err("writing resume state")?;
    Ok(())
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

    #[test]
    fn chunk_sizes_scale_for_medium_files() {
        let config = FetchConfig::default();
        assert_eq!(config.chunk_size_for(0), 1);
        assert_eq!(config.chunk_size_for(4 << 20), 4 << 20);
        // 20 MiB over 64 workers: ceil = 320 KiB, floored at 2 MiB
        assert_eq!(config.chunk_size_for(20 << 20), 2 << 20);
        // 512 MiB over 64 workers: 8 MiB chunks
        assert_eq!(config.chunk_size_for(512 << 20), 8 << 20);
        assert_eq!(config.chunk_size_for(1 << 30), 16 << 20);
        let plan = ChunkPlan {
            total: 10,
            chunk_size: 4,
        };
        assert_eq!(plan.count(), 3);
        assert_eq!(plan.range(2), ByteRange::new(8, 9).unwrap());
    }
}

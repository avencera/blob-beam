//! Parallel ranged downloads into caller-owned memory instead of a file
//!
//! [`Fetcher::download_to_sink`] runs the same probe, version pinning (a strong `ETag` sent as
//! `If-Match`, or a GCS generation), chunk plan, work-stealing range workers, mid-chunk
//! retries and request budget as [`Fetcher::download`], but hands each network buffer to a
//! [`RangeSink`] at its object offset rather than writing a `.part` file. Nothing touches the
//! file system: there is no resume state, so a failed download starts over when it is run
//! again.
//!
//! A BLAKE3 is computed from each range's subtree hash as its bytes arrive (batched onto the
//! blocking pool, so range workers never hash on a runtime thread), and a GCS object's
//! CRC32C is computed inline per range and combined into the whole object's checksum, which
//! must match the stored one before the download returns `Ok`

use std::collections::VecDeque;
use std::future::Future;
use std::io;
#[cfg(feature = "gcs-grpc")]
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Instant;

use blake3::Hasher;
use bytes::{Bytes, BytesMut};
use eyre::{Result, bail, eyre};
use http::header::CONTENT_LENGTH;
use http::{HeaderMap, StatusCode};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use super::{
    ChunkDigest, ChunkPlan, FetchEvent, Fetcher, Probe, RangeReply, RemoteMeta, RunStats, Segment,
    Verification, header_u64,
};
use crate::checksum::Crc32c;
use crate::client::{Response, status_error};
use crate::digest::PartTree;
use crate::gcs::GcsSnapshot;
use crate::retry::AttemptError;
use crate::source::RemoteObject;
use crate::state::SourceVersion;
use crate::transport::RequestSlot;
use crate::types::{Blake3Hex, ByteRange, ExpectedDigest, RedactedUrl};

/// The length of the object a [`RangeSink`] is about to receive
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectLen {
    /// Exactly this many bytes: every ranged download, and every whole-body download whose
    /// length the server announced or the GCS object records
    Known(u64),
    /// A whole body streamed without an announced length (say, chunked transfer encoding
    /// from a server without range support); its writes arrive in order from offset 0, and
    /// [`SinkReport::size`] gives the length once the download succeeds
    Unknown,
}

impl From<Option<u64>> for ObjectLen {
    fn from(len: Option<u64>) -> Self {
        len.map_or(Self::Unknown, Self::Known)
    }
}

/// Positional output for [`Fetcher::download_to_sink`]: where a download's bytes go instead
/// of a file
///
/// - [`RangeSink::prepare`] is called before any byte is written, once the object's length is
///   known (or known to be unknown), so a sink can allocate exactly that much (pinned host
///   memory, device memory) or refuse an object that is too large by returning an error. A
///   whole-body download that fails part way starts again from offset 0 and calls `prepare`
///   again first; everything written before that call is stale
/// - [`RangeSink::write_at`] is called concurrently from every range worker of a download as
///   network buffers arrive, each with the object offset of its first byte. A worker waits for
///   each write before it reads more from the network, so a slow sink slows the download
///   instead of buffering without bound
///
/// Writes are idempotent positional writes, like `pwrite`: a range whose body fails after
/// every byte arrived is fetched again from its start, so the same offsets can be written
/// more than once with the same bytes. Nothing written can be trusted until
/// [`Fetcher::download_to_sink`] returns `Ok`, which is only after the BLAKE3 or GCS CRC32C
/// check (and every length and version check) passed. When a download fails or its future is
/// dropped, its workers stop at their next await, so a `write_at` future may be dropped before
/// it completes; no call is made after `download_to_sink` returns. An error from either method
/// fails the download without a retry
///
/// The methods return `impl Future + Send`, so an implementation can be written with
/// `async fn`; the trait itself adds no boxing per write
pub trait RangeSink: Send + Sync {
    /// Gets ready for an object of `len` bytes
    fn prepare(&self, len: ObjectLen) -> impl Future<Output = io::Result<()>> + Send;

    /// Stores `data` at object offset `offset`
    fn write_at(&self, offset: u64, data: Bytes) -> impl Future<Output = io::Result<()>> + Send;
}

/// How a [`SinkJob`] checks its bytes; a SHA-256 has no place here, since it needs the bytes
/// in order and a sink's bytes cannot be read back
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SinkVerification {
    /// No user digest (lengths, the HTTP version and a GCS object's generation and CRC32C are
    /// still checked)
    None,
    /// Require this BLAKE3, computed from each range's subtree hash as its bytes arrive
    Blake3(Blake3Hex),
}

impl SinkVerification {
    /// The same check as a file download's [`Verification`], which decides whether ranges
    /// are safe to stitch together
    fn as_verification(self) -> Verification {
        match self {
            Self::None => Verification::None,
            Self::Blake3(digest) => Verification::Digest(ExpectedDigest::Blake3(digest)),
        }
    }
}

impl TryFrom<Verification> for SinkVerification {
    type Error = eyre::Report;

    /// The sink form of a file download's check; a SHA-256 is refused
    fn try_from(verification: Verification) -> Result<Self> {
        match verification {
            Verification::None => Ok(Self::None),
            Verification::Digest(ExpectedDigest::Blake3(digest)) => Ok(Self::Blake3(digest)),
            Verification::Digest(ExpectedDigest::Sha256(_)) => bail!(
                "a SHA-256 needs the bytes in order and cannot be checked on a download into \
                 a sink; use a BLAKE3"
            ),
        }
    }
}

/// One object to download into a [`RangeSink`]
#[derive(Clone, Debug)]
pub struct SinkJob {
    /// Where from
    pub object: RemoteObject,
    /// The content check
    pub verification: SinkVerification,
    /// The expected size, when known in advance; a known size at or below
    /// [`super::FetchConfig::min_parallel_size`] is fetched with one `GET` and no probe, and a
    /// different known remote size fails the download before any byte is written (for a response
    /// without a length, extra bytes fail as they arrive and a short body fails once it ends)
    pub size: Option<u64>,
}

/// The summary of one [`Fetcher::download_to_sink`]
#[derive(Clone, Debug)]
pub struct SinkReport {
    /// The redacted source
    pub source: RedactedUrl,
    /// The object's size: every byte offset below it was written
    pub size: u64,
    /// Bytes fetched over the network, retried ranges included
    pub fetched_bytes: u64,
    /// Wall time in seconds
    pub elapsed_secs: f64,
    /// Ranges in the plan (0 for a single whole-body stream)
    pub chunks_total: u64,
    /// Transient failures retried
    pub retries: u64,
    /// The BLAKE3 the bytes matched, when the job asked for one
    pub verified: Option<Blake3Hex>,
    /// The Cloud Storage generation whose size and CRC32C the bytes matched
    pub gcs: Option<GcsSnapshot>,
}

impl SinkReport {
    /// Fetched megabytes (10^6) per second
    pub fn mb_per_sec(&self) -> f64 {
        if self.elapsed_secs > 0.0 {
            self.fetched_bytes as f64 / 1e6 / self.elapsed_secs
        } else {
            0.0
        }
    }
}

/// What arrived in the sink and what it hashed to
struct Arrived {
    size: u64,
    chunks: u64,
    blake3: Option<Blake3Hex>,
    gcs: Option<GcsSnapshot>,
}

impl Fetcher {
    /// Downloads one object into `sink` with the same probe, version pinning, parallel
    /// ranges, retries, request budget and integrity checks as [`Fetcher::download`], without
    /// touching the file system
    ///
    /// Returns `Ok` only once every byte has been written to `sink` and the BLAKE3 (if asked)
    /// and a GCS object's stored CRC32C match. Any number of these downloads, and file
    /// downloads, can run at once on one fetcher (or on fetchers sharing one
    /// [`crate::Transport`]); their requests share its connection budget. The sink is held in an
    /// [`Arc`] because range workers run as separate runtime tasks
    ///
    /// ```no_run
    /// use std::sync::Arc;
    ///
    /// use blob_beam::engine::{BytesSink, SinkJob, SinkVerification};
    /// use blob_beam::{FetchConfig, Fetcher, ObjectSource, SourceResolver};
    ///
    /// # async fn example() -> eyre::Result<()> {
    /// let fetcher = Fetcher::new(FetchConfig::default(), blob_beam::engine::silent())?;
    /// let source: ObjectSource = "gs://my-bucket/model/shard-00001.safetensors".parse()?;
    /// let job = SinkJob {
    ///     object: SourceResolver::default().resolve(&source)?,
    ///     verification: SinkVerification::Blake3("<64 hex>".parse()?),
    ///     size: None,
    /// };
    /// // refuses anything over 8 GiB before a byte is fetched
    /// let sink = Arc::new(BytesSink::new(8 << 30));
    /// let report = fetcher.download_to_sink(&job, sink.clone()).await?;
    /// let bytes = sink.take();
    /// assert_eq!(bytes.len() as u64, report.size);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn download_to_sink<S: RangeSink + 'static>(
        &self,
        job: &SinkJob,
        sink: Arc<S>,
    ) -> Result<SinkReport> {
        let started = Instant::now();
        let stats = Arc::new(RunStats::default());
        let source = job.object.url();
        // a small object of known size is one GET: no probe and no ranges
        let probe = match job.size {
            Some(size) if size <= self.inner.config.min_parallel_size => {
                if job.object.gcs().is_some() && self.transport().config().gcs_transport.grpc() {
                    Some(self.probe(&job.object, None).await?)
                } else {
                    None
                }
            }
            _ => Some(self.probe(&job.object, None).await?),
        };
        let remote_total = match &probe {
            None => job.size,
            Some(Probe::Known(meta)) => Some(meta.total),
            Some(Probe::Streaming { total, .. }) => *total,
        };
        if let (Some(expected), Some(remote)) = (job.size, remote_total)
            && expected != remote
        {
            bail!("{source} is {remote} bytes but {expected} were expected");
        }

        let arrived = match probe {
            None => self.sink_whole(job, &*sink, None, job.size, &stats).await?,
            Some(Probe::Streaming {
                response,
                slot,
                total,
            }) => {
                self.sink_whole(
                    job,
                    &*sink,
                    Some((response, slot)),
                    total.or(job.size),
                    &stats,
                )
                .await?
            }
            Some(Probe::Known(meta)) if meta.total == 0 => sink_empty(job, meta, &*sink).await?,
            Some(Probe::Known(meta))
                if !meta.ranges_are_safe(&job.verification.as_verification()) =>
            {
                self.sink_whole(job, &*sink, None, Some(meta.total), &stats)
                    .await?
            }
            Some(Probe::Known(meta)) => self.sink_ranges(job, meta, sink, &stats).await?,
        };
        if let Some(expected) = job.size
            && expected != arrived.size
        {
            bail!(
                "{source} delivered {} bytes but {expected} were expected",
                arrived.size
            );
        }
        if let SinkVerification::Blake3(expected) = job.verification {
            let actual = arrived
                .blake3
                .ok_or_else(|| eyre!("{source} arrived without its BLAKE3 being computed"))?;
            if actual != expected {
                bail!("{source} does not match its blake3: expected {expected}, got {actual}");
            }
        }
        Ok(SinkReport {
            source: source.clone(),
            size: arrived.size,
            fetched_bytes: stats.fetched.load(Ordering::Relaxed),
            elapsed_secs: started.elapsed().as_secs_f64(),
            chunks_total: arrived.chunks,
            retries: stats.retries.load(Ordering::Relaxed),
            // only computed when the job asked for a BLAKE3, which matched above
            verified: arrived.blake3,
            gcs: arrived.gcs,
        })
    }

    /// Streams the whole body into `sink` from offset 0 (a small object of known size, no
    /// range support, no way to stitch ranges safely, or a `200` to the range probe); a
    /// failure prepares the sink again and restarts from the beginning
    async fn sink_whole<S: RangeSink>(
        &self,
        job: &SinkJob,
        sink: &S,
        mut first: Option<(Response, RequestSlot)>,
        total: Option<u64>,
        stats: &RunStats,
    ) -> Result<Arrived> {
        let client = self.inner.transport.client();
        let blake3 = matches!(job.verification, SinkVerification::Blake3(_));
        self.with_retries(job.object.url(), Some(stats), || {
            let first = first.take();
            async move {
                let (mut response, _slot, snapshot) = match first {
                    Some((response, slot)) => (response, slot, None),
                    None => {
                        let slot = self
                            .inner
                            .transport
                            .request_slot_in(None)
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
                prepare(sink, ObjectLen::from(expected), &response.url)
                    .await
                    .map_err(AttemptError::Fatal)?;
                let mut out = SinkCursor {
                    sink,
                    fetcher: self,
                    stats,
                    next: 0,
                    crc: snapshot.is_some().then(Crc32c::default),
                    blake3: blake3.then(|| HashLane::new(Hasher::new())),
                };
                while let Some(data) = client.next_chunk(&mut response).await? {
                    if expected.is_some_and(|expected| out.next + data.len() as u64 > expected) {
                        return Err(AttemptError::fatal(eyre!(
                            "{} sent more bytes than announced",
                            response.url
                        )));
                    }
                    out.push(data).await?;
                }
                let received = out.next;
                if let Some(expected) = expected
                    && received != expected
                {
                    return Err(AttemptError::transient(format!(
                        "{} ended after {received} of {expected} bytes",
                        response.url
                    )));
                }
                let (crc, hasher) = out.finish().await?;
                if let Some(snapshot) = &snapshot
                    && crc != Some(snapshot.crc32c())
                {
                    return Err(AttemptError::fatal(eyre!("GCS CRC32C mismatch")));
                }
                Ok(Arrived {
                    size: received,
                    chunks: 0,
                    blake3: hasher
                        .map(|hasher| Blake3Hex::from_bytes(*hasher.finalize().as_bytes())),
                    gcs: snapshot,
                })
            }
        })
        .await
    }

    /// Fetches every range of a probed object into `sink` with work-stealing workers
    async fn sink_ranges<S: RangeSink + 'static>(
        &self,
        job: &SinkJob,
        meta: RemoteMeta,
        sink: Arc<S>,
        stats: &Arc<RunStats>,
    ) -> Result<Arrived> {
        let source = job.object.url();
        let total = meta.total;
        // a power of two of at least one BLAKE3 chunk, so every range is a subtree of the
        // object's tree even when the whole object is one small range
        let chunk_size = self
            .inner
            .config
            .chunk_size_for(total)
            .max(blake3::CHUNK_LEN as u64);
        let gcs = match &meta.version {
            SourceVersion::Gcs(snapshot) => Some(snapshot.clone()),
            SourceVersion::Http(_) => None,
        };
        let segment = Segment {
            object: job.object.clone(),
            meta,
            offset: 0,
        };
        let plan = ChunkPlan::new(std::slice::from_ref(&segment), chunk_size)
            .map_err(|reason| eyre!("{source} cannot be downloaded in chunks: {reason}"))?;
        let tree = match job.verification {
            SinkVerification::Blake3(_) => Some(plan.tree().ok_or_else(|| {
                eyre!("{source}'s ranges of {chunk_size} bytes are not BLAKE3 subtrees")
            })?),
            SinkVerification::None => None,
        };
        prepare(&*sink, ObjectLen::Known(total), source).await?;

        let workers = plan.chunks.len().min(self.inner.config.concurrency.get());
        let task = Arc::new(SinkTask {
            fetcher: self.clone(),
            segment,
            plan: plan.clone(),
            queue: Mutex::new((0..plan.count()).collect()),
            stats: stats.clone(),
            tree,
            sink,
        });
        let mut set = JoinSet::new();
        for _ in 0..workers {
            set.spawn(task.clone().run());
        }
        drop(task);
        let mut digests: Vec<Option<ChunkDigest>> = vec![None; plan.chunks.len()];
        let mut first_error = None;
        while let Some(joined) = set.join_next().await {
            let failure = match joined {
                Ok(Ok(done)) => {
                    for (index, digest) in done {
                        digests[index as usize] = Some(digest);
                    }
                    None
                }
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
        if let Some(err) = first_error {
            return Err(err);
        }
        let digests = digests
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| eyre!("a range of {source} never finished"))?;
        if let Some(snapshot) = &gcs {
            let crc = digests.iter().zip(plan.chunks.iter()).try_fold(
                Crc32c::default(),
                |whole, (digest, chunk)| {
                    digest.crc.map(|crc| whole.combine(crc, chunk.range.len()))
                },
            );
            if crc != Some(snapshot.crc32c()) {
                bail!(
                    "GCS CRC32C mismatch for {source}: generation {} stores {}, the bytes give {}",
                    snapshot.generation(),
                    snapshot.crc32c(),
                    crc.map_or_else(|| "no checksum".into(), |crc| crc.to_string())
                );
            }
        }
        let blake3 = match tree {
            Some(tree) => {
                let hashes = digests
                    .iter()
                    .map(|digest| digest.hash)
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| eyre!("a range of {source} has no hash"))?;
                Some(tree.finish(&hashes)?)
            }
            None => None,
        };
        Ok(Arrived {
            size: total,
            chunks: plan.count(),
            blake3,
            gcs,
        })
    }
}

/// An empty object: the sink is prepared for zero bytes and the digests of nothing are checked
async fn sink_empty<S: RangeSink>(job: &SinkJob, meta: RemoteMeta, sink: &S) -> Result<Arrived> {
    let source = job.object.url();
    prepare(sink, ObjectLen::Known(0), source).await?;
    let gcs = match meta.version {
        SourceVersion::Gcs(snapshot) => Some(snapshot),
        SourceVersion::Http(_) => None,
    };
    if let Some(snapshot) = &gcs
        && snapshot.crc32c() != Crc32c::of(&[])
    {
        bail!(
            "GCS CRC32C mismatch for {source}: an empty generation stores {}",
            snapshot.crc32c()
        );
    }
    Ok(Arrived {
        size: 0,
        chunks: 0,
        blake3: matches!(job.verification, SinkVerification::Blake3(_))
            .then(|| Blake3Hex::digest(&[])),
        gcs,
    })
}

/// Prepares `sink` for `len` bytes of `source`; a refusal fails the download
async fn prepare<S: RangeSink>(sink: &S, len: ObjectLen, source: &RedactedUrl) -> Result<()> {
    sink.prepare(len).await.map_err(|err| {
        let len = match len {
            ObjectLen::Known(len) => format!("{len} bytes"),
            ObjectLen::Unknown => "an unknown length".into(),
        };
        eyre::Report::new(err).wrap_err(format!("the sink refused {source} ({len})"))
    })
}

/// The shared work of one ranged download into a sink
struct SinkTask<S> {
    fetcher: Fetcher,
    segment: Segment,
    plan: ChunkPlan,
    queue: Mutex<VecDeque<u64>>,
    stats: Arc<RunStats>,
    /// The object's BLAKE3 tree, when ranges are hashed as they arrive
    tree: Option<PartTree>,
    sink: Arc<S>,
}

impl<S: RangeSink + 'static> SinkTask<S> {
    /// Takes ranges off the queue until it is empty, returning each one's digest
    async fn run(self: Arc<Self>) -> Result<Vec<(u64, ChunkDigest)>> {
        let mut done = Vec::new();
        loop {
            let next = self.queue.lock().expect("queue lock").pop_front();
            let Some(index) = next else {
                return Ok(done);
            };
            done.push((index, self.download_chunk(index).await?));
        }
    }

    async fn download_chunk(&self, index: u64) -> Result<ChunkDigest> {
        let chunk = self.plan.chunk(index);
        let range = chunk.range;
        let config = &self.fetcher.inner.config;
        let cursor = || SinkCursor {
            sink: &*self.sink,
            fetcher: &self.fetcher,
            stats: &self.stats,
            next: range.start(),
            crc: chunk.gcs.then(Crc32c::default),
            blake3: self.tree.map(|tree| HashLane::new(tree.part_hasher(index))),
        };
        let mut out = cursor();
        let mut retries = 0u32;
        let mut furthest = range.start();
        loop {
            if out.next > range.end() {
                // every byte arrived but the body still failed (say a chunked reply cut before
                // its last chunk), which a truncated reply also looks like, so the range is
                // fetched and written again from its start with fresh hashes
                out = cursor();
            }
            let remaining =
                ByteRange::new(out.next, range.end()).expect("a complete range was rewound above");
            let result = {
                let _slot = self.fetcher.inner.transport.request_slot_in(None).await?;
                self.fetch_range(remaining, &mut out).await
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
                    if out.next > furthest {
                        furthest = out.next;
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
                        source: self.segment.object.url().clone(),
                        attempt: retries,
                        delay,
                        reason: format!("{reason} (resuming chunk {index} at byte {})", out.next),
                    });
                    tokio::time::sleep(delay).await;
                }
            }
        }
        let (crc, hasher) = out.finish().await?;
        Ok(ChunkDigest {
            hash: self
                .tree
                .zip(hasher)
                .map(|(tree, hasher)| tree.close(&hasher)),
            crc,
        })
    }

    /// Fetches the object range `range` into `out`
    async fn fetch_range(
        &self,
        range: ByteRange,
        out: &mut SinkCursor<'_, S>,
    ) -> Result<(), AttemptError> {
        let segment = &self.segment;
        // nothing is saved to resume from, so a changed generation only fails this download
        let reply = self.fetcher.open_range(segment, range, &|| {}).await?;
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
                        range,
                        crate::gcs::grpc::Sink::Bytes(out),
                    )
                    .await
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
                    // bytes that arrived intact are kept, so a retry resumes after them
                    out.push(data).await?;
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

/// Where one range's (or one whole body's) next bytes go: the sink at `next`, after the
/// inline CRC32C and the BLAKE3 lane have seen them
struct SinkCursor<'a, S> {
    sink: &'a S,
    fetcher: &'a Fetcher,
    stats: &'a RunStats,
    /// The object offset of the next byte
    next: u64,
    crc: Option<Crc32c>,
    blake3: Option<HashLane>,
}

impl<S: RangeSink> SinkCursor<'_, S> {
    /// Counts, checksums and hashes `data`, then writes it at the next offset, waiting for
    /// the sink
    async fn push(&mut self, data: Bytes) -> io::Result<()> {
        let len = data.len();
        if len == 0 {
            return Ok(());
        }
        self.fetcher.count(self.stats, len);
        if let Some(crc) = &mut self.crc {
            // the buffer just arrived, so it is still hot in cache
            *crc = crc.combine(Crc32c::of(&data), len as u64);
        }
        if let Some(lane) = &mut self.blake3 {
            lane.push(&data).await?;
        }
        let offset = self.next;
        self.sink.write_at(offset, data).await.map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("the sink refused {len} bytes at offset {offset}: {err}"),
            )
        })?;
        self.next += len as u64;
        Ok(())
    }

    /// The CRC32C and the BLAKE3 hasher once every pushed byte is hashed
    async fn finish(self) -> io::Result<(Option<Crc32c>, Option<Hasher>)> {
        let hasher = match self.blake3 {
            Some(lane) => Some(lane.finish().await?),
            None => None,
        };
        Ok((self.crc, hasher))
    }
}

/// A sink for each gRPC message's bytes as they arrive
#[cfg(feature = "gcs-grpc")]
pub(crate) trait BytesOut: Send {
    /// Takes the next bytes in order
    fn push(&mut self, data: Bytes) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>>;
}

#[cfg(feature = "gcs-grpc")]
impl<S: RangeSink> BytesOut for SinkCursor<'_, S> {
    fn push(&mut self, data: Bytes) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
        Box::pin(SinkCursor::push(self, data))
    }
}

/// How many bytes a range collects before handing them to the blocking pool to hash: large
/// enough that a hand-off costs little next to the hashing, small enough that a range holds
/// few network buffers for it
const HASH_BATCH: usize = 1 << 20;

/// A BLAKE3 hasher fed in order on the blocking pool, one batch of network buffers at a
/// time, so hashing one batch overlaps receiving and writing the next
struct HashLane {
    hasher: HasherAt,
    batch: Vec<Bytes>,
    batched: usize,
}

/// The hasher in hand, or out hashing a batch
enum HasherAt {
    Idle(Box<Hasher>),
    Busy(oneshot::Receiver<Box<Hasher>>),
}

impl HashLane {
    fn new(hasher: Hasher) -> Self {
        Self {
            hasher: HasherAt::Idle(Box::new(hasher)),
            batch: Vec::new(),
            batched: 0,
        }
    }

    /// Adds `data` (a reference, not a copy) to the batch, handing the batch off once full
    async fn push(&mut self, data: &Bytes) -> io::Result<()> {
        self.batched += data.len();
        self.batch.push(data.clone());
        if self.batched >= HASH_BATCH {
            self.flush().await?;
        }
        Ok(())
    }

    /// Hands the batch to the blocking pool once the previous one is hashed
    async fn flush(&mut self) -> io::Result<()> {
        if self.batch.is_empty() {
            return Ok(());
        }
        let (back, busy) = oneshot::channel();
        let mut hasher = match std::mem::replace(&mut self.hasher, HasherAt::Busy(busy)) {
            HasherAt::Idle(hasher) => hasher,
            HasherAt::Busy(previous) => previous.await.map_err(|_| hash_failed())?,
        };
        let batch = std::mem::take(&mut self.batch);
        self.batched = 0;
        tokio::task::spawn_blocking(move || {
            for data in &batch {
                hasher.update(data);
            }
            // the network buffers go back before the hasher does
            drop(batch);
            // a range that failed or was rewound no longer waits for this hash
            let _ = back.send(hasher);
        });
        Ok(())
    }

    /// The hasher once every pushed byte is hashed
    async fn finish(mut self) -> io::Result<Hasher> {
        self.flush().await?;
        match self.hasher {
            HasherAt::Idle(hasher) => Ok(*hasher),
            HasherAt::Busy(busy) => Ok(*busy.await.map_err(|_| hash_failed())?),
        }
    }
}

fn hash_failed() -> io::Error {
    io::Error::other("a BLAKE3 hashing task failed")
}

/// Stripes of a [`BytesSink`]'s buffer, each locked on its own
const STRIPE: usize = 4 << 20;

/// A [`RangeSink`] that assembles an object in one contiguous buffer of at most `limit`
/// bytes, refusing a larger object before any byte is fetched
///
/// The buffer is allocated once, in [`RangeSink::prepare`], and split into 4 MiB stripes,
/// each behind its own lock, so concurrent range workers copy into it in parallel;
/// [`BytesSink::take`] joins the stripes back into one [`Bytes`] without copying. Use it for
/// in-memory processing, or as a model for a sink that writes into pinned host or device
/// memory
#[derive(Debug)]
pub struct BytesSink {
    limit: u64,
    layout: RwLock<Layout>,
}

#[derive(Debug, Default)]
enum Layout {
    /// Before `prepare`, and after `take`
    #[default]
    Empty,
    /// A known length, allocated whole and split into stripes in order
    Fixed {
        len: u64,
        stripes: Vec<Mutex<BytesMut>>,
    },
    /// An unknown length, grown as the in-order writes arrive
    Growing(Mutex<BytesMut>),
}

impl BytesSink {
    /// A sink for objects of at most `limit` bytes
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            layout: RwLock::new(Layout::Empty),
        }
    }

    /// The bytes written so far, leaving the sink empty; after
    /// [`Fetcher::download_to_sink`] returns `Ok`, the whole verified object
    pub fn take(&self) -> Bytes {
        let layout =
            std::mem::take(&mut *self.layout.write().unwrap_or_else(PoisonError::into_inner));
        match layout {
            Layout::Empty => Bytes::new(),
            Layout::Fixed { stripes, .. } => {
                let mut stripes = stripes
                    .into_iter()
                    .map(|stripe| stripe.into_inner().unwrap_or_else(PoisonError::into_inner));
                let mut whole = stripes.next().unwrap_or_default();
                for stripe in stripes {
                    // the stripes were split off one allocation in order, so this is O(1)
                    whole.unsplit(stripe);
                }
                whole.freeze()
            }
            Layout::Growing(buffer) => buffer
                .into_inner()
                .unwrap_or_else(PoisonError::into_inner)
                .freeze(),
        }
    }

    fn too_large(&self, len: u64) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{len} bytes is more than this sink's limit of {} bytes",
                self.limit
            ),
        )
    }

    fn prepare_now(&self, len: ObjectLen) -> io::Result<()> {
        let mut layout = self.layout.write().unwrap_or_else(PoisonError::into_inner);
        match len {
            ObjectLen::Known(len) => {
                // a restarted whole-body download overwrites the buffer it already has
                if matches!(&*layout, Layout::Fixed { len: have, .. } if *have == len) {
                    return Ok(());
                }
                if len > self.limit {
                    return Err(self.too_large(len));
                }
                let size = usize::try_from(len).map_err(|_| self.too_large(len))?;
                let mut whole = BytesMut::zeroed(size);
                let mut stripes = Vec::with_capacity(size.div_ceil(STRIPE));
                while !whole.is_empty() {
                    stripes.push(Mutex::new(whole.split_to(STRIPE.min(whole.len()))));
                }
                *layout = Layout::Fixed { len, stripes };
            }
            ObjectLen::Unknown => *layout = Layout::Growing(Mutex::new(BytesMut::new())),
        }
        Ok(())
    }

    fn write_now(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let layout = self.layout.read().unwrap_or_else(PoisonError::into_inner);
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| self.too_large(u64::MAX))?;
        match &*layout {
            Layout::Empty => Err(io::Error::other("a write before prepare")),
            Layout::Fixed { len, stripes } => {
                if end > *len {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("a write to bytes {offset}..{end} of a {len}-byte object"),
                    ));
                }
                // within a length that fits in memory
                let mut at = offset as usize;
                let mut data = data;
                while !data.is_empty() {
                    let within = at % STRIPE;
                    let take = (STRIPE - within).min(data.len());
                    let mut stripe = stripes[at / STRIPE]
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    stripe[within..within + take].copy_from_slice(&data[..take]);
                    at += take;
                    data = &data[take..];
                }
                Ok(())
            }
            Layout::Growing(buffer) => {
                if end > self.limit {
                    return Err(self.too_large(end));
                }
                let end = usize::try_from(end).map_err(|_| self.too_large(end))?;
                let start = end - data.len();
                let mut buffer = buffer.lock().unwrap_or_else(PoisonError::into_inner);
                if buffer.len() < end {
                    buffer.resize(end, 0);
                }
                buffer[start..end].copy_from_slice(data);
                Ok(())
            }
        }
    }
}

impl RangeSink for BytesSink {
    async fn prepare(&self, len: ObjectLen) -> io::Result<()> {
        self.prepare_now(len)
    }

    async fn write_at(&self, offset: u64, data: Bytes) -> io::Result<()> {
        self.write_now(offset, &data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_bytes_sink_joins_writes_across_stripes_and_enforces_its_limit() {
        let data: Vec<u8> = (0..STRIPE * 2 + 333).map(|i| (i % 251) as u8).collect();
        let sink = BytesSink::new(data.len() as u64);
        sink.prepare(ObjectLen::Known(data.len() as u64))
            .await
            .unwrap();
        // out of order, and one write straddling the stripe boundaries
        let cut = STRIPE - 10;
        sink.write_at(cut as u64, Bytes::copy_from_slice(&data[cut..]))
            .await
            .unwrap();
        sink.write_at(0, Bytes::copy_from_slice(&data[..cut]))
            .await
            .unwrap();
        // a rewound range writes the same bytes again
        sink.write_at(5, Bytes::copy_from_slice(&data[5..50]))
            .await
            .unwrap();
        assert!(
            sink.write_at(data.len() as u64 - 1, Bytes::from_static(b"xy"))
                .await
                .is_err()
        );
        assert_eq!(sink.take(), data);
        assert!(sink.take().is_empty());

        let small = BytesSink::new(10);
        assert!(small.prepare(ObjectLen::Known(11)).await.is_err());
        small.prepare(ObjectLen::Unknown).await.unwrap();
        small
            .write_at(0, Bytes::from_static(b"hello"))
            .await
            .unwrap();
        small
            .write_at(5, Bytes::from_static(b"world"))
            .await
            .unwrap();
        assert!(small.write_at(10, Bytes::from_static(b"!")).await.is_err());
        // a restarted stream prepares again and starts over
        small.prepare(ObjectLen::Unknown).await.unwrap();
        small.write_at(0, Bytes::from_static(b"hi")).await.unwrap();
        assert_eq!(small.take(), &b"hi"[..]);
    }
}

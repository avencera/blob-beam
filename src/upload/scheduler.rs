//! The one global upload scheduler shared by [`Uploader::upload`] and [`Uploader::upload_plan`]
//!
//! # Architecture and deadlock freedom
//!
//! Work splits into three cooperating stages:
//!
//! 1. **Hash-ahead** (only for [`crate::upload::ContentDigest::Metadata`] and
//!    [`crate::upload::WholeFileDigestMode::Metadata`]): hashes upcoming ranges or whole files
//!    one unit at a time on the blocking pool (parallel positional chunk reads, see
//!    [`crate::upload::digest::ChunkedHash`]), large units LPT first and then small ones, and
//!    hands ready jobs into the large or small lane. The next unit, whatever its size, starts
//!    hashing once the hashed bytes still waiting to upload are at most
//!    [`BulkUploadOptions::hash_ahead_bytes`], so hashing a unit larger than the budget overlaps
//!    the upload of the one before. Admission ignores the unit's size, so no unit waits for
//!    budget that another could take, and the waiting bytes never exceed the budget plus the
//!    largest unit. Acknowledged parts release their bytes as they land, and a drop guard
//!    releases the rest on completion, conflict or failure.
//!
//!    The large lane holds open slots back for larger multipart jobs still being hashed (LPT
//!    across hashed and plain jobs), but only while the hash stage is not waiting for budget:
//!    a hashed job waiting for a slot holds budget, and the hash stage would otherwise wait on
//!    it forever. While the stage waits, ready jobs open in plain LPT order and release budget
//!    as their parts land.
//! 2. **Large lane** (multipart): large jobs enter in longest-processing-time-first (LPT) order
//!    up to [`BulkUploadOptions::max_open_uploads`] concurrent open sessions. All open sessions
//!    submit their parts into one shared [`LargePartQueue`]. A shared worker pool always pops
//!    from the **oldest open session** first, so sessions finish early instead of tailing out,
//!    while keeping every connection busy across split ranges and files.
//! 3. **Small lane** (single `PutObject`): an independent queue running up to
//!    [`BulkUploadOptions::small_streams`] concurrent PUTs so thousands of small files never wait
//!    behind multipart parts.
//!
//! Both lanes share one [`crate::Transport`] request budget of `connections` and one
//! [`BufferPool`]. When a plan contains both large and small jobs:
//!
//! - and the memory budget holds at least the largest part plus the largest single PUT, the
//!   scheduler caps large-lane buffers under a `large_cap` semaphore leaving `small_reserve`
//!   bytes available to the small lane (released back to the large lane once the small lane
//!   finishes);
//! - and there are at least four connections, large-lane parts also take a slot in a
//!   `large_requests` cap ([`crate::transport::LaneCap`]) before their request permit. While
//!   the small lane has a PUT in flight or queued (from before the first part, when PUTs are
//!   ready at the start) the cap is `connections - min(small_streams, connections / 4)`, so
//!   the large lane can never hold or queue for the small lane's share, and it is
//!   `connections` again whenever the small lane is idle. Lowering it takes nothing
//!   from a part already sent; the large lane just starts no new part until it is under it.
//!
//! Every acquisition follows the strict acyclic order:
//!
//! `hash_budget` → `part_slots` → `large_cap` → `BufferPool` → `spawn_blocking` (disk I/O) →
//! `large_requests` → `Transport`.
//!
//! Control requests (`Create`, `Complete`, `ListParts`, `Abort`, `Head`) and small PUTs (after
//! their buffer and read) acquire only `Transport`. The skip check of
//! [`crate::upload::Overwrite::IfChecksumDiffers`] sends its `Head` before the session reads
//! anything, then reads a multipart source's parts as its upload would, through `large_cap` →
//! `BufferPool` → `spawn_blocking`: several at once, as the cores and the pool allow, each
//! holding its buffer only until that part is checksummed and hashed, and none taking
//! `large_requests` or `Transport`. No holder of `Transport` waits on anything
//! else, a holder of `large_requests` waits only on `Transport`, no holder of `BufferPool`
//! waits on `large_cap` or `hash_budget`, and changing the `large_requests` cap acquires
//! nothing, so circular wait is impossible. `Transport` admits waiters in order, and each
//! request it admits ends within the stall timeout, so a control request waits at most for
//! the requests queued ahead of it, never indefinitely behind a lane's share.
//!
//! # Streams
//!
//! A [`crate::upload::GrowingFile`] runs as a large-lane session (in a plan, or alone through
//! [`Uploader::upload_growing`] on a queue of its own) that queues a part only once its bytes
//! are committed. While it waits for its producer it holds one `max_open_uploads` slot and
//! nothing in the order above, so the workers and every other session's parts go on. Its parts
//! then follow the order above like any other.
//!
//! An [`crate::upload::UploadWriter`] has no queue: its pipeline task sends each part as the
//! writer hands it over. Its order is
//!
//! `writer slot` → `BufferPool` → `spawn_blocking` (checksum) → `Transport`,
//!
//! where a writer slot is one of that writer's own [`crate::upload::UploadWriter::max_in_flight`]
//! permits. Only the writer's own `poll_write` waits on its slots, and it holds no pool buffer
//! while it waits (a full buffer is handed over before the next is taken), so this is the same
//! acyclic order with a lane cap of its own. A part in flight needs only `Transport` to finish
//! and free its slot and buffer. Writers, plans and single uploads sharing one [`Uploader`]
//! therefore cannot deadlock one another; what a writer holds indefinitely is the one buffer
//! it is filling between two writes of its producer, which only that producer frees.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use eyre::{Result, WrapErr, bail, eyre};
use tokio::sync::{Notify, Semaphore, mpsc};
use tokio::task::JoinSet;

use super::{PreparedKind, UploadChecksum, gcs};
use crate::pool::BufferPool;
use crate::transport::LaneCap;
use crate::types::Blake3Hex;
use crate::upload::digest::{HashRange, PartHash, PartTree, RangeDigest};
use crate::upload::file::LocalRange;
use crate::upload::growing::PreparedGrowing;
use crate::upload::limits::MAX_PARTS;
use crate::upload::metadata::{MetadataName, ObjectMetadata};
use crate::upload::plan::{
    BulkUploadOptions, BulkUploadReport, PreparedUploadPlan, PreparedWholeFileMode,
    WholeFileDigestReport,
};
use crate::upload::session::{
    GrowingInit, PartTask, SessionInit, SessionRun, run_growing, run_multipart, run_single_put,
};
use crate::upload::{PreparedUpload, UploadEvent, UploadMethod, UploadReport, Uploader};

/// Per-plan active request counts and peaks (for [`BulkUploadReport`])
#[derive(Default)]
pub(super) struct PlanActivity {
    active_parts: AtomicUsize,
    peak_parts: AtomicUsize,
    active_puts: AtomicUsize,
    peak_puts: AtomicUsize,
}

impl PlanActivity {
    pub(super) fn parts_pair(&self) -> (&AtomicUsize, &AtomicUsize) {
        (&self.active_parts, &self.peak_parts)
    }

    pub(super) fn puts_pair(&self) -> (&AtomicUsize, &AtomicUsize) {
        (&self.active_puts, &self.peak_puts)
    }

    fn peak_parts(&self) -> usize {
        self.peak_parts.load(Ordering::Relaxed)
    }

    fn peak_puts(&self) -> usize {
        self.peak_puts.load(Ordering::Relaxed)
    }
}

/// Coordinates stop-on-first-fatal-error across every lane, session, worker and hash-ahead task
pub(crate) struct FailureSignal {
    stopped: AtomicBool,
    cancelled: AtomicBool,
    notify: Notify,
    first_error: Mutex<Option<eyre::Report>>,
}

impl FailureSignal {
    pub(super) fn new() -> Self {
        Self {
            stopped: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            notify: Notify::new(),
            first_error: Mutex::new(None),
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    #[cfg(feature = "gcs-grpc")]
    pub(super) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(super) fn stopped_flag(&self) -> &AtomicBool {
        &self.stopped
    }

    pub(super) fn stop_pair(&self) -> (&AtomicBool, &Notify) {
        (&self.stopped, &self.notify)
    }

    /// Signals every lane and retry loop to stop scheduling new work (without recording a
    /// top-level error yet, so the failing session can abort and wrap its own error first)
    pub(super) fn stop_only(&self) {
        self.stopped.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Records the first fatal error and signals every task to stop scheduling new work
    pub(super) fn trigger(&self, error: eyre::Report) {
        {
            let mut slot = self.first_error.lock().expect("failure lock");
            slot.get_or_insert(error);
        }
        self.stop_only();
    }

    /// Resolves once [`FailureSignal::is_stopped`] becomes true
    pub(crate) async fn wait_stopped(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_stopped() {
                return;
            }
            notified.await;
        }
    }

    fn take_error(&self) -> Option<eyre::Report> {
        self.first_error.lock().expect("failure lock").take()
    }
}

/// Bounds how many hashed-but-not-yet-uploaded bytes sit ahead of the upload queues so the
/// upload read is likely to hit page cache
///
/// A unit is admitted while at most `limit` bytes are waiting, whatever its own size, so the
/// waiting bytes stay at most `limit` plus the one unit admitted last (the hash stage admits
/// one unit at a time). Zero bytes waiting always admits, so a unit larger than `limit` never
/// blocks forever
pub(super) struct HashAheadBudget {
    limit: u64,
    in_flight: Mutex<u64>,
    notify: Notify,
}

impl HashAheadBudget {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            in_flight: Mutex::new(0),
            notify: Notify::new(),
        }
    }

    /// Admits `bytes` if at most `limit` bytes are waiting now
    fn try_admit(&self, bytes: u64) -> bool {
        let mut used = self.in_flight.lock().expect("hash budget lock");
        if *used > self.limit {
            return false;
        }
        *used = used.saturating_add(bytes);
        true
    }

    /// Waits until [`HashAheadBudget::try_admit`] admits `bytes`; `false` if stopped first
    async fn admit(&self, bytes: u64, signal: &FailureSignal) -> bool {
        loop {
            let budget_notified = self.notify.notified();
            tokio::pin!(budget_notified);
            budget_notified.as_mut().enable();

            if signal.is_stopped() {
                return false;
            }
            if self.try_admit(bytes) {
                return true;
            }
            tokio::select! {
                () = budget_notified => {}
                () = signal.wait_stopped() => return false,
            }
        }
    }

    fn release(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        {
            let mut used = self.in_flight.lock().expect("hash budget lock");
            *used = used.saturating_sub(bytes);
        }
        self.notify.notify_waiters();
    }
}

/// RAII slice of [`HashAheadBudget`] attached to one hashed-ahead job; parts release their
/// bytes as acknowledged, and dropping releases whatever remains
pub(super) struct HashAllocation {
    budget: Arc<HashAheadBudget>,
    remaining: AtomicU64,
}

impl HashAllocation {
    fn new(budget: Arc<HashAheadBudget>, bytes: u64) -> Self {
        Self {
            budget,
            remaining: AtomicU64::new(bytes),
        }
    }

    pub(super) fn release_part(&self, len: u64) {
        let mut current = self.remaining.load(Ordering::Relaxed);
        while current > 0 {
            let delta = len.min(current);
            match self.remaining.compare_exchange_weak(
                current,
                current - delta,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.budget.release(delta);
                    return;
                }
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for HashAllocation {
    fn drop(&mut self) {
        let left = self.remaining.swap(0, Ordering::AcqRel);
        if left > 0 {
            self.budget.release(left);
        }
    }
}

struct QueueState<T> {
    next_seq: u64,
    /// Open sessions ordered by `open_seq` ascending (oldest open session first)
    sessions: BTreeMap<u64, VecDeque<T>>,
    closed: bool,
}

/// Shared multipart part queue across all open sessions: workers always pop from the oldest
/// open session that has pending parts
pub(super) struct LargePartQueue<T = PartTask> {
    state: Mutex<QueueState<T>>,
    notify: Notify,
}

impl<T> LargePartQueue<T> {
    fn new() -> Self {
        Self {
            state: Mutex::new(QueueState {
                next_seq: 0,
                sessions: BTreeMap::new(),
                closed: false,
            }),
            notify: Notify::new(),
        }
    }

    /// Reserves the next `open_seq` in LPT order before the session opens
    fn register_session(&self) -> u64 {
        let mut state = self.state.lock().expect("part queue lock");
        let seq = state.next_seq;
        state.next_seq += 1;
        state.sessions.insert(seq, VecDeque::new());
        seq
    }

    pub(super) fn enqueue_parts(&self, open_seq: u64, tasks: Vec<T>) {
        if tasks.is_empty() {
            return;
        }
        {
            let mut state = self.state.lock().expect("part queue lock");
            state.sessions.entry(open_seq).or_default().extend(tasks);
        }
        self.notify.notify_waiters();
    }

    /// Removes every unstarted part of `open_seq` and returns how many were removed
    pub(super) fn cancel_pending(&self, open_seq: u64) -> usize {
        let mut state = self.state.lock().expect("part queue lock");
        state.sessions.get_mut(&open_seq).map_or(0, |pending| {
            let count = pending.len();
            pending.clear();
            count
        })
    }

    fn unregister_session(&self, open_seq: u64) {
        let mut state = self.state.lock().expect("part queue lock");
        state.sessions.remove(&open_seq);
    }

    fn close(&self) {
        {
            let mut state = self.state.lock().expect("part queue lock");
            state.closed = true;
        }
        self.notify.notify_waiters();
    }

    /// Pops one part from the oldest open session with pending work, or `None` once closed
    async fn pop(&self, signal: &FailureSignal) -> Option<T> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().expect("part queue lock");
                if !signal.is_stopped() {
                    for pending in state.sessions.values_mut() {
                        if let Some(task) = pending.pop_front() {
                            return Some(task);
                        }
                    }
                }
                if state.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

/// Tracks multipart jobs still waiting in the hash-ahead stage so [`run_large_driver`] applies
/// LPT size priority across both immediate and metadata-hashed multipart inputs
struct PendingHashLarge {
    /// `(size, plan_index)` for every multipart job not yet pushed to `large_tx`
    jobs: Mutex<Vec<(u64, usize)>>,
    /// Whether the hash stage is waiting for budget, so no slot is held back for these jobs
    stalled: AtomicBool,
    notify: Notify,
}

impl PendingHashLarge {
    fn from_units(units: &[HashUnit]) -> Self {
        let mut jobs = Vec::new();
        for unit in units {
            match unit {
                HashUnit::SingleJob {
                    index, prepared, ..
                } => {
                    if !matches!(prepared.method(), UploadMethod::Single) {
                        jobs.push((prepared.job().source.len(), *index));
                    }
                }
                HashUnit::WholeFileGroup {
                    jobs: group_jobs, ..
                } => {
                    for (index, prepared) in group_jobs {
                        if !matches!(prepared.method(), UploadMethod::Single) {
                            jobs.push((prepared.job().source.len(), *index));
                        }
                    }
                }
            }
        }
        Self {
            jobs: Mutex::new(jobs),
            stalled: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    /// How many open slots to hold back for not-yet-hashed multipart jobs with higher LPT
    /// priority than `(size, index)`: none while the hash stage waits for budget, which only
    /// ready jobs can release
    fn count_higher(&self, size: u64, index: usize) -> usize {
        if self.stalled.load(Ordering::Acquire) {
            return 0;
        }
        self.jobs
            .lock()
            .expect("pending hash lock")
            .iter()
            .filter(|&&(s, idx)| s > size || (s == size && idx < index))
            .count()
    }

    fn set_stalled(&self, stalled: bool) {
        self.stalled.store(stalled, Ordering::Release);
        self.notify.notify_waiters();
    }

    fn remove(&self, index: usize) {
        {
            let mut jobs = self.jobs.lock().expect("pending hash lock");
            if let Some(pos) = jobs.iter().position(|&(_, idx)| idx == index) {
                jobs.swap_remove(pos);
            }
        }
        self.notify.notify_waiters();
    }

    fn clear(&self) {
        {
            self.jobs.lock().expect("pending hash lock").clear();
        }
        self.notify.notify_waiters();
    }
}

/// Completed output of one session
pub(super) struct SessionOutput {
    pub(super) report: UploadReport,
    /// File-relative `(part_index, hash)` pairs when in a `WholeFileDigestMode::Report` group,
    /// or `None` when an already HEAD-confirmed upload's local file changed before fallback
    /// hashing could verify it
    pub(super) file_hashes: Option<Vec<(u64, PartHash)>>,
}

/// A prepared job ready to enter either the large lane or the small lane
struct ReadyJob {
    index: usize,
    prepared: PreparedUpload,
    metadata: ObjectMetadata,
    hashed_ahead: Option<RangeDigest>,
    whole_tree: Option<PartTree>,
    hash_alloc: Option<HashAllocation>,
}

/// A multipart session ready to open in the large lane
enum LargeJob {
    /// A closed file's range
    File(Box<ReadyJob>),
    /// A growing file, `index` among the plan's objects
    Growing {
        index: usize,
        prepared: Box<PreparedGrowing>,
    },
}

impl LargeJob {
    fn index(&self) -> usize {
        match self {
            Self::File(ready) => ready.index,
            Self::Growing { index, .. } => *index,
        }
    }

    /// The size that orders it, largest first: a growing file's expected length
    fn lpt_len(&self) -> u64 {
        match self {
            Self::File(ready) => ready.prepared.job().source.len(),
            Self::Growing { prepared, .. } => prepared.job().expected_len,
        }
    }
}

/// Max-heap wrapper ordering ready multipart jobs by `(size desc, index asc)` (LPT)
struct PendingLarge(LargeJob);

impl PendingLarge {
    fn key(&self) -> (u64, std::cmp::Reverse<usize>) {
        (self.0.lpt_len(), std::cmp::Reverse(self.0.index()))
    }
}

impl PartialEq for PendingLarge {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for PendingLarge {}

impl PartialOrd for PendingLarge {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for PendingLarge {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.key().cmp(&other.key())
    }
}

/// A unit of work for the hash-ahead stage
enum HashUnit {
    /// One standalone job with [`crate::upload::ContentDigest::Metadata`]
    SingleJob {
        index: usize,
        prepared: Box<PreparedUpload>,
        key: MetadataName,
        whole_tree: Option<PartTree>,
        bytes: u64,
    },
    /// A [`crate::upload::WholeFileDigestMode::Metadata`] group (one whole file + optional
    /// per-object metadata hashes for its split ranges)
    WholeFileGroup {
        group_index: usize,
        key: MetadataName,
        jobs: Vec<(usize, PreparedUpload)>,
        bytes: u64,
    },
}

impl HashUnit {
    fn bytes(&self) -> u64 {
        match self {
            Self::SingleJob { bytes, .. } | Self::WholeFileGroup { bytes, .. } => *bytes,
        }
    }

    fn is_large(&self) -> bool {
        match self {
            Self::SingleJob { prepared, .. } => !matches!(prepared.method(), UploadMethod::Single),
            Self::WholeFileGroup { jobs, .. } => jobs
                .iter()
                .any(|(_, prepared)| !matches!(prepared.method(), UploadMethod::Single)),
        }
    }

    fn sort_index(&self) -> usize {
        match self {
            Self::SingleJob { index, .. } => *index,
            Self::WholeFileGroup { jobs, .. } => jobs[0].0,
        }
    }
}

/// Runs a single prepared upload through the same scheduler primitives as [`run_plan`]
pub(super) async fn run_single(
    uploader: &Uploader,
    prepared: &PreparedUpload,
) -> Result<UploadReport> {
    let signal = Arc::new(FailureSignal::new());
    // a caller that drops this future stops the hash on the blocking pool
    let _stop = StopOnDrop(signal.clone());
    let mut metadata = prepared.job.metadata.clone();
    let mut hashed_ahead = None;
    if let Some(key) = prepared.job.digest.metadata_key() {
        let source = prepared.job.source.clone();
        let hash_signal = signal.clone();
        // a skip check compares this pass's CRC, so the source is not read again for it
        let crc = prepared.job.target.comparison();
        let digest = tokio::task::spawn_blocking(move || {
            source.digest_range(crc, Some(hash_signal.stopped_flag()))
        })
        .await
        .map_err(|err| eyre!("the hash task failed: {err}"))??
        .ok_or_else(|| eyre!("the hash task was interrupted"))?;
        metadata.insert(key.as_str(), &digest.blake3.to_string())?;
        hashed_ahead = Some(digest);
    }

    let init = SessionInit {
        uploader: uploader.clone(),
        prepared: prepared.clone(),
        metadata,
        hashed_ahead,
        whole_tree: None,
        activity: None,
        hash_alloc: None,
    };

    if matches!(prepared.kind, PreparedKind::Gcs(_)) {
        return single_report(gcs::file(init, None, signal.clone()).await, &signal);
    }
    match prepared.method() {
        UploadMethod::Sharded { .. }
        | UploadMethod::Resumable { .. }
        | UploadMethod::Composed { .. } => {
            unreachable!("GCS handled above")
        }
        UploadMethod::Single => {
            let run = run_single_put(init, signal.clone()).await;
            single_report(run, &signal)
        }
        UploadMethod::Multipart { plan } => {
            on_private_queue(prepared.workers(), &signal, |open_seq, queue| {
                run_multipart(init, plan, open_seq, queue, None, signal.clone())
            })
            .await
        }
    }
}

/// Runs one growing-file upload on its own part queue and workers
pub(super) async fn run_growing_single(
    uploader: &Uploader,
    prepared: &PreparedGrowing,
) -> Result<UploadReport> {
    let signal = Arc::new(FailureSignal::new());
    let init = GrowingInit {
        uploader: uploader.clone(),
        prepared: prepared.clone(),
        activity: None,
    };
    // nothing is journaled, so the session runs on a task of its own: a caller that drops this
    // future stops it, and it still aborts its multipart upload
    let _stop = StopOnDrop(signal.clone());
    let workers = prepared.workers();
    tokio::spawn({
        let signal = signal.clone();
        async move {
            if matches!(init.prepared.kind, PreparedKind::Gcs(_)) {
                return single_report(gcs::growing(init, None, signal.clone()).await, &signal);
            }
            on_private_queue(workers, &signal, |open_seq, queue| {
                run_growing(init, open_seq, queue, signal.clone())
            })
            .await
        }
    })
    .await
    .map_err(|error| eyre!("the growing-file upload task failed: {error}"))?
}

/// Stops a signal when dropped
struct StopOnDrop(Arc<FailureSignal>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.cancelled.store(true, Ordering::Release);
        self.0.stop_only();
    }
}

/// Runs one session with a part queue and `workers` part workers of its own, then drains them
async fn on_private_queue<F, Fut>(
    workers: usize,
    signal: &Arc<FailureSignal>,
    session: F,
) -> Result<UploadReport>
where
    F: FnOnce(u64, Arc<LargePartQueue>) -> Fut,
    Fut: Future<Output = Result<SessionRun>>,
{
    let queue = Arc::new(LargePartQueue::new());
    let open_seq = queue.register_session();
    let mut tasks = JoinSet::new();
    for _ in 0..workers.max(1) {
        let queue = queue.clone();
        let signal = signal.clone();
        tasks.spawn(async move {
            run_large_worker(queue, None, signal).await;
        });
    }
    let result = session(open_seq, queue.clone()).await;
    queue.unregister_session(open_seq);
    queue.close();
    while let Some(joined) = tasks.join_next().await {
        if let Err(err) = joined {
            signal.trigger(eyre!("upload part worker panicked: {err}"));
        }
    }
    single_report(result, signal)
}

/// The report of a lone session, or why it has none
fn single_report(run: Result<SessionRun>, signal: &FailureSignal) -> Result<UploadReport> {
    match run? {
        SessionRun::Finished(output) => Ok(output.report),
        SessionRun::Interrupted => Err(signal
            .take_error()
            .unwrap_or_else(|| eyre!("upload interrupted"))),
    }
}

/// Runs an entire prepared plan on the global two-lane scheduler
pub(super) async fn run_plan(
    uploader: &Uploader,
    prepared: PreparedUploadPlan,
    options: BulkUploadOptions,
) -> Result<BulkUploadReport> {
    let started = Instant::now();
    let job_count = prepared.jobs.len() + prepared.growing.len();
    if job_count == 0 {
        return Ok(BulkUploadReport {
            objects: Vec::new(),
            whole_files: Vec::new(),
            elapsed_secs: started.elapsed().as_secs_f64(),
            skipped: 0,
            peak_active_parts: 0,
            peak_active_puts: 0,
        });
    }

    let connections = uploader.transport().config().connections.get();
    // reserve small-lane buffer headroom and requests when both lanes have work
    let LaneSizing {
        lane,
        small_reserve_units,
        small_requests,
        large_workers,
    } = compute_lane_sizing(uploader, &prepared, options);

    let signal = Arc::new(FailureSignal::new());
    // a caller that drops this future stops hashes still running on the blocking pool
    let _stop = StopOnDrop(signal.clone());
    let activity = Arc::new(PlanActivity::default());
    let queue = Arc::new(LargePartQueue::new());
    let hash_budget = Arc::new(HashAheadBudget::new(options.hash_ahead_bytes));
    let results: Arc<Mutex<Vec<Option<SessionOutput>>>> =
        Arc::new(Mutex::new((0..job_count).map(|_| None).collect()));
    let group_precomputed: Arc<Mutex<Vec<Option<Blake3Hex>>>> =
        Arc::new(Mutex::new(vec![None; prepared.whole_files.len()]));

    // partition jobs into immediate ready jobs and hash-ahead units
    let (ready_large, ready_small, hash_units) = partition_work(&prepared);
    let pending_large_hash = Arc::new(PendingHashLarge::from_units(&hash_units));

    // optional periodic progress emitter
    let progress_task = options.progress_interval.map(|interval| {
        let uploader = uploader.clone();
        tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let c = uploader.counters();
                uploader.emit(UploadEvent::Progress {
                    active_parts: c.active_parts,
                    active_puts: c.active_puts,
                    bytes_confirmed: c.bytes_confirmed,
                });
            }
        })
    });
    struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            if let Some(handle) = self.0.take() {
                handle.abort();
            }
        }
    }
    let _progress_guard = AbortOnDrop(progress_task);

    let (large_tx, large_rx) = mpsc::unbounded_channel::<LargeJob>();
    let (small_tx, small_rx) = mpsc::unbounded_channel::<ReadyJob>();

    for job in ready_large {
        let _ = large_tx.send(job);
    }
    // the small lane's share of requests, taken before any large worker starts when PUTs are
    // already queued, so the first parts cannot fill every connection ahead of them; the small
    // driver gives it back as soon as it finds nothing to do
    let small_share = lane.as_ref().and_then(|lane| {
        let cap = lane.requests.clone()?;
        let mut share = SmallRequests::new(cap, connections, small_requests);
        share.hold(!ready_small.is_empty());
        Some(share)
    });
    for job in ready_small {
        let _ = small_tx.send(job);
    }

    let mut top_tasks: JoinSet<()> = JoinSet::new();

    // 1. hash-ahead producer (dropped immediately if there are no hash-ahead units)
    if hash_units.is_empty() {
        drop(large_tx);
        drop(small_tx);
    } else {
        let signal = signal.clone();
        let hash_budget = hash_budget.clone();
        let group_precomputed = group_precomputed.clone();
        let pending_large_hash = pending_large_hash.clone();
        top_tasks.spawn(async move {
            run_hash_ahead(
                hash_units,
                hash_budget,
                signal,
                large_tx,
                small_tx,
                group_precomputed,
                pending_large_hash,
            )
            .await;
        });
    }

    // 2. global large-lane part worker pool
    let mut worker_tasks: JoinSet<()> = JoinSet::new();
    for _ in 0..large_workers {
        let queue = queue.clone();
        let lane = lane.clone();
        let signal = signal.clone();
        worker_tasks.spawn(async move {
            run_large_worker(queue, lane, signal).await;
        });
    }

    // 3. large-lane session driver (up to max_open_uploads open sessions concurrently)
    {
        let driver = LargeDriver {
            uploader: uploader.clone(),
            queue: queue.clone(),
            signal: signal.clone(),
            activity: activity.clone(),
            results: results.clone(),
            max_open: options.max_open_uploads.get(),
            pending_hash: pending_large_hash.clone(),
            lane: lane.clone(),
        };
        top_tasks.spawn(async move {
            driver.run(large_rx).await;
        });
    }

    // 4. small-lane driver (up to small_streams concurrent single PUTs)
    {
        let uploader = uploader.clone();
        let signal = signal.clone();
        let activity = activity.clone();
        let results = results.clone();
        let small_streams = options.small_streams.get();
        let release_cap = lane.as_ref().and_then(|lane| lane.buffers.clone());
        top_tasks.spawn(async move {
            run_small_driver(
                uploader,
                small_rx,
                signal,
                activity,
                results,
                small_streams,
                small_share,
            )
            .await;
            // once the small lane finishes, return its reserved buffer units to the large lane
            if let Some(cap) = release_cap
                && small_reserve_units > 0
            {
                cap.add_permits(usize::try_from(small_reserve_units).unwrap_or(usize::MAX));
            }
        });
    }

    // wait for hash-ahead, large_driver (which closes `queue`), and small_driver to finish/drain
    while let Some(joined) = top_tasks.join_next().await {
        if let Err(err) = joined {
            signal.trigger(eyre!("upload scheduler task panicked: {err}"));
        }
    }
    // safety: ensure queue is closed even if a task panicked
    queue.close();
    while let Some(joined) = worker_tasks.join_next().await {
        if let Err(err) = joined {
            signal.trigger(eyre!("upload part worker panicked: {err}"));
        }
    }
    drop(_progress_guard);

    if let Some(error) = signal.take_error() {
        return Err(error);
    }

    // assemble results in exact plan order
    let mut outputs: Vec<SessionOutput> = results
        .lock()
        .expect("results lock")
        .iter_mut()
        .enumerate()
        .map(|(index, slot)| {
            slot.take()
                .ok_or_else(|| eyre!("plan job {index} produced no report"))
        })
        .collect::<Result<Vec<_>>>()?;

    let precomputed_groups = group_precomputed.lock().expect("group hashes lock").clone();
    let whole_files = build_whole_file_reports(&prepared, &outputs, &precomputed_groups)?;
    let objects: Vec<UploadReport> = outputs.drain(..).map(|out| out.report).collect();

    Ok(BulkUploadReport {
        objects,
        whole_files,
        elapsed_secs: started.elapsed().as_secs_f64(),
        skipped: 0,
        peak_active_parts: activity.peak_parts(),
        peak_active_puts: activity.peak_puts(),
    })
}

/// Shared caps for the large lane of a plan
pub(super) struct LargeLane {
    /// Buffer units the large lane may hold, leaving the small lane's reserve
    pub(super) buffers: Option<Arc<Semaphore>>,
    /// Initial unit limit of `buffers` while the small lane is active
    #[cfg(feature = "gcs-grpc")]
    pub(super) buffer_limit: Option<u64>,
    /// Requests the large lane may hold or wait for, lowered while the small lane has work
    pub(super) requests: Option<Arc<LaneCap>>,
    /// Part-reader slots shared across all open GCS multipart uploads before acquiring buffers
    pub(super) part_slots: Option<Arc<Semaphore>>,
}

/// How a plan's lanes share the buffer pool and the transport
struct LaneSizing {
    lane: Option<Arc<LargeLane>>,
    small_reserve_units: u64,
    /// Requests kept from the large lane while the small lane has work
    small_requests: usize,
    large_workers: usize,
}

/// The small lane's hold on the large lane's request cap: while the small lane has a PUT in
/// flight or queued the large lane may hold `connections - reserved` requests, and all of them
/// otherwise
struct SmallRequests {
    cap: Arc<LaneCap>,
    connections: usize,
    reserved: usize,
    held: bool,
}

impl SmallRequests {
    fn new(cap: Arc<LaneCap>, connections: usize, reserved: usize) -> Self {
        Self {
            cap,
            connections,
            reserved,
            held: false,
        }
    }

    /// Keeps the reserve from the large lane while `busy`, and gives it back otherwise
    fn hold(&mut self, busy: bool) {
        if busy != self.held {
            self.held = busy;
            let reserved = if busy { self.reserved } else { 0 };
            self.cap.set_limit(self.connections - reserved);
        }
    }
}

impl Drop for SmallRequests {
    fn drop(&mut self) {
        self.hold(false);
    }
}

/// How the lanes of a prepared plan share the pool and the transport, and the large-lane
/// worker count
///
/// When both lanes have work:
///
/// - **Buffers:** if the pool can hold at least one largest part plus one largest single PUT,
///   reserves `min(sum of top small_streams PUTs, memory / 4)` (at least the largest single
///   PUT, at most `memory - largest_part`) for the small lane so large-lane parts cannot starve
///   small PUTs of memory. The large lane stays capped at `memory - small_reserve` until the
///   small lane finishes.
/// - **Requests:** reserves `min(small_streams, connections / 4)` of the transport's requests
///   for the small lane while it has a PUT in flight or queued (from before the first large
///   part when PUTs are ready at the start), so its PUTs never queue behind every large part;
///   the large lane keeps at least three quarters of the connections, and all of them whenever
///   the small lane is idle. With fewer than four connections nothing is
///   reserved.
fn compute_lane_sizing(
    uploader: &Uploader,
    prepared: &PreparedUploadPlan,
    options: BulkUploadOptions,
) -> LaneSizing {
    let pool = &uploader.inner.pool;
    let total_units = pool.total_units();
    let connections = uploader.transport().config().connections.get();

    let mut max_large_units = 0u64;
    let mut min_large_part = u64::MAX;
    let mut total_parts = 0usize;
    let mut small_units: Vec<u64> = Vec::new();

    for job in &prepared.jobs {
        match job.method() {
            UploadMethod::Single => {
                small_units.push(BufferPool::units_for(job.job().source.len()));
            }
            UploadMethod::Sharded { plan } => {
                max_large_units = max_large_units.max(BufferPool::units_for(gcs::CHUNK));
                min_large_part = min_large_part.min(gcs::CHUNK);
                total_parts = total_parts.saturating_add(usize::from(plan.count()));
            }
            UploadMethod::Resumable { chunk_size } => {
                max_large_units = max_large_units.max(BufferPool::units_for(chunk_size));
                min_large_part = min_large_part.min(chunk_size);
                total_parts = total_parts.saturating_add(1);
            }
            UploadMethod::Multipart { plan } => {
                let part_size = plan.part_size();
                max_large_units = max_large_units.max(BufferPool::units_for(part_size));
                min_large_part = min_large_part.min(part_size);
                total_parts = total_parts.saturating_add(usize::from(plan.count()));
            }
            UploadMethod::Composed { plan } => {
                let part_size = gcs::buffer_size(uploader, job, plan);
                max_large_units = max_large_units.max(BufferPool::units_for(part_size));
                min_large_part = min_large_part.min(part_size);
                total_parts = total_parts.saturating_add(usize::from(plan.count()));
            }
        }
    }

    for growing in &prepared.growing {
        // a growing file's part count is open until it is final
        let part_size = growing.layout().part_size();
        max_large_units = max_large_units.max(BufferPool::units_for(part_size));
        min_large_part = min_large_part.min(part_size);
        total_parts = total_parts.saturating_add(usize::from(MAX_PARTS));
    }

    if total_parts == 0 {
        return LaneSizing {
            lane: None,
            small_reserve_units: 0,
            small_requests: 0,
            large_workers: 0,
        };
    }

    let max_buffers = usize::try_from(pool.buffers_of(min_large_part)).unwrap_or(usize::MAX);
    let large_workers = max_buffers
        .min(connections.saturating_mul(2))
        .min(total_parts)
        .max(1);
    let part_slots = Arc::new(Semaphore::new(
        connections.saturating_add(connections.div_ceil(4)).max(1),
    ));

    if small_units.is_empty() {
        return LaneSizing {
            lane: Some(Arc::new(LargeLane {
                buffers: None,
                #[cfg(feature = "gcs-grpc")]
                buffer_limit: None,
                requests: None,
                part_slots: Some(part_slots),
            })),
            small_reserve_units: 0,
            small_requests: 0,
            large_workers,
        };
    }

    let small_requests = options.small_streams.get().min(connections / 4);
    let requests = (small_requests > 0).then(|| LaneCap::new(connections));
    small_units.sort_unstable_by(|a, b| b.cmp(a));
    let max_small_units = small_units[0];
    if max_small_units == 0 || total_units < max_large_units.saturating_add(max_small_units) {
        // pool holds less than one largest part + one largest single PUT: share fairly via FIFO
        return LaneSizing {
            lane: Some(Arc::new(LargeLane {
                buffers: None,
                #[cfg(feature = "gcs-grpc")]
                buffer_limit: None,
                requests,
                part_slots: Some(part_slots),
            })),
            small_reserve_units: 0,
            small_requests,
            large_workers,
        };
    }

    let top_small_units: u64 = small_units
        .iter()
        .take(options.small_streams.get())
        .copied()
        .fold(0u64, u64::saturating_add);
    let max_reserve = total_units - max_large_units;
    let quarter = total_units / 4;
    let small_reserve_units = top_small_units
        .min(quarter)
        .max(max_small_units)
        .min(max_reserve);
    let large_cap_units = total_units - small_reserve_units;
    let buffers = Arc::new(Semaphore::new(
        usize::try_from(large_cap_units)
            .unwrap_or(usize::MAX)
            .min(Semaphore::MAX_PERMITS),
    ));
    LaneSizing {
        lane: Some(Arc::new(LargeLane {
            buffers: Some(buffers),
            #[cfg(feature = "gcs-grpc")]
            buffer_limit: Some(large_cap_units),
            requests,
            part_slots: Some(part_slots),
        })),
        small_reserve_units,
        small_requests,
        large_workers,
    }
}

/// Splits a prepared plan into immediately ready large jobs (LPT order), immediately ready
/// small jobs (plan order), and hash-ahead units (large units LPT first, then small units)
fn partition_work(prepared: &PreparedUploadPlan) -> (Vec<LargeJob>, Vec<ReadyJob>, Vec<HashUnit>) {
    let mut ready_large = Vec::new();
    let mut ready_small = Vec::new();
    let mut hash_units = Vec::new();
    let mut in_meta_group = vec![false; prepared.jobs.len()];

    for (group_index, group) in prepared.whole_files.iter().enumerate() {
        if let PreparedWholeFileMode::Metadata { key } = &group.mode {
            let mut group_jobs = Vec::with_capacity(group.jobs.len());
            for &job_idx in &group.jobs {
                in_meta_group[job_idx] = true;
                group_jobs.push((job_idx, prepared.jobs[job_idx].clone()));
            }
            hash_units.push(HashUnit::WholeFileGroup {
                group_index,
                key: key.clone(),
                jobs: group_jobs,
                bytes: group.file_size,
            });
        }
    }

    for (index, job) in prepared.jobs.iter().enumerate() {
        if in_meta_group[index] {
            continue;
        }
        let whole_tree =
            prepared.job_whole_file[index].and_then(|g| match &prepared.whole_files[g].mode {
                PreparedWholeFileMode::Report { tree } => Some(*tree),
                PreparedWholeFileMode::Metadata { .. } => None,
            });
        if let Some(key) = job.job().digest.metadata_key() {
            hash_units.push(HashUnit::SingleJob {
                index,
                prepared: Box::new(job.clone()),
                key: key.clone(),
                whole_tree,
                bytes: job.job().source.len(),
            });
            continue;
        }
        let ready = ReadyJob {
            index,
            prepared: job.clone(),
            metadata: job.job().metadata.clone(),
            hashed_ahead: None,
            whole_tree,
            hash_alloc: None,
        };
        match ready.prepared.method() {
            UploadMethod::Single => ready_small.push(ready),
            UploadMethod::Multipart { .. }
            | UploadMethod::Sharded { .. }
            | UploadMethod::Composed { .. }
            | UploadMethod::Resumable { .. } => ready_large.push(LargeJob::File(Box::new(ready))),
        }
    }
    for (offset, growing) in prepared.growing.iter().enumerate() {
        ready_large.push(LargeJob::Growing {
            index: prepared.jobs.len() + offset,
            prepared: Box::new(growing.clone()),
        });
    }

    // largest first (LPT), deterministic tie-break by original plan index
    ready_large.sort_by(|a, b| {
        b.lpt_len()
            .cmp(&a.lpt_len())
            .then_with(|| a.index().cmp(&b.index()))
    });

    // hash large units LPT first so big files start uploading ASAP, then small units
    hash_units.sort_by(|a, b| {
        b.is_large()
            .cmp(&a.is_large())
            .then_with(|| b.bytes().cmp(&a.bytes()))
            .then_with(|| a.sort_index().cmp(&b.sort_index()))
    });

    (ready_large, ready_small, hash_units)
}

/// Clears [`PendingHashLarge`] on any exit (normal completion, stop, error or panic) so
/// [`LargeDriver`] never waits on a finished hash-ahead producer
struct ClearPendingOnDrop(Arc<PendingHashLarge>);

impl Drop for ClearPendingOnDrop {
    fn drop(&mut self) {
        self.0.clear();
    }
}

async fn run_hash_ahead(
    units: Vec<HashUnit>,
    budget: Arc<HashAheadBudget>,
    signal: Arc<FailureSignal>,
    large_tx: mpsc::UnboundedSender<LargeJob>,
    small_tx: mpsc::UnboundedSender<ReadyJob>,
    group_precomputed: Arc<Mutex<Vec<Option<Blake3Hex>>>>,
    pending_large_hash: Arc<PendingHashLarge>,
) {
    let _clear_guard = ClearPendingOnDrop(pending_large_hash.clone());
    // `units` is already in hash order: large units LPT first, then small units
    for unit in units {
        if signal.is_stopped() {
            return;
        }
        if !budget.try_admit(unit.bytes()) {
            // let the large lane open ready jobs it held slots back for, so their parts can
            // release the budget this unit waits on
            pending_large_hash.set_stalled(true);
            let admitted = budget.admit(unit.bytes(), &signal).await;
            pending_large_hash.set_stalled(false);
            if !admitted {
                return;
            }
        }
        match unit {
            HashUnit::SingleJob {
                index,
                prepared,
                key,
                whole_tree,
                bytes,
            } => {
                let alloc = HashAllocation::new(budget.clone(), bytes);
                let source = prepared.job().source.clone();
                let sig = signal.clone();
                // a skip check compares this pass's CRC, so the source is not read again for it
                let crc = prepared.job().target.comparison();
                let hashed = tokio::task::spawn_blocking(move || {
                    source.digest_range(crc, Some(sig.stopped_flag()))
                })
                .await
                .map_err(|err| eyre!("the hash-ahead task failed: {err}"))
                .and_then(|res| res)
                .wrap_err_with(|| {
                    format!(
                        "hashing {} ahead of upload",
                        prepared.job().source.path().display()
                    )
                });
                let Some(digest) = (match hashed {
                    Ok(digest) => digest,
                    Err(err) => {
                        signal.trigger(err);
                        return;
                    }
                }) else {
                    return;
                };
                if signal.is_stopped() {
                    return;
                }
                let mut metadata = prepared.job().metadata.clone();
                if let Err(err) = metadata.insert(key.as_str(), &digest.blake3.to_string()) {
                    signal.trigger(err);
                    return;
                }
                let is_single = matches!(prepared.method(), UploadMethod::Single);
                let ready = ReadyJob {
                    index,
                    prepared: *prepared,
                    metadata,
                    hashed_ahead: Some(digest),
                    whole_tree,
                    hash_alloc: Some(alloc),
                };
                if is_single {
                    let _ = small_tx.send(ready);
                } else {
                    let _ = large_tx.send(LargeJob::File(Box::new(ready)));
                }
            }
            HashUnit::WholeFileGroup {
                group_index,
                key,
                mut jobs,
                bytes,
            } => {
                // guard the whole allocation until it is split across the group's ReadyJobs
                let group_guard = HashAllocation::new(budget.clone(), bytes);
                let first_source = jobs[0].1.job().source.clone();
                let mut ranges: Vec<HashRange> = Vec::with_capacity(1 + jobs.len());
                ranges.push(HashRange {
                    range: LocalRange {
                        offset: 0,
                        len: bytes,
                    },
                    crc: UploadChecksum::None,
                });
                let mut per_job_slot: Vec<Option<usize>> = Vec::with_capacity(jobs.len());
                for (_, prepared) in &jobs {
                    if prepared.job().digest.metadata_key().is_some() {
                        per_job_slot.push(Some(ranges.len()));
                        let source = &prepared.job().source;
                        ranges.push(HashRange {
                            range: LocalRange {
                                offset: source.offset(),
                                len: source.len(),
                            },
                            // a skip check compares this pass's CRC, so the range is not read
                            // again for it
                            crc: prepared.job().target.comparison(),
                        });
                    } else {
                        per_job_slot.push(None);
                    }
                }
                let sig = signal.clone();
                let hashed = tokio::task::spawn_blocking(move || {
                    first_source.digest_file_ranges(&ranges, Some(sig.stopped_flag()))
                })
                .await
                .map_err(|err| eyre!("the hash-ahead task failed: {err}"))
                .and_then(|res| res)
                .wrap_err_with(|| {
                    format!(
                        "hashing whole file {} ahead of upload",
                        jobs[0].1.job().source.path().display()
                    )
                });
                let Some(hashes) = (match hashed {
                    Ok(hashes) => hashes,
                    Err(err) => {
                        signal.trigger(err);
                        return;
                    }
                }) else {
                    return;
                };
                if signal.is_stopped() {
                    return;
                }
                let whole_digest = hashes[0].blake3;
                group_precomputed.lock().expect("group hashes lock")[group_index] =
                    Some(whole_digest);

                // hand the budget accounting to each job in the group (they sum to `bytes`)
                group_guard.remaining.store(0, Ordering::Release);
                // order large jobs inside the group LPT first
                let mut prepared_ready: Vec<(bool, ReadyJob)> = Vec::with_capacity(jobs.len());
                for ((index, prepared), slot) in jobs.drain(..).zip(per_job_slot) {
                    let mut metadata = prepared.job().metadata.clone();
                    if let Err(err) = metadata.insert(key.as_str(), &whole_digest.to_string()) {
                        signal.trigger(err);
                        return;
                    }
                    let obj_digest = slot.map(|pos| hashes[pos]);
                    if let (Some(obj_key), Some(digest)) =
                        (prepared.job().digest.metadata_key(), obj_digest)
                        && let Err(err) =
                            metadata.insert(obj_key.as_str(), &digest.blake3.to_string())
                    {
                        signal.trigger(err);
                        return;
                    }
                    let job_bytes = prepared.job().source.len();
                    let is_single = matches!(prepared.method(), UploadMethod::Single);
                    prepared_ready.push((
                        is_single,
                        ReadyJob {
                            index,
                            prepared,
                            metadata,
                            hashed_ahead: obj_digest,
                            whole_tree: None,
                            hash_alloc: Some(HashAllocation::new(budget.clone(), job_bytes)),
                        },
                    ));
                }
                // submit largest ranges first so split parts open in LPT order
                prepared_ready.sort_by(|a, b| {
                    b.1.prepared
                        .job()
                        .source
                        .len()
                        .cmp(&a.1.prepared.job().source.len())
                        .then_with(|| a.1.index.cmp(&b.1.index))
                });
                for (is_single, ready) in prepared_ready {
                    if is_single {
                        let _ = small_tx.send(ready);
                    } else {
                        let _ = large_tx.send(LargeJob::File(Box::new(ready)));
                    }
                }
            }
        }
    }
}

/// Signals failure immediately if a part worker unwinds unexpectedly while sessions are waiting
struct WorkerPanicGuard {
    signal: Arc<FailureSignal>,
    armed: bool,
}

impl Drop for WorkerPanicGuard {
    fn drop(&mut self) {
        if self.armed {
            self.signal
                .trigger(eyre!("upload part worker panicked unexpectedly"));
        }
    }
}

async fn run_large_worker(
    queue: Arc<LargePartQueue>,
    lane: Option<Arc<LargeLane>>,
    signal: Arc<FailureSignal>,
) {
    let mut panic_guard = WorkerPanicGuard {
        signal: signal.clone(),
        armed: true,
    };
    while let Some(task) = queue.pop(&signal).await {
        task.execute(lane.as_deref(), &signal).await;
    }
    panic_guard.armed = false;
}

struct LargeDriver {
    uploader: Uploader,
    queue: Arc<LargePartQueue>,
    signal: Arc<FailureSignal>,
    activity: Arc<PlanActivity>,
    results: Arc<Mutex<Vec<Option<SessionOutput>>>>,
    max_open: usize,
    pending_hash: Arc<PendingHashLarge>,
    /// The large lane's buffer cap, which a session's skip-check reads take like its parts
    lane: Option<Arc<LargeLane>>,
}

impl LargeDriver {
    async fn run(self, mut rx: mpsc::UnboundedReceiver<LargeJob>) {
        let mut open: JoinSet<()> = JoinSet::new();
        let mut heap: BinaryHeap<PendingLarge> = BinaryHeap::new();
        let mut channel_open = true;

        loop {
            if self.signal.is_stopped() {
                break;
            }
            // registered before reading the pending hash jobs, so a change made after the read
            // (a job hashed, the hash stage stalling) still wakes this loop
            let hash_notified = self.pending_hash.notify.notified();
            tokio::pin!(hash_notified);
            hash_notified.as_mut().enable();

            // pull every already-buffered ready job into the LPT heap before picking a slot
            while channel_open {
                match rx.try_recv() {
                    Ok(job) => self.receive(&mut heap, job),
                    Err(mpsc::error::TryRecvError::Disconnected) => channel_open = false,
                    Err(mpsc::error::TryRecvError::Empty) => break,
                }
            }

            // open highest-priority ready jobs whenever a slot is available and not reserved
            // for an even larger multipart job still finishing hash-ahead
            while open.len() < self.max_open && !self.signal.is_stopped() {
                let Some(top) = heap.peek() else {
                    break;
                };
                let reserved = if channel_open {
                    self.pending_hash
                        .count_higher(top.0.lpt_len(), top.0.index())
                } else {
                    0
                };
                if open.len().saturating_add(reserved) >= self.max_open {
                    break;
                }
                let ready = heap.pop().expect("peeked").0;
                self.spawn_session(&mut open, ready);
            }

            if open.is_empty() && heap.is_empty() && !channel_open {
                break;
            }
            if self.signal.is_stopped() {
                break;
            }

            // wait for a session to finish, a newly hashed job to arrive, or a stop signal
            let can_receive = channel_open && open.len() < self.max_open;
            if !open.is_empty() && can_receive {
                tokio::select! {
                    joined = open.join_next() => {
                        if let Some(Err(err)) = joined {
                            self.signal.trigger(eyre!("multipart session task panicked: {err}"));
                        }
                    }
                    job = rx.recv() => match job {
                        None => channel_open = false,
                        Some(ready) => self.receive(&mut heap, ready),
                    },
                    () = hash_notified => {}
                    () = self.signal.wait_stopped() => break,
                }
            } else if !open.is_empty() {
                tokio::select! {
                    joined = open.join_next() => {
                        if let Some(Err(err)) = joined {
                            self.signal.trigger(eyre!("multipart session task panicked: {err}"));
                        }
                    }
                    () = self.signal.wait_stopped() => break,
                }
            } else if channel_open {
                tokio::select! {
                    job = rx.recv() => match job {
                        None => channel_open = false,
                        Some(ready) => self.receive(&mut heap, ready),
                    },
                    () = hash_notified => {}
                    () = self.signal.wait_stopped() => break,
                }
            } else {
                // channel closed and nothing open; next iteration pops remaining heap items
                continue;
            }
        }

        // drain every already-open session so in-flight requests finish and interrupted journals
        // flush cleanly
        while let Some(joined) = open.join_next().await {
            if let Err(err) = joined {
                self.signal
                    .trigger(eyre!("multipart session task panicked: {err}"));
            }
        }
        self.queue.close();
    }

    /// Takes a ready job into the LPT heap; it stops being a pending hashed job only here, so
    /// between the hash stage sending it and this receive it still holds its reserved slot
    fn receive(&self, heap: &mut BinaryHeap<PendingLarge>, job: LargeJob) {
        self.pending_hash.remove(job.index());
        heap.push(PendingLarge(job));
    }

    fn spawn_session(&self, open: &mut JoinSet<()>, job: LargeJob) {
        let open_seq = self.queue.register_session();
        let index = job.index();
        let queue = self.queue.clone();
        let signal = self.signal.clone();
        let results = self.results.clone();
        let session: Pin<Box<dyn Future<Output = Result<SessionRun>> + Send>> = match job {
            LargeJob::File(ready) => {
                let ready = *ready;

                let init = SessionInit {
                    uploader: self.uploader.clone(),
                    prepared: ready.prepared,
                    metadata: ready.metadata,
                    hashed_ahead: ready.hashed_ahead,
                    whole_tree: ready.whole_tree,
                    activity: Some(self.activity.clone()),
                    hash_alloc: ready.hash_alloc,
                };
                if matches!(init.prepared.kind, PreparedKind::Gcs(_)) {
                    Box::pin(gcs::file(init, self.lane.clone(), signal.clone()))
                } else {
                    let UploadMethod::Multipart { plan } = init.prepared.method() else {
                        unreachable!("large S3 file")
                    };
                    Box::pin(run_multipart(
                        init,
                        plan,
                        open_seq,
                        queue.clone(),
                        self.lane.as_ref().and_then(|lane| lane.buffers.clone()),
                        signal.clone(),
                    ))
                }
            }
            LargeJob::Growing { prepared, .. } => {
                let init = GrowingInit {
                    uploader: self.uploader.clone(),
                    prepared: *prepared,
                    activity: Some(self.activity.clone()),
                };
                if matches!(init.prepared.kind, PreparedKind::Gcs(_)) {
                    Box::pin(gcs::growing(init, self.lane.clone(), signal.clone()))
                } else {
                    Box::pin(run_growing(init, open_seq, queue.clone(), signal.clone()))
                }
            }
        };
        open.spawn(async move {
            let outcome = session.await;
            queue.unregister_session(open_seq);
            match outcome {
                Ok(SessionRun::Finished(output)) => {
                    results.lock().expect("results lock")[index] = Some(*output);
                }
                Ok(SessionRun::Interrupted) => {}
                Err(err) => {
                    signal.trigger(err);
                }
            }
        });
    }
}

async fn run_small_driver(
    uploader: Uploader,
    mut rx: mpsc::UnboundedReceiver<ReadyJob>,
    signal: Arc<FailureSignal>,
    activity: Arc<PlanActivity>,
    results: Arc<Mutex<Vec<Option<SessionOutput>>>>,
    small_streams: usize,
    mut requests: Option<SmallRequests>,
) {
    let mut in_flight: JoinSet<()> = JoinSet::new();
    let mut channel_open = true;
    // the reserve is held from before a PUT starts until nothing is in flight and nothing is
    // queued, so back-to-back PUTs never hand it to the large lane in between
    let mut hold = |busy: bool| {
        if let Some(requests) = &mut requests {
            requests.hold(busy);
        }
    };

    loop {
        if signal.is_stopped() {
            break;
        }
        while in_flight.len() < small_streams && channel_open && !signal.is_stopped() {
            let next = match rx.try_recv() {
                Ok(job) => Some(Some(job)),
                Err(mpsc::error::TryRecvError::Disconnected) => Some(None),
                Err(mpsc::error::TryRecvError::Empty) if in_flight.is_empty() => {
                    hold(false);
                    tokio::select! {
                        job = rx.recv() => Some(job),
                        () = signal.wait_stopped() => None,
                    }
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
            };
            match next {
                None => break,
                Some(None) => {
                    channel_open = false;
                    break;
                }
                Some(Some(ready)) => {
                    hold(true);
                    spawn_small_job(
                        &mut in_flight,
                        ready,
                        uploader.clone(),
                        signal.clone(),
                        activity.clone(),
                        results.clone(),
                    );
                }
            }
        }

        if in_flight.is_empty() {
            if !channel_open || signal.is_stopped() {
                break;
            }
            continue;
        }

        hold(true);
        if in_flight.len() < small_streams && channel_open {
            tokio::select! {
                joined = in_flight.join_next() => {
                    if let Some(Err(err)) = joined {
                        signal.trigger(eyre!("small upload task panicked: {err}"));
                    }
                }
                job = rx.recv() => match job {
                    None => channel_open = false,
                    Some(ready) => {
                        if !signal.is_stopped() {
                            spawn_small_job(
                                &mut in_flight,
                                ready,
                                uploader.clone(),
                                signal.clone(),
                                activity.clone(),
                                results.clone(),
                            );
                        }
                    }
                },
                () = signal.wait_stopped() => break,
            }
        } else {
            tokio::select! {
                joined = in_flight.join_next() => {
                    if let Some(Err(err)) = joined {
                        signal.trigger(eyre!("small upload task panicked: {err}"));
                    }
                }
                () = signal.wait_stopped() => break,
            }
        }
    }

    // drain every already-started PUT
    while let Some(joined) = in_flight.join_next().await {
        if let Err(err) = joined {
            signal.trigger(eyre!("small upload task panicked: {err}"));
        }
    }
}

fn spawn_small_job(
    in_flight: &mut JoinSet<()>,
    ready: ReadyJob,
    uploader: Uploader,
    signal: Arc<FailureSignal>,
    activity: Arc<PlanActivity>,
    results: Arc<Mutex<Vec<Option<SessionOutput>>>>,
) {
    let index = ready.index;
    let init = SessionInit {
        uploader,
        prepared: ready.prepared,
        metadata: ready.metadata,
        hashed_ahead: ready.hashed_ahead,
        whole_tree: ready.whole_tree,
        activity: Some(activity),
        hash_alloc: ready.hash_alloc,
    };
    in_flight.spawn(async move {
        let run = match init.prepared.kind {
            PreparedKind::S3(_) => run_single_put(init, signal.clone()).await,
            PreparedKind::Gcs(_) => gcs::file(init, None, signal.clone()).await,
        };
        match run {
            Ok(SessionRun::Finished(output)) => {
                results.lock().expect("results lock")[index] = Some(*output);
            }
            Ok(SessionRun::Interrupted) => {}
            Err(err) => {
                signal.trigger(err);
            }
        }
    });
}

fn build_whole_file_reports(
    prepared: &PreparedUploadPlan,
    outputs: &[SessionOutput],
    precomputed_groups: &[Option<Blake3Hex>],
) -> Result<Vec<WholeFileDigestReport>> {
    let mut reports = Vec::with_capacity(prepared.whole_files.len());
    for (group_index, group) in prepared.whole_files.iter().enumerate() {
        // a skipped object's file-relative hashes come from the read that compared its CRC, so
        // a group of skipped and uploaded ranges still has every part hash
        let all_stored = group
            .jobs
            .iter()
            .all(|&idx| outputs[idx].report.outcome.holds_source());
        let blake3 = if !all_stored {
            None
        } else {
            match &group.mode {
                PreparedWholeFileMode::Metadata { .. } => precomputed_groups[group_index],
                PreparedWholeFileMode::Report { tree } => {
                    let expected = usize::try_from(tree.parts())
                        .map_err(|_| eyre!("whole-file part count exceeds usize"))?;
                    let mut by_index: BTreeMap<u64, PartHash> = BTreeMap::new();
                    let mut unavailable = false;
                    for &job_idx in &group.jobs {
                        match &outputs[job_idx].file_hashes {
                            Some(hashes) => {
                                for &(part_idx, hash) in hashes {
                                    by_index.insert(part_idx, hash);
                                }
                            }
                            None => {
                                unavailable = true;
                                break;
                            }
                        }
                    }
                    if unavailable {
                        None
                    } else {
                        if by_index.len() != expected {
                            bail!(
                                "whole-file BLAKE3 report for {} expected {expected} part hashes, got {}",
                                group.source.display(),
                                by_index.len()
                            );
                        }
                        let mut ordered = Vec::with_capacity(expected);
                        for i in 0..tree.parts() {
                            let hash = by_index.get(&i).copied().ok_or_else(|| {
                                eyre!(
                                    "whole-file BLAKE3 report for {} is missing part {i}",
                                    group.source.display()
                                )
                            })?;
                            ordered.push(hash);
                        }
                        Some(tree.finish(&ordered)?)
                    }
                }
            }
        };
        reports.push(WholeFileDigestReport {
            source: group.source.clone(),
            size: group.file_size,
            jobs: group.jobs.clone(),
            blake3,
        });
    }
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use futures::FutureExt as _;

    use super::*;

    /// The part `queue` hands a worker now; every pop here has a part or the close ready, so
    /// one that would wait fails the test instead of hanging it
    fn pop_now<T>(queue: &LargePartQueue<T>, signal: &FailureSignal) -> Option<T> {
        queue
            .pop(signal)
            .now_or_never()
            .expect("the pop would have waited")
    }

    #[test]
    fn workers_pop_the_oldest_open_session_first_whatever_was_queued_first() {
        let queue: LargePartQueue<&str> = LargePartQueue::new();
        let signal = FailureSignal::new();
        let oldest = queue.register_session();
        let younger = queue.register_session();
        // the younger session queues first, as when the older one is slower to create
        queue.enqueue_parts(younger, vec!["younger-1", "younger-2"]);
        assert_eq!(pop_now(&queue, &signal), Some("younger-1"));
        queue.enqueue_parts(oldest, vec!["oldest-1", "oldest-2"]);
        assert_eq!(pop_now(&queue, &signal), Some("oldest-1"));
        assert_eq!(pop_now(&queue, &signal), Some("oldest-2"));
        // a session opened later never goes ahead of an older one with parts left
        let newest = queue.register_session();
        queue.enqueue_parts(newest, vec!["newest-1"]);
        assert_eq!(pop_now(&queue, &signal), Some("younger-2"));
        assert_eq!(pop_now(&queue, &signal), Some("newest-1"));

        // cancelled parts are never popped, and a closed queue ends its workers
        queue.enqueue_parts(oldest, vec!["cancelled"]);
        assert_eq!(queue.cancel_pending(oldest), 1);
        queue.close();
        assert_eq!(pop_now(&queue, &signal), None);
    }

    #[test]
    fn the_hash_budget_admits_any_unit_while_at_most_the_limit_waits() {
        let budget = HashAheadBudget::new(8);
        // with nothing waiting a unit larger than the budget is admitted
        assert!(budget.try_admit(10));
        // over the budget nothing is admitted, small or large, so a small unit never waits
        // behind a large one that is itself waiting
        assert!(!budget.try_admit(1));
        assert!(!budget.try_admit(100));
        // back at the budget any unit is admitted again, before the last one has uploaded:
        // the waiting bytes reach at most the budget plus that unit
        budget.release(2);
        assert!(budget.try_admit(100));
        assert_eq!(*budget.in_flight.lock().unwrap(), 108);
        assert!(!budget.try_admit(1));
        budget.release(108);
        assert!(budget.try_admit(3));
        assert!(budget.try_admit(5));
        assert!(budget.try_admit(1));
        assert_eq!(*budget.in_flight.lock().unwrap(), 9);
        assert!(!budget.try_admit(0));
    }
}

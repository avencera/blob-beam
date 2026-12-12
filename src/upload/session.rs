//! One object's upload protocol state machine: the single `PutObject` path, the multipart path
//! with its journal, and the recovery around them (resume from the journal, reply
//! classification, `InvalidPart` reconcile, restart after a conditional conflict, abort,
//! cleanup after a lost `CreateMultipartUpload` reply, the `HeadObject` proof after an
//! ambiguous reply, and the skip check of [`Overwrite::IfChecksumDiffers`])
//!
//! Multipart parts are dispatched through the shared [`LargePartQueue`] in
//! [`crate::upload::scheduler`], so both single-object [`Uploader::upload`] and bulk
//! [`Uploader::upload_plan`] run on one engine

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use eyre::{Result, WrapErr, bail, eyre};
use futures::StreamExt;
use http::{HeaderMap, HeaderValue, StatusCode};
use tokio::sync::{Semaphore, mpsc};

use crate::checksum::{CRC64NVME_HEADER, Crc64Nvme};
use crate::pool::PoolBuffer;
use crate::retry::{AttemptError, GaveUp, RetryNotice, retry_until};
use crate::s3proto::{
    ChecksumType, CompletePart, ETag, ListedPart, PartNumber, S3Reply, S3Timestamp, UploadId,
    VersionId, complete_multipart_upload_body, parse_complete_multipart_upload,
    parse_initiate_multipart_upload, parse_list_parts,
};
use crate::source::Auth;
use crate::transport::{
    LaneCap, ObjectReply, RequestSlot, SendProgress, WriteBody, WriteMethod, WriteResponse,
};
use crate::types::{Blake3Hex, RedactedUrl, Sha256Hex};
use crate::upload::digest::{PartHash, PartTree, RangeDigest};
use crate::upload::file::{ActiveFile, ReadMode};
use crate::upload::growing::GrowingOrigin;
use crate::upload::journal::{
    Binding, CreateWindow, FullParts, Journal, Loaded, PartRecord, Record, Stage,
};
use crate::upload::limits::{ChecksumMode, MAX_PARTS, Overwrite, PartPlan, PayloadSigning};
use crate::upload::listing::{AbortOutcome, S3BucketTarget, without_upload_id};
use crate::upload::metadata::{ObjectMetadata, WriteMarker};
use crate::upload::scheduler::{
    FailureSignal, HashAllocation, LargeLane, LargePartQueue, PlanActivity, SessionOutput,
};
use crate::upload::target::{ObjectUrls, RemoteObjectInfo, S3ObjectTarget};
use crate::upload::{
    Confirmation, MAX_RESTARTS, PreparedUpload, UploadEvent, UploadLeftOpen, UploadMethod,
    UploadOutcome, UploadReport, Uploader,
};

mod stream;
/// One part awaiting execution by the global large-lane worker pool
pub(super) struct PartTask {
    pub(super) session: Arc<Session>,
    pub(super) upload: UploadId,
    pub(super) spec: PartSpec,
    pub(super) reply: mpsc::UnboundedSender<PartResult>,
}

/// Outcome of one part dispatched on the global large-lane worker pool
pub(super) enum PartResult {
    Ack(PartAck),
    Failed(eyre::Report),
    Stopped,
}

impl PartTask {
    pub(super) async fn execute(self, lane: Option<&LargeLane>, signal: &FailureSignal) {
        let result = self
            .session
            .execute_part(&self.upload, self.spec, lane, signal)
            .await;
        if matches!(result, PartResult::Failed(_)) {
            signal.stop_only();
        }
        let _ = self.reply.send(result);
    }
}

pub(crate) use stream::{GrowingInit, WriterMsg, run_growing, start_writer};

/// The largest `ListParts` page body read (1,000 parts of a few hundred bytes each)
const LIST_PARTS_LIMIT: usize = 4 << 20;

/// How far outside the journaled Create attempts an upload of the same key still counts as one
/// a lost Create reply may have left: the store stamps `Initiated` with its own clock, which
/// can be off from this one
const ORPHAN_CLOCK_SLACK: Duration = Duration::from_secs(60);

/// `ListMultipartUploads` pages read when looking for such uploads of one key
const ORPHAN_LIST_PAGES: usize = 10;

/// How a part's bytes enter the object's BLAKE3
#[derive(Clone, Copy)]
enum Hashing {
    None,
    /// The bytes are the whole object
    Whole,
    /// The bytes are part `index` (0-based) of this tree
    Part {
        tree: PartTree,
        index: u64,
    },
    /// The bytes are part `index` (0-based) of parts of `part_size` in an object known to have
    /// more than one part, whose total length is not known yet (a stream)
    Subtree {
        part_size: u64,
        index: u64,
    },
}

impl Hashing {
    fn hash(self, bytes: &[u8]) -> Option<PartHash> {
        match self {
            Self::None => None,
            Self::Whole => Some(PartHash::whole(bytes)),
            Self::Part { tree, index } => Some(tree.hash_part(index, bytes)),
            Self::Subtree { part_size, index } => {
                Some(PartTree::hash_subtree(part_size, index, bytes))
            }
        }
    }
}

/// One part as the shared queue runs it: where its bytes are and how they are hashed
#[derive(Clone, Copy)]
pub(super) struct PartSpec {
    number: PartNumber,
    offset: u64,
    len: u64,
    hashing: Hashing,
    whole_hashing: WholeHashing,
}

/// What a session writes and how, whatever its bytes come from
#[derive(Clone, Debug)]
pub(super) struct ObjectSpec {
    pub(super) target: S3ObjectTarget,
    pub(super) overwrite: Overwrite,
    /// Whether the object's BLAKE3 is computed from part buffers ([`crate::upload::ContentDigest::Report`])
    pub(super) reporting: bool,
    pub(super) checksum: ChecksumMode,
}

/// Where a session's bytes come from
#[derive(Clone)]
pub(super) enum Origin {
    /// A range of a closed file, journaled so a later run resumes it
    File(ActiveFile),
    /// A file another task is still appending to; never journaled
    Growing(GrowingOrigin),
    /// Bytes an [`crate::upload::UploadWriter`] handed over in part buffers; once a part is sent
    /// they are gone, so nothing can be read again
    Stream,
}

impl Origin {
    fn path(&self) -> Option<&Path> {
        match self {
            Self::File(file) => Some(file.source().path()),
            Self::Growing(growing) => Some(growing.path()),
            Self::Stream => None,
        }
    }

    /// Where the object starts in its file
    fn offset(&self) -> u64 {
        match self {
            Self::File(file) => file.source().offset(),
            Self::Growing(_) | Self::Stream => 0,
        }
    }

    /// The buffer a read of `len` bytes needs (more than `len` for a direct read's tail)
    fn buffer_len(&self, len: u64) -> u64 {
        match self {
            Self::File(file) => file.buffer_len(len),
            Self::Growing(_) | Self::Stream => len,
        }
    }

    /// Reads `len` bytes at object offset `offset` into `buffer`, which is
    /// [`Origin::buffer_len`] long, blocking
    fn read_into(&self, buffer: &mut PoolBuffer, offset: u64, len: u64) -> Result<()> {
        match self {
            Self::File(file) => file.read_into(buffer, offset, len),
            Self::Growing(growing) => growing.read_into(buffer, offset, len),
            Self::Stream => {
                bail!("a streamed part is gone once sent, so it cannot be read again")
            }
        }
    }

    /// How the bytes are read: `None` for a stream, which is not read at all
    fn read_mode(&self) -> Option<ReadMode> {
        match self {
            Self::File(file) => Some(file.mode()),
            Self::Growing(_) => Some(ReadMode::Buffered),
            Self::Stream => None,
        }
    }

    /// Drops whatever buffered reads left in the page cache, once the upload is over; blocking
    fn drop_cache(&self) {
        match self {
            Self::File(file) => file.drop_cache(),
            Self::Growing(growing) => growing.drop_cache(),
            Self::Stream => {}
        }
    }

    /// Fails if the bytes on disk may no longer be the ones sent
    fn check_unchanged(&self) -> Result<()> {
        match self {
            Self::File(file) => file.source().check_unchanged(),
            Self::Growing(growing) => growing.check_unchanged(),
            Self::Stream => Ok(()),
        }
    }
}

/// The object's length and how it is sent; a stream's is known only at its end
#[derive(Clone, Copy)]
pub(super) struct Shape {
    pub(super) len: u64,
    pub(super) method: UploadMethod,
}

/// How a buffer's bytes enter a whole-file [`PartTree`] (file-relative offsets)
#[derive(Clone, Copy)]
enum WholeHashing {
    None,
    /// One part at file-relative `index` (0-based)
    Part {
        tree: PartTree,
        index: u64,
        /// When true, the object-relative `PartHash` is bit-for-bit identical and can be reused
        reuse_object_hash: bool,
    },
    /// A single-PUT range at aligned `base_index` covering one or more `tree.part_size()` leaves
    Range {
        tree: PartTree,
        base_index: u64,
    },
}

/// Bytes read from the source, with what their requests need computed up front
struct Chunk {
    bytes: Bytes,
    crc: Option<Crc64Nvme>,
    sha256: Option<Sha256Hex>,
    blake3: Option<PartHash>,
    /// File-relative subtree hashes: 1 entry for a multipart part, >=1 for a single-PUT range
    /// inside a [`crate::upload::WholeFileDigestMode::Report`] group
    file_hashes: Vec<(u64, PartHash)>,
}

impl Chunk {
    /// The request body; cheap, so every attempt takes a fresh one
    fn body(&self) -> WriteBody {
        match self.sha256 {
            Some(digest) => WriteBody::with_sha256(self.bytes.clone(), digest),
            None => WriteBody::unsigned(self.bytes.clone()),
        }
    }
}

/// What a filled buffer needs computed before it is sent
struct ChunkDigests {
    checksummed: bool,
    signed: bool,
    hashing: Hashing,
    whole_hashing: WholeHashing,
}

impl ChunkDigests {
    /// Checksums and hashes `buffer`, blocking
    fn chunk(self, buffer: PoolBuffer) -> Chunk {
        let frozen = buffer.freeze();
        let bytes = &frozen[..];
        let crc = self.checksummed.then(|| Crc64Nvme::of(bytes));
        let sha256 = self.signed.then(|| Sha256Hex::digest(bytes));
        let blake3 = self.hashing.hash(bytes);
        let file_hashes = match self.whole_hashing {
            WholeHashing::None => Vec::new(),
            WholeHashing::Part {
                tree,
                index,
                reuse_object_hash,
            } => {
                let hash = if reuse_object_hash {
                    blake3.expect("object hash computed")
                } else {
                    tree.hash_part(index, bytes)
                };
                vec![(index, hash)]
            }
            WholeHashing::Range { tree, base_index } => {
                if bytes.is_empty() {
                    vec![(base_index, tree.hash_part(base_index, bytes))]
                } else {
                    let step =
                        usize::try_from(tree.part_size()).expect("whole-file part size fits usize");
                    bytes
                        .chunks(step)
                        .enumerate()
                        .map(|(i, slice)| {
                            let idx = base_index + i as u64;
                            (idx, tree.hash_part(idx, slice))
                        })
                        .collect()
                }
            }
        };
        Chunk {
            bytes: frozen,
            crc,
            sha256,
            blake3,
            file_hashes,
        }
    }
}

/// A part the store acknowledged
#[derive(Clone, Debug)]
pub(super) struct PartAck {
    pub(super) number: PartNumber,
    pub(super) etag: ETag,
    pub(super) crc: Option<Crc64Nvme>,
    pub(super) size: u64,
    pub(super) blake3: Option<PartHash>,
    pub(super) file_blake3: Option<PartHash>,
}

impl PartAck {
    fn record(&self) -> PartRecord {
        PartRecord {
            number: self.number,
            etag: self.etag.clone(),
            size: self.size,
            crc64nvme: self.crc,
            blake3: self.blake3,
            file_blake3: self.file_blake3,
        }
    }

    fn from_record(record: PartRecord) -> Self {
        Self {
            number: record.number,
            etag: record.etag,
            crc: record.crc64nvme,
            size: record.size,
            blake3: record.blake3,
            file_blake3: record.file_blake3,
        }
    }
}

/// What a `PutObject` reply means
enum PutStep {
    Created {
        etag: ETag,
        version_id: Option<VersionId>,
    },
    Conflict,
    Ambiguous(String),
}

/// What a `CompleteMultipartUpload` reply means, once transient failures are retried
enum CompleteStep {
    Done {
        etag: ETag,
        version_id: Option<VersionId>,
    },
    Conflict,
    Restart(String),
    InvalidPart,
    Ambiguous(String),
}

/// Result of dispatching a batch of parts through the global queue
enum SendPartsOutcome {
    AllAcked(Vec<PartAck>),
    /// This session's own part or journal flush failed
    OwnError(eyre::Report),
    /// Another job in the plan failed fatally; in-flight parts have drained and been journaled
    Interrupted,
}

/// Where one multipart upload ID ended up
enum Drive {
    Done(UploadOutcome),
    Conflict,
    Restart(String),
    /// Interrupted by another job's fatal error in the same plan; journal kept for resume
    Interrupted,
    /// A Complete reply left open whether the object is this write, which has this whole CRC
    Ambiguous {
        reason: String,
        whole: Option<Crc64Nvme>,
    },
    Failed {
        error: eyre::Report,
        completing: Completing,
    },
}

/// Whether a failed upload's Complete may still have been applied
enum Completing {
    /// No Complete was sent, or its replies were definite
    No,
    /// Complete attempts all failed without a definite reply; the object, if it landed, has
    /// this whole CRC
    Maybe(Option<Crc64Nvme>),
}

/// What `HeadObject` says about whether the object is this write
enum Proof {
    /// It is, so the write landed
    Ours(UploadOutcome),
    /// No object, or another write's
    NotOurs(String),
    /// HEAD failed, so nothing is known
    Unreadable(String),
}

/// A stored object that [`Overwrite::IfChecksumDiffers`] compares the source with: it has the
/// source's size, every metadata entry this upload attaches, and a full-object CRC-64/NVME
struct Stored {
    etag: ETag,
    crc: Crc64Nvme,
    version_id: Option<VersionId>,
}

impl Stored {
    /// The outcome once the source's CRC equals the stored one
    fn skipped(self) -> UploadOutcome {
        UploadOutcome::Skipped {
            etag: self.etag,
            crc64nvme: self.crc,
            version_id: self.version_id,
        }
    }
}

/// What one read of a multipart source gave for its skip check
struct Scan {
    crc: Crc64Nvme,
    /// The object's BLAKE3, for a [`crate::upload::ContentDigest::Report`]
    blake3: Option<Blake3Hex>,
    /// File-relative part hashes, in a [`crate::upload::WholeFileDigestMode::Report`] group
    file_hashes: Vec<(u64, PartHash)>,
}

/// One part of a [`Scan`]
struct ScannedPart {
    crc: Crc64Nvme,
    len: u64,
    blake3: Option<PartHash>,
    file_hash: Option<(u64, PartHash)>,
}

/// Where a multipart run starts, from the journal
enum Start {
    /// A new upload; Create attempts of an earlier run in `orphans` may have left uploads of
    /// this key
    Fresh { orphans: Option<CreateWindow> },
    /// The journaled upload, with the parts it acknowledged
    Resume {
        upload: UploadId,
        parts: Vec<PartRecord>,
        orphans: Option<CreateWindow>,
    },
    /// The journaled upload, whose Complete may have been sent with these parts
    Completing { upload: UploadId, parts: FullParts },
    /// A stream's upload, whose parts this run has just sent and the store acknowledged
    Sent {
        upload: UploadId,
        acks: Vec<PartAck>,
    },
}

/// What `ListParts` shows of a journaled upload
enum Listed {
    /// `NoSuchUpload`: completed or aborted
    Gone,
    Parts(BTreeMap<PartNumber, ListedPart>),
}

/// Outcome of running one session inside the scheduler
pub(super) enum SessionRun {
    Finished(Box<SessionOutput>),
    /// Interrupted by another job's fatal failure; multipart journals were flushed and kept
    Interrupted,
}

/// A session's place in the shared part queue
#[derive(Clone, Copy)]
pub(super) struct PartQueue<'a> {
    pub(super) open_seq: u64,
    pub(super) queue: &'a Arc<LargePartQueue>,
}

/// Shared scheduler context passed through a multipart session's part-dispatching calls
struct MultipartCtx<'a> {
    /// Where parts are (re)sent; `None` for a stream, whose bytes cannot be read again, so a
    /// restart or an `InvalidPart` resend is impossible
    parts: Option<PartQueue<'a>>,
    signal: &'a Arc<FailureSignal>,
}

/// Which wire counter tracks this write request
#[derive(Clone, Copy)]
enum TrackKind<'a> {
    Control,
    /// A part, holding a slot in the large lane's request cap when its plan has one
    Part(Option<&'a Arc<LaneCap>>),
    Put,
}

#[derive(Default)]
struct Stats {
    sent: Arc<AtomicU64>,
    confirmed: AtomicU64,
    retries: AtomicU64,
    restarts: AtomicU32,
    resent: AtomicU32,
    resumed: AtomicU32,
}

/// The journal of a multipart run and the record it last wrote (or will write)
struct Ledger {
    journal: Journal,
    record: Mutex<Record>,
    dirty: AtomicBool,
}

impl Ledger {
    /// Moves to `stage`, to be written by the next [`Ledger::flush`] or transition
    fn replace(&self, stage: Stage) {
        self.record.lock().expect("journal lock").stage = stage;
        self.dirty.store(true, Ordering::Relaxed);
    }

    /// Moves to `stage` and writes it durably before returning
    async fn transition(&self, stage: Stage) -> Result<()> {
        let snapshot = {
            let mut record = self.record.lock().expect("journal lock");
            record.stage = stage;
            self.dirty.store(false, Ordering::Relaxed);
            record.clone()
        };
        self.journal.save(&snapshot).await
    }

    /// Records an acknowledged part, to be written by the next [`Ledger::flush`]
    fn ack(&self, ack: &PartAck) {
        let mut record = self.record.lock().expect("journal lock");
        if let Stage::Initiated { parts, .. } | Stage::Completing { parts, .. } = &mut record.stage
        {
            parts.retain(|part| part.number != ack.number);
            parts.push(ack.record());
            parts.sort_by_key(|part| part.number);
            self.dirty.store(true, Ordering::Relaxed);
        }
    }

    fn orphans_cleaned(&self) {
        let mut record = self.record.lock().expect("journal lock");
        if let Stage::Initiated { orphans, .. } = &mut record.stage {
            *orphans = None;
            self.dirty.store(true, Ordering::Relaxed);
        }
    }

    /// Writes acknowledgments recorded since the last write
    async fn flush(&self) -> Result<()> {
        if !self.dirty.swap(false, Ordering::Relaxed) {
            return Ok(());
        }
        let snapshot = self.record.lock().expect("journal lock").clone();
        self.journal.save(&snapshot).await
    }
}

/// Parameters shared by single-PUT and multipart sessions
pub(super) struct SessionInit {
    pub(super) uploader: Uploader,
    pub(super) prepared: PreparedUpload,
    pub(super) metadata: ObjectMetadata,
    pub(super) hashed_ahead: Option<RangeDigest>,
    pub(super) whole_tree: Option<PartTree>,
    pub(super) activity: Option<Arc<PlanActivity>>,
    pub(super) hash_alloc: Option<HashAllocation>,
}

/// Everything a [`Session`] is built from
struct SessionParts {
    uploader: Uploader,
    spec: ObjectSpec,
    origin: Origin,
    shape: Option<Shape>,
    metadata: ObjectMetadata,
    hashed_ahead: Option<RangeDigest>,
    whole_tree: Option<PartTree>,
    activity: Option<Arc<PlanActivity>>,
    hash_alloc: Option<HashAllocation>,
    marker: WriteMarker,
    ledger: Option<Ledger>,
}

impl SessionParts {
    /// A closed-file session from `init`, reading through the activated `file`
    fn file(
        init: SessionInit,
        file: ActiveFile,
        marker: WriteMarker,
        ledger: Option<Ledger>,
    ) -> Self {
        let shape = Shape {
            len: file.source().len(),
            method: init.prepared.method,
        };
        Self {
            spec: init.prepared.kind.s3().clone(),
            uploader: init.uploader,
            origin: Origin::File(file),
            shape: Some(shape),
            metadata: init.metadata,
            hashed_ahead: init.hashed_ahead,
            whole_tree: init.whole_tree,
            activity: init.activity,
            hash_alloc: init.hash_alloc,
            marker,
            ledger,
        }
    }
}

pub(super) struct Session {
    uploader: Uploader,
    spec: ObjectSpec,
    /// Where the bytes come from (an activated fd-bound file range, a growing file, or a stream)
    origin: Origin,
    /// Set at the start for a closed file, and once its length is final for a stream
    shape: OnceLock<Shape>,
    /// Effective user metadata (job metadata plus any computed `Metadata` BLAKE3 entries)
    metadata: ObjectMetadata,
    /// The object's BLAKE3 when `ContentDigest::Metadata` hashed it ahead, with its
    /// CRC-64/NVME when that pass also took it for a skip check
    hashed_ahead: Option<RangeDigest>,
    /// File-level BLAKE3 tree when this object is in a `WholeFileDigestMode::Report` group
    whole_tree: Option<PartTree>,
    activity: Option<Arc<PlanActivity>>,
    hash_alloc: Option<HashAllocation>,
    urls: ObjectUrls,
    marker: WriteMarker,
    stats: Stats,
    progress: SendProgress,
    ledger: Option<Ledger>,
    /// Set once this run aborted its current upload (or found it gone), so the journal holds
    /// nothing left to resume
    abandoned: AtomicBool,
    /// Set while the outcome rests on a `HeadObject` that failed, so whether a Complete landed
    /// is still open: the journal stays for the next run to check again
    undecided: AtomicBool,
    /// The parts a Complete (or a HEAD proof) used last, for the BLAKE3 report
    completed_parts: Mutex<Vec<PartAck>>,
    /// The object's BLAKE3 from a single `PutObject`
    whole_blake3: Mutex<Option<Blake3Hex>>,
    /// File-relative subtree hashes from a single `PutObject` in a whole-file report group
    single_file_hashes: Mutex<Vec<(u64, PartHash)>>,
    /// The multipart upload this run created and has not aborted, for a stream to abort when it
    /// stops early
    open_upload: Mutex<Option<UploadId>>,
}

fn fatal(message: String) -> AttemptError {
    AttemptError::fatal(eyre!(message))
}

fn error_code(response: &WriteResponse) -> Option<String> {
    response
        .s3_error()
        .map(|error| error.code.as_str().to_string())
}

fn etag_of(response: &WriteResponse, what: &str) -> Result<ETag, AttemptError> {
    response
        .header("etag")
        .ok_or_else(|| fatal(format!("{what} reply from {} has no ETag", response.url)))?
        .parse()
        .map_err(AttemptError::Fatal)
}

fn version_of(response: &WriteResponse) -> Result<Option<VersionId>, AttemptError> {
    response
        .header("x-amz-version-id")
        .map(str::parse)
        .transpose()
        .map_err(AttemptError::Fatal)
}

/// Fails when the store echoes a checksum other than the one sent
fn check_echo(
    response: &WriteResponse,
    sent: Option<Crc64Nvme>,
    what: &str,
) -> Result<(), AttemptError> {
    if let (Some(sent), Some(echo)) = (sent, response.header(CRC64NVME_HEADER)) {
        let echo = Crc64Nvme::from_base64(echo).map_err(AttemptError::Fatal)?;
        if echo != sent {
            return Err(fatal(format!(
                "{what}: the store computed CRC64NVME {echo} for a body sent as {sent}"
            )));
        }
    }
    Ok(())
}

fn crc_header(crc: Crc64Nvme) -> HeaderValue {
    HeaderValue::from_str(&crc.to_base64()).expect("base64 is a valid header value")
}

/// The whole object's CRC from its ordered parts
fn combined(acks: &[PartAck]) -> Option<Crc64Nvme> {
    let (first, rest) = acks.split_first()?;
    rest.iter()
        .try_fold(first.crc?, |acc, ack| Some(acc.combine(ack.crc?, ack.size)))
}

/// The whole object's CRC when `acks` are every part of `plan`
fn whole_crc(acks: &[PartAck], plan: &PartPlan) -> Option<Crc64Nvme> {
    (acks.len() == usize::from(plan.count())).then(|| combined(acks))?
}

/// Runs one single-PUT upload
pub(super) async fn run_single_put(
    init: SessionInit,
    signal: Arc<FailureSignal>,
) -> Result<SessionRun> {
    let started = Instant::now();
    let context = {
        let job = &init.prepared.job;
        format!(
            "uploading {} to {}",
            job.source.path().display(),
            job.target
        )
    };
    if signal.is_stopped() {
        return Ok(SessionRun::Interrupted);
    }
    let source = init
        .prepared
        .job
        .source
        .activate_reads(init.prepared.reads)
        .wrap_err(context.clone())?;
    let session = Session::new(SessionParts::file(init, source, WriteMarker::new(), None))
        .wrap_err(context.clone())?;
    let outcome = match session.single(&signal).await {
        Ok(Some(outcome)) => outcome,
        Ok(None) => return Ok(SessionRun::Interrupted),
        Err(err) => return Err(err).wrap_err(context),
    };
    let report = session.report(started, outcome, None);
    let file_hashes = std::mem::take(&mut *session.single_file_hashes.lock().expect("hashes lock"));
    Ok(SessionRun::Finished(Box::new(SessionOutput {
        report,
        file_hashes: Some(file_hashes),
    })))
}

/// Runs one multipart upload using `queue` for part execution; `open_seq` sets its priority in
/// the oldest-open-first part queue
pub(super) async fn run_multipart(
    init: SessionInit,
    plan: PartPlan,
    open_seq: u64,
    queue: Arc<LargePartQueue>,
    large_cap: Option<Arc<Semaphore>>,
    signal: Arc<FailureSignal>,
) -> Result<SessionRun> {
    let started = Instant::now();
    let context = {
        let job = &init.prepared.job;
        format!(
            "uploading {} to {}",
            job.source.path().display(),
            job.target
        )
    };
    if signal.is_stopped() {
        return Ok(SessionRun::Interrupted);
    }
    let source = init
        .prepared
        .job
        .source
        .activate_reads(init.prepared.reads)
        .wrap_err(context.clone())?;
    let journal = Journal::open(&init.uploader.inner.config.state_dir, &init.prepared)
        .wrap_err(context.clone())?;
    let binding = Binding::of(
        &init.prepared,
        &plan,
        init.uploader.inner.config.payload,
        &init.metadata,
    );
    let (marker, start, stale) = match journal.load() {
        Loaded::Missing => (WriteMarker::new(), Start::Fresh { orphans: None }, None),
        Loaded::Unreadable(why) => {
            let stale = format!(
                "ignoring the journal {}: {why}; starting a new upload",
                journal.path().display()
            );
            (
                WriteMarker::new(),
                Start::Fresh { orphans: None },
                Some((stale, None)),
            )
        }
        Loaded::Record(record) => {
            let stale = |why: &str| {
                (
                    WriteMarker::new(),
                    Start::Fresh {
                        orphans: record.stage.orphans(),
                    },
                    Some((
                        format!("{why}; starting a new upload"),
                        record.stage.upload_id().cloned(),
                    )),
                )
            };
            match binding.difference(&record.binding) {
                Some(why) => stale(&format!("{why} since the journaled run")),
                None => match record.stage.clone() {
                    Stage::Creating { attempts } => (
                        record.marker.clone(),
                        Start::Fresh {
                            orphans: Some(attempts),
                        },
                        None,
                    ),
                    Stage::Initiated {
                        upload_id,
                        orphans,
                        parts,
                    } => (
                        record.marker.clone(),
                        Start::Resume {
                            upload: upload_id,
                            parts,
                            orphans,
                        },
                        None,
                    ),
                    Stage::Completing { upload_id, parts } => {
                        match FullParts::of(
                            parts,
                            &plan,
                            init.prepared.kind.s3().checksum,
                            &init.prepared.job.digest,
                        ) {
                            Some(parts) => (
                                record.marker.clone(),
                                Start::Completing {
                                    upload: upload_id,
                                    parts,
                                },
                                None,
                            ),
                            None => stale(
                                "the journaled CompleteMultipartUpload does not list every part as planned",
                            ),
                        }
                    }
                },
            }
        }
    };
    let record = Record::new(
        binding,
        marker.clone(),
        // replaced before the first write
        Stage::Creating {
            attempts: CreateWindow::at(S3Timestamp::now()),
        },
    );
    let ledger = Ledger {
        journal,
        record: Mutex::new(record),
        dirty: AtomicBool::new(false),
    };
    let session = Arc::new(
        Session::new(SessionParts::file(init, source, marker, Some(ledger)))
            .wrap_err(context.clone())?,
    );
    if let Some((reason, old)) = stale {
        session.abandon_stale(reason, old).await;
    }
    if signal.is_stopped() {
        session.settle_journal(false).await;
        return Ok(SessionRun::Interrupted);
    }
    if let Some(stored) = session.stored().await {
        let scan = match session.crc_ahead() {
            Some(crc) => session.origin.check_unchanged().map(|()| {
                Some(Scan {
                    crc,
                    // the report takes the BLAKE3 hashed ahead
                    blake3: None,
                    file_hashes: Vec::new(),
                })
            }),
            None => session.scan(&plan, large_cap.as_ref(), &signal).await,
        };
        match scan {
            Ok(None) => {
                session.settle_journal(false).await;
                return Ok(SessionRun::Interrupted);
            }
            Err(err) => {
                session.settle_journal(false).await;
                return Err(err).wrap_err(context);
            }
            Ok(Some(scan)) if scan.crc == stored.crc => {
                let discarded = session.discard(start).await;
                session.settle_journal(discarded).await;
                return Ok(SessionRun::Finished(Box::new(SessionOutput {
                    report: session.report(started, stored.skipped(), scan.blake3),
                    file_hashes: Some(scan.file_hashes),
                })));
            }
            // another CRC: the upload goes on, reading its parts again
            Ok(Some(_)) => {}
        }
    }
    let ctx = MultipartCtx {
        parts: Some(PartQueue {
            open_seq,
            queue: &queue,
        }),
        signal: &signal,
    };
    let result = session.multipart(&plan, start, &ctx).await;
    match result {
        Ok(Some(outcome)) => {
            session.settle_journal(true).await;
            let blake3 = session
                .multipart_blake3(&plan, &outcome)
                .await
                .wrap_err(context.clone())?;
            let file_hashes = session
                .multipart_file_hashes(&plan, &outcome)
                .await
                .wrap_err(context)?;
            Ok(SessionRun::Finished(Box::new(SessionOutput {
                report: session.report(started, outcome, blake3),
                file_hashes,
            })))
        }
        Ok(None) => {
            // interrupted by another job's fatal error: flush acknowledged parts and keep the
            // journal on disk for resume
            session.settle_journal(false).await;
            Ok(SessionRun::Interrupted)
        }
        Err(err) => {
            session.settle_journal(false).await;
            Err(err).wrap_err(context)
        }
    }
}

/// Parts one session handed to the shared queue, and the replies still owed for them
struct Inflight<'a> {
    parts: PartQueue<'a>,
    /// Dropped by [`Inflight::seal`] once no more parts will be submitted, so the reply channel
    /// closing then means parts were lost
    reply_tx: Option<mpsc::UnboundedSender<PartResult>>,
    /// Submitted parts neither answered nor cancelled
    expected: usize,
    submitted: usize,
    acks: Vec<PartAck>,
    own_error: Option<eyre::Report>,
    cancelled: bool,
}

impl<'a> Inflight<'a> {
    fn new(parts: PartQueue<'a>) -> (Self, mpsc::UnboundedReceiver<PartResult>) {
        let (reply_tx, replies) = mpsc::unbounded_channel();
        (
            Self {
                parts,
                reply_tx: Some(reply_tx),
                expected: 0,
                submitted: 0,
                acks: Vec::new(),
                own_error: None,
                cancelled: false,
            },
            replies,
        )
    }

    fn submit(&mut self, session: &Arc<Session>, upload: &UploadId, specs: Vec<PartSpec>) {
        let Some(reply) = &self.reply_tx else {
            return;
        };
        let tasks: Vec<PartTask> = specs
            .into_iter()
            .map(|spec| PartTask {
                session: session.clone(),
                upload: upload.clone(),
                spec,
                reply: reply.clone(),
            })
            .collect();
        self.expected += tasks.len();
        self.submitted += tasks.len();
        self.parts.queue.enqueue_parts(self.parts.open_seq, tasks);
    }

    fn seal(&mut self) {
        self.reply_tx = None;
    }

    /// Removes this session's parts no worker has started
    fn cancel(&mut self) {
        if !self.cancelled {
            let dropped = self.parts.queue.cancel_pending(self.parts.open_seq);
            self.expected = self.expected.saturating_sub(dropped);
            self.cancelled = true;
        }
    }

    fn fail(&mut self, error: eyre::Report) {
        self.own_error.get_or_insert(error);
        self.cancel();
    }

    /// Takes one reply, journaling an acknowledgment; false once the reply channel closed
    fn on_reply(
        &mut self,
        session: &Session,
        reply: Option<PartResult>,
        signal: &FailureSignal,
    ) -> bool {
        match reply {
            None => {
                if self.expected > 0 {
                    if signal.is_stopped() {
                        self.cancelled = true;
                    } else {
                        signal.stop_only();
                        let expected = self.expected;
                        self.own_error.get_or_insert_with(|| {
                            eyre!(
                                "upload part worker exited before acknowledging {expected} remaining parts"
                            )
                        });
                    }
                }
                return false;
            }
            Some(PartResult::Ack(ack)) => {
                self.expected = self.expected.saturating_sub(1);
                session.journal_ack(&ack);
                self.acks.push(ack);
            }
            Some(PartResult::Stopped) => {
                self.expected = self.expected.saturating_sub(1);
                self.cancel();
            }
            Some(PartResult::Failed(error)) => {
                self.expected = self.expected.saturating_sub(1);
                self.fail(error);
            }
        }
        true
    }

    /// Writes the last acknowledgments and says how the batch ended
    async fn settle(mut self, session: &Session, signal: &FailureSignal) -> SendPartsOutcome {
        if let Err(error) = session.journal_flush().await {
            self.own_error.get_or_insert(error);
        }
        if let Some(error) = self.own_error {
            return SendPartsOutcome::OwnError(error);
        }
        if self.cancelled || signal.is_stopped() {
            return SendPartsOutcome::Interrupted;
        }
        if self.acks.len() != self.submitted {
            signal.stop_only();
            return SendPartsOutcome::OwnError(eyre!(
                "only {} of {} submitted parts were acknowledged",
                self.acks.len(),
                self.submitted
            ));
        }
        self.acks.sort_by_key(|ack| ack.number);
        SendPartsOutcome::AllAcked(self.acks)
    }
}

impl Drop for Session {
    /// Drops what buffered reads left in the page cache once the upload is over, on the
    /// blocking pool: once per upload rather than once per part, since many workers dropping
    /// parts of one file contend on that file's page-cache lock
    fn drop(&mut self) {
        if !self.uploader.inner.config.drop_page_cache
            || self.origin.read_mode() != Some(ReadMode::Buffered)
        {
            return;
        }
        let origin = self.origin.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(move || origin.drop_cache())),
            Err(_) => origin.drop_cache(),
        }
    }
}

impl Session {
    fn new(parts: SessionParts) -> Result<Self> {
        let stats = Stats::default();
        let sent = stats.sent.clone();
        let inner = parts.uploader.inner.clone();
        let shape = OnceLock::new();
        if let Some(known) = parts.shape {
            let _ = shape.set(known);
        }
        Ok(Self {
            urls: ObjectUrls::new(&parts.spec.target)?,
            uploader: parts.uploader,
            spec: parts.spec,
            origin: parts.origin,
            shape,
            metadata: parts.metadata,
            hashed_ahead: parts.hashed_ahead,
            whole_tree: parts.whole_tree,
            activity: parts.activity,
            hash_alloc: parts.hash_alloc,
            marker: parts.marker,
            stats,
            progress: Arc::new(move |bytes| {
                sent.fetch_add(bytes, Ordering::Relaxed);
                inner.bytes_sent.fetch_add(bytes, Ordering::Relaxed);
            }),
            ledger: parts.ledger,
            abandoned: AtomicBool::new(false),
            undecided: AtomicBool::new(false),
            completed_parts: Mutex::new(Vec::new()),
            whole_blake3: Mutex::new(None),
            single_file_hashes: Mutex::new(Vec::new()),
            open_upload: Mutex::new(None),
        })
    }

    fn checksummed(&self) -> bool {
        self.spec.checksum == ChecksumMode::Crc64Nvme
    }

    fn reporting(&self) -> bool {
        self.spec.reporting
    }

    /// The object's length and method; set before anything is sent
    fn shape(&self) -> Shape {
        *self
            .shape
            .get()
            .expect("an object's shape is set before it is sent")
    }

    /// Fixes a stream's length and method once its end is known
    fn set_shape(&self, shape: Shape) {
        assert!(
            self.shape.set(shape).is_ok(),
            "a stream's shape is set only once"
        );
    }

    fn report(
        &self,
        started: Instant,
        outcome: UploadOutcome,
        multipart_blake3: Option<Blake3Hex>,
    ) -> UploadReport {
        let shape = self.shape();
        let holds_source = outcome.holds_source();
        let blake3 = multipart_blake3
            .or(self.hashed_ahead.map(|digest| digest.blake3))
            .or_else(|| *self.whole_blake3.lock().expect("blake3 lock"))
            .filter(|_| holds_source);
        UploadReport {
            target: self.urls.object.clone(),
            source: self.origin.path().map(Path::to_path_buf),
            offset: self.origin.offset(),
            size: shape.len,
            outcome,
            method: shape.method,
            read_mode: self.origin.read_mode(),
            checksum: self.spec.checksum.into(),
            cleanup_pending: None,
            sent_bytes: self.stats.sent.load(Ordering::Relaxed),
            confirmed_bytes: self.stats.confirmed.load(Ordering::Relaxed),
            elapsed_secs: started.elapsed().as_secs_f64(),
            retries: self.stats.retries.load(Ordering::Relaxed),
            restarts: self.stats.restarts.load(Ordering::Relaxed),
            resent_parts: self.stats.resent.load(Ordering::Relaxed),
            parts_resumed: self.stats.resumed.load(Ordering::Relaxed),
            blake3,
        }
    }

    fn emit(&self, event: UploadEvent) {
        self.uploader.emit(event);
    }

    /// The local file, for messages
    fn source_label(&self) -> String {
        match self.origin.path() {
            Some(path) => path.display().to_string(),
            None => "the stream".to_string(),
        }
    }

    fn notice(&self, message: String) {
        self.emit(UploadEvent::Notice {
            target: self.urls.object.clone(),
            message,
        });
    }

    /// Moves the journal (if this session keeps one) to `stage` for its next write
    fn journal_replace(&self, stage: Stage) {
        if let Some(ledger) = &self.ledger {
            ledger.replace(stage);
        }
    }

    /// Writes `stage` to the journal, if this session keeps one, before returning
    async fn journal_transition(&self, stage: Stage) -> Result<()> {
        match &self.ledger {
            Some(ledger) => ledger.transition(stage).await,
            None => Ok(()),
        }
    }

    fn journal_ack(&self, ack: &PartAck) {
        if let Some(ledger) = &self.ledger {
            ledger.ack(ack);
        }
    }

    fn journal_orphans_cleaned(&self) {
        if let Some(ledger) = &self.ledger {
            ledger.orphans_cleaned();
        }
    }

    async fn journal_flush(&self) -> Result<()> {
        match &self.ledger {
            Some(ledger) => ledger.flush().await,
            None => Ok(()),
        }
    }

    fn retry_notice(&self, what: &str) -> impl FnMut(RetryNotice) + '_ {
        let what = what.to_string();
        move |notice: RetryNotice| {
            self.stats.retries.fetch_add(1, Ordering::Relaxed);
            self.emit(UploadEvent::Retrying {
                target: self.urls.object.clone(),
                attempt: notice.attempt,
                delay: notice.delay,
                reason: format!("{what}: {}", notice.reason),
            });
        }
    }

    async fn retrying_until<T, F, Fut>(
        &self,
        what: &str,
        signal: &FailureSignal,
        attempt: F,
    ) -> Result<Option<T>, GaveUp>
    where
        F: FnMut(u32) -> Fut,
        Fut: Future<Output = Result<Option<T>, AttemptError>>,
    {
        retry_until(
            &self.uploader.inner.config.retry,
            signal.stop_pair(),
            self.retry_notice(what),
            attempt,
        )
        .await
    }

    /// Sends one write; `TrackKind::Part` and `TrackKind::Put` bodies add to the sent-bytes
    /// totals and count active requests while holding a transport slot, and `signal` cancels
    /// queued requests before admission once a fatal error fires
    async fn send(
        &self,
        method: WriteMethod,
        url: &RedactedUrl,
        headers: HeaderMap,
        body: WriteBody,
        track: TrackKind<'_>,
        signal: &FailureSignal,
    ) -> Result<Option<(WriteResponse, RequestSlot)>, AttemptError> {
        let mut request = crate::transport::WriteRequest::new(method, url, &self.urls.auth, body);
        request.headers = headers;
        let (lane, active, plan_active) = match track {
            TrackKind::Control => (None, None, None),
            TrackKind::Part(lane) => {
                request.progress = Some(self.progress.clone());
                (
                    lane,
                    Some(&self.uploader.inner.active_parts),
                    self.activity.as_deref().map(PlanActivity::parts_pair),
                )
            }
            TrackKind::Put => {
                request.progress = Some(self.progress.clone());
                (
                    None,
                    Some(&self.uploader.inner.active_puts),
                    self.activity.as_deref().map(PlanActivity::puts_pair),
                )
            }
        };
        self.uploader
            .inner
            .transport
            .send_write_tracked(
                request,
                false,
                lane,
                active,
                plan_active,
                Some(signal.stop_pair()),
            )
            .await
    }

    /// The metadata and write marker every object-creating request carries
    fn creation_headers(&self) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        self.metadata.apply(&self.marker, &mut headers)?;
        Ok(headers)
    }

    fn add_condition(&self, headers: &mut HeaderMap) -> Result<()> {
        if let Some((name, value)) = self.spec.overwrite.header()? {
            headers.insert(name, value);
        }
        Ok(())
    }

    /// Reads `len` bytes at `offset` of the source into a pool buffer (respecting `large_cap`
    /// for multipart parts), then checksums and hashes them on the blocking pool
    async fn read(
        &self,
        offset: u64,
        len: u64,
        hashing: Hashing,
        whole_hashing: WholeHashing,
        large_cap: Option<&Arc<Semaphore>>,
    ) -> Result<Chunk> {
        let digests = self.chunk_digests(hashing, whole_hashing);
        self.read_with(offset, len, digests, large_cap).await
    }

    /// [`Session::read`], computing `digests`
    async fn read_with(
        &self,
        offset: u64,
        len: u64,
        digests: ChunkDigests,
        large_cap: Option<&Arc<Semaphore>>,
    ) -> Result<Chunk> {
        let mut buffer = self
            .uploader
            .inner
            .pool
            .acquire_capped(self.origin.buffer_len(len), large_cap)
            .await?;
        let origin = self.origin.clone();
        tokio::task::spawn_blocking(move || -> Result<_> {
            origin.read_into(&mut buffer, offset, len)?;
            Ok(digests.chunk(buffer))
        })
        .await
        .map_err(|err| eyre!("the read task failed: {err}"))?
    }

    /// Checksums and hashes a part buffer that is already filled, on the blocking pool
    async fn chunk_of(&self, buffer: PoolBuffer, hashing: Hashing) -> Result<Chunk> {
        let digests = self.chunk_digests(hashing, WholeHashing::None);
        tokio::task::spawn_blocking(move || digests.chunk(buffer))
            .await
            .map_err(|err| eyre!("the checksum task failed: {err}"))
    }

    fn chunk_digests(&self, hashing: Hashing, whole_hashing: WholeHashing) -> ChunkDigests {
        ChunkDigests {
            checksummed: self.checksummed(),
            signed: self.uploader.inner.config.payload == PayloadSigning::Sha256
                && matches!(self.urls.auth, Auth::SigV4(_)),
            hashing,
            whole_hashing,
        }
    }

    /// Counts acknowledged bytes and releases their hash-ahead budget
    fn acknowledged(&self, len: u64) {
        self.stats.confirmed.fetch_add(len, Ordering::Relaxed);
        self.uploader
            .inner
            .bytes_confirmed
            .fetch_add(len, Ordering::Relaxed);
        if let Some(alloc) = &self.hash_alloc {
            alloc.release_part(len);
        }
    }

    /// How a single `PutObject` body enters the object's BLAKE3
    fn whole_hashing(&self) -> Hashing {
        if self.reporting() {
            Hashing::Whole
        } else {
            Hashing::None
        }
    }

    /// Reads the whole object and sends it as one `PutObject`
    async fn single(&self, signal: &FailureSignal) -> Result<Option<UploadOutcome>> {
        if signal.is_stopped() {
            return Ok(None);
        }
        let len = self.shape().len;
        let whole_hashing = match self.whole_tree {
            Some(tree) => WholeHashing::Range {
                tree,
                base_index: self.origin.offset() / tree.part_size(),
            },
            None => WholeHashing::None,
        };
        let stored = match (self.stored().await, self.crc_ahead()) {
            (Some(stored), Some(crc)) => {
                self.origin.check_unchanged()?;
                if crc == stored.crc {
                    return Ok(Some(stored.skipped()));
                }
                // the CRC hashed ahead differs: upload as if nothing were stored
                None
            }
            (Some(stored), None) => {
                self.comparing();
                Some(stored)
            }
            (None, _) => None,
        };
        if signal.is_stopped() {
            return Ok(None);
        }
        let mut digests = self.chunk_digests(self.whole_hashing(), whole_hashing);
        // the skip check compares the source's CRC even when none is sent
        digests.checksummed |= stored.is_some();
        let mut chunk = self.read_with(0, len, digests, None).await?;
        self.origin.check_unchanged()?;
        if let Some(stored) = stored {
            if chunk.crc == Some(stored.crc) {
                self.keep_single_hashes(&chunk);
                return Ok(Some(stored.skipped()));
            }
            // the buffer just compared is the one sent, so the source is read once either way
            if !self.checksummed() {
                chunk.crc = None;
            }
        }
        self.put(chunk, signal).await
    }

    /// Keeps the BLAKE3 hashes of `chunk`, a single `PutObject`'s whole object, for the report
    fn keep_single_hashes(&self, chunk: &Chunk) {
        *self.whole_blake3.lock().expect("blake3 lock") = chunk.blake3.map(PartHash::root);
        *self.single_file_hashes.lock().expect("hashes lock") = chunk.file_hashes.clone();
    }

    /// Sends `chunk`, the whole object, as one `PutObject`; an ambiguous reply is settled with
    /// `HeadObject`
    async fn put(&self, chunk: Chunk, signal: &FailureSignal) -> Result<Option<UploadOutcome>> {
        let len = self.shape().len;
        let crc = chunk.crc;
        self.keep_single_hashes(&chunk);
        if signal.is_stopped() {
            return Ok(None);
        }
        let mut headers = self.creation_headers()?;
        if let Some(crc) = crc {
            headers.insert(CRC64NVME_HEADER, crc_header(crc));
        }
        self.add_condition(&mut headers)?;
        let url = &self.urls.object;
        let if_match = matches!(self.spec.overwrite, Overwrite::IfMatch(_));
        let step = self
            .retrying_until("PutObject", signal, |attempt| {
                let headers = headers.clone();
                let body = chunk.body();
                async move {
                    let Some((response, permit)) = self
                        .send(WriteMethod::Put, url, headers, body, TrackKind::Put, signal)
                        .await?
                    else {
                        return Ok(None);
                    };
                    let outcome = match response.status {
                        StatusCode::OK => check_echo(&response, crc, "PutObject").and_then(|()| {
                            Ok(PutStep::Created {
                                etag: etag_of(&response, "PutObject")?,
                                version_id: version_of(&response)?,
                            })
                        }),
                        StatusCode::PRECONDITION_FAILED if attempt == 0 => Ok(PutStep::Conflict),
                        StatusCode::PRECONDITION_FAILED => Ok(PutStep::Ambiguous(format!(
                            "PutObject retry {attempt} failed its condition (412) after an earlier attempt got no reply, which may have been this write"
                        ))),
                        // If-Match on a missing object: there is nothing to replace
                        StatusCode::NOT_FOUND
                            if if_match && error_code(&response).as_deref() == Some("NoSuchKey") =>
                        {
                            Ok(PutStep::Conflict)
                        }
                        // S3 asks for a retry of a PutObject that raced another write
                        StatusCode::CONFLICT => Err(AttemptError::transient(format!(
                            "PutObject to {} conflicted with a concurrent write (409)",
                            response.url
                        ))),
                        _ => Err(response.into_error("PutObject")),
                    };
                    finish_write(signal, permit, outcome)
                }
            })
            .await;
        drop(chunk);
        let outcome = match step {
            Ok(None) => return Ok(None),
            Ok(Some(PutStep::Created { etag, version_id })) => UploadOutcome::Uploaded {
                etag,
                crc64nvme: crc,
                version_id,
                confirmed_by: Confirmation::Reply,
            },
            Ok(Some(PutStep::Conflict)) => UploadOutcome::Conflict,
            Ok(Some(PutStep::Ambiguous(reason))) => self.prove(reason, crc).await,
            Err(GaveUp::Fatal(error)) => return Err(error),
            // an attempt that got no reply may still have written the object
            Err(GaveUp::Exhausted(error)) => {
                let reason =
                    format!("PutObject kept failing ({error:#}), so an attempt may have landed");
                match self.look(reason, crc).await {
                    Proof::Ours(outcome) => outcome,
                    Proof::Unreadable(reason) => UploadOutcome::Unknown { reason },
                    Proof::NotOurs(_) => {
                        return Err(error.wrap_err(
                            "PutObject failed and HEAD shows no object from this write",
                        ));
                    }
                }
            }
        };
        if matches!(outcome, UploadOutcome::Uploaded { .. }) {
            self.acknowledged(len);
        }
        Ok(Some(outcome))
    }

    /// Best effort: aborts the upload of a journal this run no longer matches, so it does not
    /// hold its parts until a lifecycle rule removes it
    async fn abandon_stale(&self, reason: String, old: Option<UploadId>) {
        self.emit(UploadEvent::Restarting {
            target: self.urls.object.clone(),
            reason,
        });
        let Some(old) = old else {
            return;
        };
        let aborted = self
            .uploader
            .abort_at(&self.urls, &old, self.retry_notice("AbortMultipartUpload"))
            .await;
        if let Err(err) = aborted {
            self.notice(format!(
                "the journaled run's multipart upload could not be aborted ({err:#}); `blob-beam uploads abort` or an AbortIncompleteMultipartUpload lifecycle rule removes it"
            ));
        }
    }

    /// Removes the journal once nothing is left to resume (a settled outcome, or an upload
    /// this run aborted) and nothing is left to check (a failed HEAD); otherwise writes the
    /// last acknowledgments for the next run
    async fn settle_journal(&self, settled: bool) {
        let Some(ledger) = &self.ledger else {
            return;
        };
        let finished = !self.undecided.load(Ordering::Relaxed)
            && (settled || self.abandoned.load(Ordering::Relaxed));
        let kept = if finished {
            Ok(false)
        } else {
            ledger
                .flush()
                .await
                .map(|()| ledger.journal.path().exists())
        };
        let remove = match kept {
            Ok(kept) => !kept,
            Err(err) => {
                self.notice(format!(
                    "the last part acknowledgments could not be journaled ({err:#}); a rerun sends those parts again"
                ));
                false
            }
        };
        if remove && let Err(err) = ledger.journal.remove() {
            self.notice(format!("the journal could not be removed: {err:#}"));
        }
    }

    async fn multipart(
        self: &Arc<Self>,
        plan: &PartPlan,
        mut start: Start,
        ctx: &MultipartCtx<'_>,
    ) -> Result<Option<UploadOutcome>> {
        let mut restarts = 0u32;
        loop {
            if ctx.signal.is_stopped() {
                return Ok(None);
            }
            let (upload, step) = match start {
                Start::Fresh { orphans } => {
                    let Some(upload) = self.create(orphans, ctx.signal).await? else {
                        return Ok(None);
                    };
                    let step = self
                        .drive(
                            &upload,
                            plan,
                            Vec::new(),
                            plan.numbers().collect(),
                            false,
                            ctx,
                        )
                        .await;
                    (upload, step)
                }
                Start::Resume {
                    upload,
                    parts,
                    orphans,
                } => {
                    let parts: Vec<PartAck> = parts.into_iter().map(PartAck::from_record).collect();
                    let Some(listed) = self.list_parts(&upload, ctx.signal).await? else {
                        return Ok(None);
                    };
                    match listed {
                        Listed::Gone => {
                            *self.completed_parts.lock().expect("parts lock") = parts.clone();
                            let reason =
                                "the journaled multipart upload no longer exists".to_string();
                            match self.look(reason, whole_crc(&parts, plan)).await {
                                Proof::Ours(outcome) => {
                                    self.stats
                                        .resumed
                                        .store(u32::from(plan.count()), Ordering::Relaxed);
                                    return Ok(Some(outcome));
                                }
                                Proof::NotOurs(why) | Proof::Unreadable(why) => {
                                    self.emit(UploadEvent::Restarting {
                                        target: self.urls.object.clone(),
                                        reason: format!("{why}; starting a new upload"),
                                    });
                                    start = Start::Fresh { orphans };
                                    continue;
                                }
                            }
                        }
                        Listed::Parts(listed) => {
                            let done = self.still_stored(plan, parts, &listed);
                            let missing: Vec<PartNumber> = {
                                let have: BTreeSet<PartNumber> =
                                    done.iter().map(|ack| ack.number).collect();
                                plan.numbers().filter(|n| !have.contains(n)).collect()
                            };
                            let resumed = u32::try_from(done.len()).unwrap_or(u32::MAX);
                            self.stats.resumed.store(resumed, Ordering::Relaxed);
                            self.journal_replace(Stage::Initiated {
                                upload_id: upload.clone(),
                                orphans,
                                parts: done.iter().map(PartAck::record).collect(),
                            });
                            self.emit(UploadEvent::Resuming {
                                target: self.urls.object.clone(),
                                parts_done: resumed,
                                parts_total: u32::from(plan.count()),
                            });
                            if let Some(window) = orphans {
                                self.sweep(Some(&upload), window).await;
                            }
                            let step = self.drive(&upload, plan, done, missing, false, ctx).await;
                            (upload, step)
                        }
                    }
                }
                Start::Completing { upload, parts } => {
                    let parts: Vec<PartAck> = parts
                        .into_vec()
                        .into_iter()
                        .map(PartAck::from_record)
                        .collect();
                    *self.completed_parts.lock().expect("parts lock") = parts.clone();
                    let resumed = u32::try_from(parts.len()).unwrap_or(u32::MAX);
                    self.stats.resumed.store(resumed, Ordering::Relaxed);
                    let reason =
                        "an earlier run was completing this upload when it stopped".to_string();
                    if let Proof::Ours(outcome) = self.look(reason, whole_crc(&parts, plan)).await {
                        return Ok(Some(outcome));
                    }
                    self.journal_replace(Stage::Completing {
                        upload_id: upload.clone(),
                        parts: parts.iter().map(PartAck::record).collect(),
                    });
                    self.emit(UploadEvent::Resuming {
                        target: self.urls.object.clone(),
                        parts_done: resumed,
                        parts_total: u32::from(plan.count()),
                    });
                    let step = self
                        .drive(&upload, plan, parts, Vec::new(), true, ctx)
                        .await;
                    (upload, step)
                }
                Start::Sent { upload, acks } => {
                    let step = self
                        .drive(&upload, plan, acks, Vec::new(), false, ctx)
                        .await;
                    (upload, step)
                }
            };
            let reason = match step {
                Drive::Done(outcome) => return Ok(Some(outcome)),
                Drive::Interrupted => return Ok(None),
                Drive::Failed { error, completing } => {
                    return self.fail(&upload, error, completing).await.map(Some);
                }
                Drive::Conflict => {
                    // a failed condition leaves the upload open
                    return match self.abort(&upload).await {
                        Ok(_) => Ok(Some(UploadOutcome::Conflict)),
                        Err(err) => Err(self.left_open(
                            &upload,
                            format!(
                                "the write condition failed (412), then the abort failed: {err:#}"
                            ),
                        )),
                    };
                }
                Drive::Ambiguous { reason, whole } => {
                    return self
                        .settle_ambiguous(&upload, reason, whole)
                        .await
                        .map(Some);
                }
                Drive::Restart(reason) => reason,
            };
            if let Err(err) = self.abort(&upload).await {
                return Err(self.left_open(
                    &upload,
                    format!("{reason}; starting over needs the old upload aborted, which failed: {err:#}"),
                ));
            }
            if ctx.parts.is_none() {
                bail!(
                    "{reason}; a streamed upload cannot start over, since its bytes are gone once sent, so it was aborted and nothing was committed"
                );
            }
            restarts += 1;
            self.stats.restarts.store(restarts, Ordering::Relaxed);
            if restarts > MAX_RESTARTS {
                bail!("{reason}, {restarts} times in a row; giving up");
            }
            if !self.condition_still_holds().await {
                return Ok(Some(UploadOutcome::Conflict));
            }
            self.emit(UploadEvent::Restarting {
                target: self.urls.object.clone(),
                reason: format!(
                    "{reason}; starting a new multipart upload ({restarts} of {MAX_RESTARTS})"
                ),
            });
            self.stats.resumed.store(0, Ordering::Relaxed);
            start = Start::Fresh { orphans: None };
        }
    }

    /// The journaled parts `ListParts` still shows exactly as acknowledged: same size (the
    /// plan's), same ETag, and the same CRC when checksums are on; with a BLAKE3 report, only
    /// parts whose subtree hash was journaled, so none is read again
    fn still_stored(
        &self,
        plan: &PartPlan,
        parts: Vec<PartAck>,
        listed: &BTreeMap<PartNumber, ListedPart>,
    ) -> Vec<PartAck> {
        let checksummed = self.checksummed();
        let reporting = self.reporting();
        let mut done: Vec<PartAck> = parts
            .into_iter()
            .filter(|ack| {
                ack.number.get() <= plan.count()
                    && ack.size == plan.range(ack.number).1
                    && (!reporting || ack.blake3.is_some())
                    && (!checksummed || ack.crc.is_some())
                    && listed.get(&ack.number).is_some_and(|part| {
                        part.size == ack.size
                            && part.etag == ack.etag
                            && (!checksummed || part.crc64nvme == ack.crc)
                    })
            })
            .collect();
        done.sort_by_key(|ack| ack.number);
        done.dedup_by_key(|ack| ack.number);
        done
    }

    /// Uploads parts `send` through the shared queue in `ctx`, then completes the upload with
    /// those and `done`, reconciling once on `InvalidPart`
    async fn drive(
        self: &Arc<Self>,
        upload: &UploadId,
        plan: &PartPlan,
        done: Vec<PartAck>,
        send: Vec<PartNumber>,
        maybe_sent: bool,
        ctx: &MultipartCtx<'_>,
    ) -> Drive {
        let mut acks = done;
        if !send.is_empty() {
            let Some(parts) = ctx.parts else {
                return Drive::Failed {
                    error: eyre!("a streamed part is gone once sent, so it cannot be sent again"),
                    completing: Completing::No,
                };
            };
            match self
                .send_parts_via_queue(upload, plan, send, parts, ctx.signal)
                .await
            {
                SendPartsOutcome::AllAcked(sent) => acks.extend(sent),
                SendPartsOutcome::Interrupted => return Drive::Interrupted,
                SendPartsOutcome::OwnError(error) => {
                    return Drive::Failed {
                        error,
                        completing: Completing::No,
                    };
                }
            }
        }
        acks.sort_by_key(|ack| ack.number);
        let mut reconciled = false;
        loop {
            if ctx.signal.is_stopped() {
                return Drive::Interrupted;
            }
            if let Err(error) = verify_complete_acks(plan, &acks) {
                return Drive::Failed {
                    error,
                    completing: Completing::No,
                };
            }
            if let Err(error) = self.fill_missing_part_hashes(plan, &mut acks).await {
                return Drive::Failed {
                    error,
                    completing: Completing::No,
                };
            }
            if ctx.signal.is_stopped() {
                return Drive::Interrupted;
            }
            if let Err(error) = self.origin.check_unchanged() {
                return Drive::Failed {
                    error,
                    completing: Completing::No,
                };
            }
            let whole = combined(&acks);
            *self.completed_parts.lock().expect("parts lock") = acks.clone();
            let completing = Stage::Completing {
                upload_id: upload.clone(),
                parts: acks.iter().map(PartAck::record).collect(),
            };
            if let Err(error) = self.journal_transition(completing).await {
                return Drive::Failed {
                    error,
                    completing: Completing::No,
                };
            }
            match self.complete(upload, &acks, maybe_sent, ctx.signal).await {
                Ok(None) => return Drive::Interrupted,
                Ok(Some(CompleteStep::Done { etag, version_id })) => {
                    return Drive::Done(UploadOutcome::Uploaded {
                        etag,
                        crc64nvme: whole,
                        version_id,
                        confirmed_by: Confirmation::Reply,
                    });
                }
                Ok(Some(CompleteStep::Conflict)) => return Drive::Conflict,
                Ok(Some(CompleteStep::Restart(reason))) => return Drive::Restart(reason),
                Ok(Some(CompleteStep::Ambiguous(reason))) => {
                    return Drive::Ambiguous { reason, whole };
                }
                Ok(Some(CompleteStep::InvalidPart)) if !reconciled => {
                    reconciled = true;
                    match self.reconcile(upload, plan, acks, ctx).await {
                        Ok(Some(reconciled_acks)) => acks = reconciled_acks,
                        Ok(None) => return Drive::Interrupted,
                        Err(error) => {
                            return Drive::Failed {
                                error,
                                completing: Completing::No,
                            };
                        }
                    }
                }
                Ok(Some(CompleteStep::InvalidPart)) => {
                    return Drive::Failed {
                        error: eyre!(
                            "CompleteMultipartUpload still answers InvalidPart after reconciling with ListParts"
                        ),
                        completing: Completing::No,
                    };
                }
                Err(GaveUp::Fatal(error)) => {
                    return Drive::Failed {
                        error,
                        completing: Completing::No,
                    };
                }
                Err(GaveUp::Exhausted(error)) => {
                    return Drive::Failed {
                        error,
                        completing: Completing::Maybe(whole),
                    };
                }
            }
        }
    }

    /// Creates a new multipart upload, journaling each attempt before it is sent and the
    /// upload ID before returning; then aborts any upload a lost Create reply may have left
    async fn create(
        &self,
        inherited: Option<CreateWindow>,
        signal: &FailureSignal,
    ) -> Result<Option<UploadId>> {
        if let Some(window) = inherited {
            self.sweep(None, window).await;
        }
        if signal.is_stopped() {
            return Ok(None);
        }
        self.abandoned.store(false, Ordering::Relaxed);
        let mut headers = self.creation_headers()?;
        if self.checksummed() {
            headers.insert(
                "x-amz-checksum-algorithm",
                HeaderValue::from_static("CRC64NVME"),
            );
            headers.insert(
                "x-amz-checksum-type",
                HeaderValue::from_static(ChecksumType::FullObject.as_str()),
            );
        }
        let url = self.urls.create()?;
        let window: Mutex<Option<CreateWindow>> = Mutex::new(None);
        let retried = AtomicBool::new(false);
        let created = self
            .retrying_until("CreateMultipartUpload", signal, |attempt| {
                if attempt > 0 {
                    retried.store(true, Ordering::Relaxed);
                }
                let headers = headers.clone();
                let (url, window) = (&url, &window);
                async move {
                    let now = S3Timestamp::now();
                    let attempts = {
                        let mut window = window.lock().expect("window lock");
                        let attempts = window.map_or(CreateWindow::at(now), |w| w.and(now));
                        *window = Some(attempts);
                        attempts
                    };
                    self.journal_transition(Stage::Creating { attempts })
                        .await
                        .map_err(|err| {
                            AttemptError::Fatal(
                                err.wrap_err("journaling the CreateMultipartUpload attempt"),
                            )
                        })?;
                    let Some((response, permit)) = self
                        .send(
                            WriteMethod::Post,
                            url,
                            headers,
                            WriteBody::empty(),
                            TrackKind::Control,
                            signal,
                        )
                        .await?
                    else {
                        return Ok(None);
                    };
                    let outcome = if response.status != StatusCode::OK {
                        Err(response.into_error("CreateMultipartUpload"))
                    } else {
                        match parse_initiate_multipart_upload(&response.body) {
                            Ok(S3Reply::Success(upload)) => Ok(upload),
                            Ok(S3Reply::Error(error)) if error.is_transient() => {
                                Err(AttemptError::transient(format!(
                                    "CreateMultipartUpload answered 200 with {error}"
                                )))
                            }
                            Ok(S3Reply::Error(error)) => {
                                Err(fatal(format!("CreateMultipartUpload failed: {error}")))
                            }
                            Err(err) => Err(AttemptError::Fatal(
                                err.wrap_err("unreadable CreateMultipartUpload reply"),
                            )),
                        }
                    };
                    finish_write(signal, permit, outcome)
                }
            })
            .await;
        let upload = match created {
            Ok(Some(upload)) => upload,
            unfinished => {
                // a journaled run leaves attempts whose replies were lost to its next run; with
                // no journal (a stream), nothing else will ever abort what they created. Only a
                // run whose every attempt got a definite refusal is sure it created nothing
                let refused_once =
                    matches!(unfinished, Err(GaveUp::Fatal(_))) && !retried.load(Ordering::Relaxed);
                let attempts = *window.lock().expect("window lock");
                if self.ledger.is_none()
                    && !refused_once
                    && let Some(attempts) = attempts
                {
                    self.sweep(None, attempts).await;
                }
                return unfinished.map_err(GaveUp::into_report);
            }
        };
        // with one attempt, the reply came from the only upload it made
        let orphans = window
            .into_inner()
            .expect("window lock")
            .filter(|_| retried.load(Ordering::Relaxed));
        let initiated = Stage::Initiated {
            upload_id: upload.clone(),
            orphans,
            parts: Vec::new(),
        };
        if let Err(error) = self.journal_transition(initiated).await {
            // no part may go out under an ID a crash would lose
            return Err(match self.abort(&upload).await {
                Ok(_) => error.wrap_err("journaling the new upload ID failed; it was aborted"),
                Err(abort) => self.left_open(
                    &upload,
                    format!("journaling the new upload ID failed ({error:#}), then the abort failed: {abort:#}"),
                ),
            });
        }
        if let Some(window) = orphans {
            self.sweep(Some(&upload), window).await;
        }
        *self.open_upload.lock().expect("open upload lock") = Some(upload.clone());
        Ok(Some(upload))
    }

    /// Best effort: aborts every upload of this key but `own` that Create attempts in `window`
    /// may have made (see [`Session::create`])
    async fn sweep(&self, own: Option<&UploadId>, window: CreateWindow) {
        let target = &self.spec.target;
        let bucket = S3BucketTarget {
            endpoint: target.endpoint.clone(),
            bucket: target.bucket.clone(),
            auth: target.auth.clone(),
        };
        let key = target.key.as_str();
        let listed = match self
            .uploader
            .list_uploads(&bucket, key, ORPHAN_LIST_PAGES)
            .await
        {
            Ok(listed) => listed,
            Err(err) => {
                self.notice(format!(
                    "a CreateMultipartUpload went unanswered, and listing this key's uploads to abort any it created failed ({err:#}); an AbortIncompleteMultipartUpload lifecycle rule removes them"
                ));
                return;
            }
        };
        let (mut aborted, mut failed) = (0u32, 0u32);
        for upload in listed.iter().filter(|upload| {
            upload.key == key
                && window.may_have_created(upload.initiated, ORPHAN_CLOCK_SLACK)
                && Some(upload.upload_id()) != own
        }) {
            match self
                .uploader
                .abort_at(
                    &self.urls,
                    upload.upload_id(),
                    self.retry_notice("AbortMultipartUpload"),
                )
                .await
            {
                Ok(_) => aborted += 1,
                Err(_) => failed += 1,
            }
        }
        if aborted + failed > 0 {
            self.notice(format!(
                "aborted {aborted} multipart uploads of this key that an unanswered CreateMultipartUpload may have created{}",
                if failed > 0 {
                    format!("; {failed} could not be aborted")
                } else {
                    String::new()
                }
            ));
        }
        self.journal_orphans_cleaned();
    }

    /// Submits `numbers` into the shared [`LargePartQueue`] at `parts`, journaling
    /// acknowledgments every `checkpoint_interval`, and drains any already-popped parts on
    /// failure or external stop before returning
    async fn send_parts_via_queue(
        self: &Arc<Self>,
        upload: &UploadId,
        plan: &PartPlan,
        numbers: Vec<PartNumber>,
        parts: PartQueue<'_>,
        signal: &FailureSignal,
    ) -> SendPartsOutcome {
        let specs = match numbers
            .into_iter()
            .map(|number| self.part_spec(plan, number))
            .collect::<Result<Vec<_>>>()
        {
            Ok(specs) => specs,
            Err(error) => return SendPartsOutcome::OwnError(error),
        };
        let (mut inflight, mut replies) = Inflight::new(parts);
        inflight.submit(self, upload, specs);
        inflight.seal();
        // only a journal has anything to flush (and only a journaled upload checked that the
        // interval is positive)
        let mut ticker = self.ledger.is_some().then(|| {
            let interval = self.uploader.inner.config.checkpoint_interval;
            let mut ticker =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker
        });

        while inflight.expected > 0 {
            if signal.is_stopped() {
                inflight.cancel();
                if inflight.expected == 0 {
                    break;
                }
            }
            tokio::select! {
                reply = replies.recv() => {
                    if !inflight.on_reply(self, reply, signal) {
                        break;
                    }
                }
                Some(_) = tick(ticker.as_mut()) => {
                    if let Err(error) = self.journal_flush().await {
                        signal.stop_only();
                        inflight.fail(error);
                    }
                }
                () = signal.wait_stopped(), if !inflight.cancelled => inflight.cancel(),
            }
        }
        inflight.settle(self, signal).await
    }

    /// Where part `number` of `plan` is and how it is hashed
    fn part_spec(&self, plan: &PartPlan, number: PartNumber) -> Result<PartSpec> {
        let (offset, len) = plan.range(number);
        Ok(PartSpec {
            number,
            offset,
            len,
            hashing: self.part_hashing(plan, number)?,
            whole_hashing: self.part_whole_hashing(plan, number),
        })
    }

    /// Executes one part read + checksum/hash + `UploadPart` on a global large-lane worker,
    /// within the caps of `lane` when the plan has a small lane too
    pub(super) async fn execute_part(
        &self,
        upload: &UploadId,
        spec: PartSpec,
        lane: Option<&LargeLane>,
        signal: &FailureSignal,
    ) -> PartResult {
        if signal.is_stopped() {
            return PartResult::Stopped;
        }
        let chunk = match self
            .read(
                spec.offset,
                spec.len,
                spec.hashing,
                spec.whole_hashing,
                lane.and_then(|lane| lane.buffers.as_ref()),
            )
            .await
        {
            Ok(chunk) => chunk,
            Err(err) => return PartResult::Failed(err),
        };
        let requests = lane.and_then(|lane| lane.requests.as_ref());
        self.send_part(upload, spec.number, chunk, requests, signal)
            .await
    }

    /// Sends `chunk` as part `number` with its retries, and
    /// acknowledges it once the store has it
    async fn send_part(
        &self,
        upload: &UploadId,
        number: PartNumber,
        chunk: Chunk,
        requests: Option<&Arc<LaneCap>>,
        signal: &FailureSignal,
    ) -> PartResult {
        if signal.is_stopped() {
            drop(chunk);
            return PartResult::Stopped;
        }
        let len = chunk.bytes.len() as u64;
        let crc = chunk.crc;
        let blake3 = chunk.blake3;
        let file_blake3 = chunk.file_hashes.first().map(|&(_, hash)| hash);
        let url = match self.urls.part(upload, number) {
            Ok(url) => url,
            Err(err) => return PartResult::Failed(err),
        };
        let mut headers = HeaderMap::new();
        if let Some(crc) = crc {
            headers.insert(CRC64NVME_HEADER, crc_header(crc));
        }
        let what = format!("UploadPart {number}");
        let result = self
            .retrying_until(&what, signal, |_| {
                let headers = headers.clone();
                let body = chunk.body();
                let (url, what) = (&url, &what);
                async move {
                    let Some((response, permit)) = self
                        .send(
                            WriteMethod::Put,
                            url,
                            headers,
                            body,
                            TrackKind::Part(requests),
                            signal,
                        )
                        .await?
                    else {
                        return Ok(None);
                    };
                    let outcome = if response.status != StatusCode::OK {
                        Err(response.into_error(what))
                    } else {
                        check_echo(&response, crc, what).and_then(|()| etag_of(&response, what))
                    };
                    finish_write(signal, permit, outcome)
                }
            })
            .await;
        drop(chunk);
        let etag = match result {
            Ok(None) => return PartResult::Stopped,
            Ok(Some(etag)) => etag,
            Err(gave_up) => return PartResult::Failed(gave_up.into_report()),
        };
        self.acknowledged(len);
        PartResult::Ack(PartAck {
            number,
            etag,
            crc,
            size: len,
            blake3,
            file_blake3,
        })
    }

    fn part_hashing(&self, plan: &PartPlan, number: PartNumber) -> Result<Hashing> {
        if !self.reporting() {
            return Ok(Hashing::None);
        }
        Ok(Hashing::Part {
            tree: PartTree::new(plan.len(), plan.part_size())?,
            index: u64::from(number.get() - 1),
        })
    }

    fn part_whole_hashing(&self, plan: &PartPlan, number: PartNumber) -> WholeHashing {
        let Some(tree) = self.whole_tree else {
            return WholeHashing::None;
        };
        let local_index = u64::from(number.get() - 1);
        let file_index = self.origin.offset() / tree.part_size() + local_index;
        let reuse_object_hash =
            self.reporting() && self.origin.offset() == 0 && plan.count() > 1 && tree.parts() > 1;
        WholeHashing::Part {
            tree,
            index: file_index,
            reuse_object_hash,
        }
    }

    /// Fills any missing object-relative or file-relative BLAKE3 part hashes on `acks` before
    /// `CompleteMultipartUpload` so the subsequent `source.check_unchanged()` proves every
    /// fallback read matches the bytes committed to S3
    async fn fill_missing_part_hashes(&self, plan: &PartPlan, acks: &mut [PartAck]) -> Result<()> {
        let need_object = self.reporting();
        let need_file = self.whole_tree.is_some();
        if !need_object && !need_file {
            return Ok(());
        }
        for ack in acks {
            let missing_obj = need_object && ack.blake3.is_none();
            let missing_file = need_file && ack.file_blake3.is_none();
            if !missing_obj && !missing_file {
                continue;
            }
            let (offset, len) = plan.range(ack.number);
            let hashing = if missing_obj {
                self.part_hashing(plan, ack.number)?
            } else {
                Hashing::None
            };
            let whole_hashing = if missing_file {
                match self.whole_tree {
                    Some(tree) => {
                        let local_index = u64::from(ack.number.get() - 1);
                        let file_index = self.origin.offset() / tree.part_size() + local_index;
                        let reuse_object_hash = missing_obj
                            && self.origin.offset() == 0
                            && plan.count() > 1
                            && tree.parts() > 1;
                        WholeHashing::Part {
                            tree,
                            index: file_index,
                            reuse_object_hash,
                        }
                    }
                    None => WholeHashing::None,
                }
            } else {
                WholeHashing::None
            };
            let chunk = self.read(offset, len, hashing, whole_hashing, None).await?;
            if missing_obj {
                ack.blake3 = chunk.blake3;
            }
            if missing_file {
                ack.file_blake3 = chunk.file_hashes.first().map(|&(_, hash)| hash);
            }
        }
        Ok(())
    }

    /// The object's BLAKE3 for a report: the part hashes the Complete (or a HEAD proof) used;
    /// for an upload already confirmed by HEAD whose journal lacked a part hash, checks file
    /// identity around any fallback read and omits the digest (preserving the committed
    /// outcome) if the local file changed
    async fn multipart_blake3(
        &self,
        plan: &PartPlan,
        outcome: &UploadOutcome,
    ) -> Result<Option<Blake3Hex>> {
        let UploadOutcome::Uploaded { confirmed_by, .. } = outcome else {
            return Ok(None);
        };
        if !self.reporting() {
            return Ok(None);
        }
        let known: BTreeMap<PartNumber, PartHash> = self
            .completed_parts
            .lock()
            .expect("parts lock")
            .iter()
            .filter_map(|ack| Some((ack.number, ack.blake3?)))
            .collect();
        let tree = PartTree::new(plan.len(), plan.part_size())?;
        let mut hashes = Vec::with_capacity(usize::from(plan.count()));
        let mut read_fallback = false;
        for number in plan.numbers() {
            let hash = match known.get(&number) {
                Some(hash) => *hash,
                None => {
                    if *confirmed_by == Confirmation::Head {
                        if !read_fallback && self.origin.check_unchanged().is_err() {
                            self.notice(format!(
                                "object was already committed, but local file {} changed before its BLAKE3 could be verified; omitting digest",
                                self.source_label()
                            ));
                            return Ok(None);
                        }
                        read_fallback = true;
                        let (offset, len) = plan.range(number);
                        let Ok(chunk) = self
                            .read(
                                offset,
                                len,
                                self.part_hashing(plan, number)?,
                                WholeHashing::None,
                                None,
                            )
                            .await
                        else {
                            self.notice(format!(
                                "object was already committed, but local file {} could not be reread for its BLAKE3; omitting digest",
                                self.source_label()
                            ));
                            return Ok(None);
                        };
                        chunk.blake3.expect("hashed in report mode")
                    } else {
                        bail!(
                            "missing object BLAKE3 hash for part {number} after CompleteMultipartUpload"
                        );
                    }
                }
            };
            hashes.push(hash);
        }
        if read_fallback && self.origin.check_unchanged().is_err() {
            self.notice(format!(
                "object was already committed, but local file {} changed while verifying its BLAKE3; omitting digest",
                self.source_label()
            ));
            return Ok(None);
        }
        tree.finish(&hashes).map(Some)
    }

    /// File-relative subtree hashes for every part of this multipart object when it belongs to
    /// a [`crate::upload::WholeFileDigestMode::Report`] group; returns `None` if an already
    /// HEAD-confirmed upload's local file changed before missing hashes could be verified
    async fn multipart_file_hashes(
        &self,
        plan: &PartPlan,
        outcome: &UploadOutcome,
    ) -> Result<Option<Vec<(u64, PartHash)>>> {
        let Some(tree) = self.whole_tree else {
            return Ok(Some(Vec::new()));
        };
        let UploadOutcome::Uploaded { confirmed_by, .. } = outcome else {
            return Ok(Some(Vec::new()));
        };
        let known: BTreeMap<PartNumber, PartHash> = self
            .completed_parts
            .lock()
            .expect("parts lock")
            .iter()
            .filter_map(|ack| Some((ack.number, ack.file_blake3?)))
            .collect();
        let base_index = self.origin.offset() / tree.part_size();
        let mut out = Vec::with_capacity(usize::from(plan.count()));
        let mut read_fallback = false;
        for number in plan.numbers() {
            let file_index = base_index + u64::from(number.get() - 1);
            let hash = match known.get(&number) {
                Some(hash) => *hash,
                None => {
                    if *confirmed_by == Confirmation::Head {
                        if !read_fallback && self.origin.check_unchanged().is_err() {
                            self.notice(format!(
                                "object was already committed, but local file {} changed before its whole-file BLAKE3 could be verified; omitting digest",
                                self.source_label()
                            ));
                            return Ok(None);
                        }
                        read_fallback = true;
                        let (offset, len) = plan.range(number);
                        let Ok(chunk) = self
                            .read(
                                offset,
                                len,
                                Hashing::None,
                                WholeHashing::Part {
                                    tree,
                                    index: file_index,
                                    reuse_object_hash: false,
                                },
                                None,
                            )
                            .await
                        else {
                            self.notice(format!(
                                "object was already committed, but local file {} could not be reread for its whole-file BLAKE3; omitting digest",
                                self.source_label()
                            ));
                            return Ok(None);
                        };
                        chunk.file_hashes[0].1
                    } else {
                        bail!(
                            "missing whole-file BLAKE3 hash for part {number} after CompleteMultipartUpload"
                        );
                    }
                }
            };
            out.push((file_index, hash));
        }
        if read_fallback && self.origin.check_unchanged().is_err() {
            self.notice(format!(
                "object was already committed, but local file {} changed while verifying its whole-file BLAKE3; omitting digest",
                self.source_label()
            ));
            return Ok(None);
        }
        Ok(Some(out))
    }

    async fn complete(
        &self,
        upload: &UploadId,
        acks: &[PartAck],
        maybe_sent: bool,
        signal: &FailureSignal,
    ) -> Result<Option<CompleteStep>, GaveUp> {
        let whole = combined(acks);
        let parts: Vec<CompletePart> = acks
            .iter()
            .map(|ack| CompletePart {
                number: ack.number,
                etag: ack.etag.clone(),
                crc64nvme: ack.crc,
            })
            .collect();
        let body = Bytes::from(complete_multipart_upload_body(&parts).map_err(GaveUp::Fatal)?);
        let mut headers = HeaderMap::new();
        if let Some(whole) = whole {
            headers.insert(CRC64NVME_HEADER, crc_header(whole));
            headers.insert(
                "x-amz-checksum-type",
                HeaderValue::from_static(ChecksumType::FullObject.as_str()),
            );
        }
        self.add_condition(&mut headers).map_err(GaveUp::Fatal)?;
        let url = self.urls.upload(upload).map_err(GaveUp::Fatal)?;
        let if_match = matches!(self.spec.overwrite, Overwrite::IfMatch(_));
        let earlier = u32::from(maybe_sent);
        self.retrying_until("CompleteMultipartUpload", signal, |attempt| {
            let headers = headers.clone();
            let body = WriteBody::sha256(body.clone());
            let url = &url;
            async move {
                let Some((response, permit)) = self
                    .send(
                        WriteMethod::Post,
                        url,
                        headers,
                        body,
                        TrackKind::Control,
                        signal,
                    )
                    .await?
                else {
                    return Ok(None);
                };
                let outcome = classify_complete(response, attempt + earlier, whole, if_match);
                finish_write(signal, permit, outcome)
            }
        })
        .await
    }

    /// Lists the upload's parts and resends every part whose size, ETag or checksum differs
    /// from its acknowledgment
    async fn reconcile(
        self: &Arc<Self>,
        upload: &UploadId,
        plan: &PartPlan,
        acks: Vec<PartAck>,
        ctx: &MultipartCtx<'_>,
    ) -> Result<Option<Vec<PartAck>>> {
        let Some(listed) = self.list_parts(upload, ctx.signal).await? else {
            return Ok(None);
        };
        let Listed::Parts(listed) = listed else {
            bail!(
                "the multipart upload no longer exists (aborted elsewhere, or by a lifecycle rule)"
            );
        };
        let checksummed = self.checksummed();
        let (mut good, stale): (Vec<PartAck>, Vec<PartAck>) = acks.into_iter().partition(|ack| {
            listed.get(&ack.number).is_some_and(|part| {
                part.size == ack.size
                    && part.etag == ack.etag
                    && (!checksummed || part.crc64nvme == ack.crc)
            })
        });
        let resend: Vec<PartNumber> = stale.iter().map(|ack| ack.number).collect();
        let count = u32::try_from(resend.len()).unwrap_or(u32::MAX);
        self.emit(UploadEvent::Reconciling {
            target: self.urls.object.clone(),
            resend: count,
        });
        if resend.is_empty() {
            return Ok(Some(good));
        }
        let Some(parts) = ctx.parts else {
            bail!(
                "CompleteMultipartUpload answered InvalidPart and ListParts shows {count} parts that need sending again, but a streamed part is gone once sent"
            );
        };
        self.stats.resent.fetch_add(count, Ordering::Relaxed);
        match self
            .send_parts_via_queue(upload, plan, resend, parts, ctx.signal)
            .await
        {
            SendPartsOutcome::AllAcked(sent) => {
                good.extend(sent);
                good.sort_by_key(|ack| ack.number);
                Ok(Some(good))
            }
            SendPartsOutcome::Interrupted => Ok(None),
            SendPartsOutcome::OwnError(error) => Err(error),
        }
    }

    /// Every part `ListParts` shows for `upload`, page by page, [`Listed::Gone`] once the
    /// upload is completed or aborted, or `None` if `signal` stopped the run
    async fn list_parts(
        &self,
        upload: &UploadId,
        signal: &FailureSignal,
    ) -> Result<Option<Listed>> {
        let mut parts = BTreeMap::new();
        let mut marker: Option<PartNumber> = None;
        let headers = HeaderMap::new();
        // 1,000 parts a page, so a well-behaved listing ends within 10 pages
        for _ in 0..=usize::from(MAX_PARTS) / 1000 {
            if signal.is_stopped() {
                return Ok(None);
            }
            let object = self.urls.list_parts(upload, marker)?;
            let Some(reply) = self
                .retrying_until("ListParts", signal, |_| async {
                    self.uploader
                        .inner
                        .transport
                        .get_s3(&object, &headers, LIST_PARTS_LIMIT)
                        .await
                        .map(Some)
                        .map_err(|error| without_upload_id(error, upload))
                })
                .await
                .map_err(GaveUp::into_report)?
            else {
                return Ok(None);
            };
            let body = match reply {
                S3Reply::Success(body) => body,
                S3Reply::Error(error) if error.code.as_str() == "NoSuchUpload" => {
                    return Ok(Some(Listed::Gone));
                }
                S3Reply::Error(error) => bail!("ListParts failed: {error}"),
            };
            let page = match parse_list_parts(&body)? {
                S3Reply::Success(page) => page,
                S3Reply::Error(error) if error.code.as_str() == "NoSuchUpload" => {
                    return Ok(Some(Listed::Gone));
                }
                S3Reply::Error(error) => bail!("ListParts failed: {error}"),
            };
            if page.upload_id != *upload {
                bail!("ListParts answered for another upload");
            }
            parts.extend(page.parts.into_iter().map(|part| (part.number, part)));
            match page.next_marker {
                None => return Ok(Some(Listed::Parts(parts))),
                Some(next) if marker.is_none_or(|marker| next > marker) => marker = Some(next),
                Some(next) => bail!("ListParts marker went back to part {next}"),
            }
        }
        bail!("ListParts listed more pages than 10,000 parts need")
    }

    /// Aborts this run's current upload; once it is confirmed gone, the journal has nothing
    /// left to resume
    async fn abort(&self, upload: &UploadId) -> Result<AbortOutcome> {
        let aborted = self
            .uploader
            .abort_at(
                &self.urls,
                upload,
                self.retry_notice("AbortMultipartUpload"),
            )
            .await?;
        self.abandoned.store(true, Ordering::Relaxed);
        {
            let mut open = self.open_upload.lock().expect("open upload lock");
            if open.as_ref() == Some(upload) {
                *open = None;
            }
        }
        if aborted == AbortOutcome::Aborted {
            // an upload still open was never completed, so no HEAD is left to settle
            self.undecided.store(false, Ordering::Relaxed);
        }
        Ok(aborted)
    }

    /// Aborts after a failure; when a Complete attempt that got no reply may have landed,
    /// `HeadObject` decides first, so a completed write is reported even if the abort is denied
    async fn fail(
        &self,
        upload: &UploadId,
        error: eyre::Report,
        completing: Completing,
    ) -> Result<UploadOutcome> {
        let proof = match completing {
            Completing::No => None,
            Completing::Maybe(whole) => {
                let outcome = self
                    .prove(
                        format!(
                            "CompleteMultipartUpload kept failing ({error:#}), so an attempt may have completed it"
                        ),
                        whole,
                    )
                    .await;
                if matches!(outcome, UploadOutcome::Uploaded { .. }) {
                    return Ok(outcome);
                }
                Some(outcome)
            }
        };
        match (self.abort(upload).await, proof) {
            (Ok(AbortOutcome::Aborted), _) => {
                Err(error.wrap_err("the multipart upload was aborted"))
            }
            // gone after a Complete with no reply: completed, then replaced or removed?
            (Ok(AbortOutcome::Gone), Some(outcome)) => Ok(outcome),
            (Ok(AbortOutcome::Gone), None) => {
                Err(error.wrap_err("the multipart upload no longer exists (aborted elsewhere?)"))
            }
            (Err(abort), _) => Err(self.left_open(upload, format!("{error:#} (abort: {abort:#})"))),
        }
    }

    /// After an ambiguous Complete: `HeadObject` decides, and an upload still open afterwards
    /// proves this write never completed, so the `412` that made it ambiguous was a real
    /// conflict
    async fn settle_ambiguous(
        &self,
        upload: &UploadId,
        reason: String,
        whole: Option<Crc64Nvme>,
    ) -> Result<UploadOutcome> {
        let outcome = self.prove(reason, whole).await;
        if matches!(outcome, UploadOutcome::Uploaded { .. }) {
            return Ok(outcome);
        }
        match self.abort(upload).await {
            Ok(AbortOutcome::Aborted) => Ok(UploadOutcome::Conflict),
            Ok(AbortOutcome::Gone) => Ok(outcome),
            Err(abort) => {
                let UploadOutcome::Unknown { reason } = outcome else {
                    unreachable!("only Uploaded returns early and prove gives Uploaded or Unknown")
                };
                Err(self.left_open(upload, format!("{reason} (abort: {abort:#})")))
            }
        }
    }

    /// Whether a restart could still succeed; saves resending every part when the condition
    /// already fails. A HEAD that cannot tell (say, denied without `s3:ListBucket`) leaves it to
    /// the condition on the next Complete
    async fn condition_still_holds(&self) -> bool {
        let expected = match &self.spec.overwrite {
            Overwrite::Always | Overwrite::IfChecksumDiffers => return true,
            Overwrite::IfAbsent => None,
            Overwrite::IfMatch(etag) => Some(etag),
        };
        match self.uploader.head_at(&self.urls).await {
            Ok(ObjectReply::Found(info)) => Some(&info.etag) == expected,
            Ok(ObjectReply::Missing(_)) => expected.is_none(),
            Ok(ObjectReply::Forbidden(_)) | Err(_) => true,
        }
    }

    /// Whether the stored object is this write: its marker, size and (when sent) full-object
    /// CRC64NVME must all match
    async fn prove(&self, reason: String, crc: Option<Crc64Nvme>) -> UploadOutcome {
        match self.look(reason, crc).await {
            Proof::Ours(outcome) => outcome,
            Proof::NotOurs(reason) => UploadOutcome::Unknown { reason },
            Proof::Unreadable(reason) => {
                self.undecided.store(true, Ordering::Relaxed);
                UploadOutcome::Unknown { reason }
            }
        }
    }

    /// [`Session::prove`], keeping apart a HEAD that saw no object of this write from one that
    /// saw nothing at all
    async fn look(&self, reason: String, crc: Option<Crc64Nvme>) -> Proof {
        self.emit(UploadEvent::Confirming {
            target: self.urls.object.clone(),
            reason: reason.clone(),
        });
        let info = match self.uploader.head_at(&self.urls).await {
            Ok(ObjectReply::Found(info)) => info,
            Ok(ObjectReply::Missing(_)) => {
                return Proof::NotOurs(format!("{reason}; HEAD finds no object"));
            }
            Ok(ObjectReply::Forbidden(error)) => {
                return Proof::Unreadable(format!("{reason}; HEAD failed: {error}"));
            }
            Err(err) => return Proof::Unreadable(format!("{reason}; HEAD failed: {err:#}")),
        };
        let len = self.shape().len;
        let mismatch = if info.write_marker().as_ref() != Some(&self.marker) {
            Some("the object carries another write's marker".to_string())
        } else if info.size != len {
            Some(format!("the object is {} bytes, not {len}", info.size))
        } else if let Some(crc) = crc
            && (info.crc64nvme != Some(crc) || info.checksum_type != Some(ChecksumType::FullObject))
        {
            Some(format!(
                "the object's CRC64NVME is {:?} ({:?}), not {crc} (FULL_OBJECT)",
                info.crc64nvme, info.checksum_type
            ))
        } else {
            None
        };
        match mismatch {
            None => Proof::Ours(UploadOutcome::Uploaded {
                etag: info.etag,
                crc64nvme: crc,
                version_id: info.version_id,
                confirmed_by: Confirmation::Head,
            }),
            Some(why) => Proof::NotOurs(format!("{reason}; HEAD shows {why}")),
        }
    }

    /// With [`Overwrite::IfChecksumDiffers`], the stored object the source is compared with, or
    /// `None` when the upload goes ahead without reading the source first: no object (`404`,
    /// or a `403` that hides whether there is one), another size, no full-object CRC-64/NVME,
    /// other metadata, or a `HEAD` that failed. Sends nothing with any other [`Overwrite`]
    async fn stored(&self) -> Option<Stored> {
        if !self.spec.overwrite.skips_matching() {
            return None;
        }
        let headers = match self
            .uploader
            .head_reply(&self.urls, self.retry_notice("HeadObject"))
            .await
        {
            Ok(ObjectReply::Found(headers)) => headers,
            Ok(ObjectReply::Missing(_) | ObjectReply::Forbidden(_)) => return None,
            Err(err) => {
                self.notice(format!(
                    "could not look for a stored copy ({err:#}); uploading"
                ));
                return None;
            }
        };
        let info = match RemoteObjectInfo::from_headers(&headers) {
            Ok(info) => info,
            Err(err) => {
                self.notice(format!(
                    "could not read the stored object's HEAD reply ({err:#}); uploading"
                ));
                return None;
            }
        };
        // a composite checksum covers the part checksums, not the bytes
        let crc = info
            .crc64nvme
            .filter(|_| info.checksum_type != Some(ChecksumType::Composite))?;
        if info.size != self.shape().len || !self.metadata.is_carried_by(&info.metadata) {
            return None;
        }
        Some(Stored {
            etag: info.etag,
            crc,
            version_id: info.version_id,
        })
    }

    /// The source's CRC-64/NVME from the pass that hashed it ahead for its metadata, when that
    /// pass took one and the report needs no file-relative hashes it did not keep
    fn crc_ahead(&self) -> Option<Crc64Nvme> {
        if self.whole_tree.is_some() {
            return None;
        }
        self.hashed_ahead.and_then(|digest| match digest.crc {
            super::RangeChecksum::Nvme(v) => Some(v),
            super::RangeChecksum::None => None,
            super::RangeChecksum::Castagnoli(_) => unreachable!("S3 hash selection"),
        })
    }

    /// Says the source is read once more to compare it with the stored object
    fn comparing(&self) {
        self.emit(UploadEvent::Comparing {
            target: self.urls.object.clone(),
            bytes: self.shape().len,
        });
    }

    /// Reads every part of `plan` once for the source's full-object CRC-64/NVME and, in the
    /// same pass, the BLAKE3 hashes the upload reports: parts are read as the upload reads them
    /// (pool buffers within `large_cap`, the planned [`ReadMode`]), as many at once as the
    /// memory budget and the cores allow, and checksummed and hashed on the blocking pool. `None`
    /// once `signal` stops the run
    async fn scan(
        &self,
        plan: &PartPlan,
        large_cap: Option<&Arc<Semaphore>>,
        signal: &FailureSignal,
    ) -> Result<Option<Scan>> {
        self.comparing();
        let pool = &self.uploader.inner.pool;
        let buffers = pool.buffers_of(self.origin.buffer_len(plan.part_size()));
        let cores = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        let width = usize::try_from(buffers)
            .unwrap_or(usize::MAX)
            .min(cores)
            .min(usize::from(plan.count()))
            .max(1);
        let mut parts = futures::stream::iter(plan.numbers())
            .map(|number| async move {
                if signal.is_stopped() {
                    return Ok(None);
                }
                let spec = self.part_spec(plan, number)?;
                let mut digests = self.chunk_digests(spec.hashing, spec.whole_hashing);
                // nothing is sent, so the CRC is needed whatever the checksum mode, and the
                // SHA-256 of a signed payload is not
                digests.checksummed = true;
                digests.signed = false;
                let chunk = self
                    .read_with(spec.offset, spec.len, digests, large_cap)
                    .await?;
                Ok::<_, eyre::Report>(Some(ScannedPart {
                    crc: chunk
                        .crc
                        .ok_or_else(|| eyre!("part {number} was not checksummed"))?,
                    len: spec.len,
                    blake3: chunk.blake3,
                    file_hash: chunk.file_hashes.first().copied(),
                }))
            })
            .buffered(width);
        let mut crc: Option<Crc64Nvme> = None;
        let mut hashes = Vec::new();
        let mut file_hashes = Vec::new();
        while let Some(part) = parts.next().await {
            let Some(part) = part? else {
                return Ok(None);
            };
            crc = Some(match crc {
                None => part.crc,
                Some(before) => before.combine(part.crc, part.len),
            });
            hashes.extend(part.blake3);
            file_hashes.extend(part.file_hash);
        }
        drop(parts);
        if signal.is_stopped() {
            return Ok(None);
        }
        self.origin.check_unchanged()?;
        let blake3 = if self.reporting() {
            Some(PartTree::new(plan.len(), plan.part_size())?.finish(&hashes)?)
        } else {
            None
        };
        Ok(Some(Scan {
            crc: crc.ok_or_else(|| eyre!("a multipart plan has no parts"))?,
            blake3,
            file_hashes,
        }))
    }

    /// Once the source is found already stored, aborts the journaled upload `start` would have
    /// resumed and any upload a lost Create reply may have left; `false` while the journaled
    /// upload could not be aborted, so its journal keeps it for the next run
    async fn discard(&self, start: Start) -> bool {
        let (upload, orphans) = match start {
            Start::Fresh { orphans } => (None, orphans),
            Start::Resume {
                upload, orphans, ..
            } => (Some(upload), orphans),
            Start::Completing { upload, .. } | Start::Sent { upload, .. } => (Some(upload), None),
        };
        if let Some(window) = orphans {
            self.sweep(upload.as_ref(), window).await;
        }
        let Some(upload) = upload else {
            return true;
        };
        match self.abort(&upload).await {
            Ok(AbortOutcome::Aborted) => {
                self.notice(
                    "the store already holds these bytes, so the journaled multipart upload was aborted"
                        .to_string(),
                );
                true
            }
            // completed or aborted already: nothing is left to clean up
            Ok(AbortOutcome::Gone) => true,
            Err(err) => {
                self.notice(format!(
                    "the store already holds these bytes, but the journaled multipart upload could not be aborted ({err:#}); its journal keeps it for the next run"
                ));
                false
            }
        }
    }

    fn left_open(&self, upload: &UploadId, cause: String) -> eyre::Report {
        eyre::Report::new(UploadLeftOpen {
            target: self.spec.target.to_string(),
            upload_id: upload.clone(),
            cause,
            journaled: self.ledger.is_some(),
        })
    }
}

fn classify_complete(
    response: WriteResponse,
    attempt: u32,
    whole: Option<Crc64Nvme>,
    if_match: bool,
) -> Result<CompleteStep, AttemptError> {
    let no_such_upload = || {
        if attempt == 0 {
            Err(fatal(
                "the multipart upload no longer exists (aborted elsewhere, or by a lifecycle rule)"
                    .into(),
            ))
        } else {
            Ok(CompleteStep::Ambiguous(format!(
                "CompleteMultipartUpload found no upload after an earlier attempt (retry {attempt}, counting an interrupted run's) got no usable reply, which may have completed it"
            )))
        }
    };
    let code = error_code(&response);
    match response.status {
        StatusCode::OK => match parse_complete_multipart_upload(&response.body) {
            Ok(S3Reply::Success(done)) => {
                if let (Some(sent), Some(stored)) = (whole, done.crc64nvme)
                    && sent != stored
                {
                    return Err(fatal(format!(
                        "the store computed CRC64NVME {stored} for an object sent as {sent}"
                    )));
                }
                Ok(CompleteStep::Done {
                    etag: done.etag,
                    version_id: version_of(&response)?,
                })
            }
            Ok(S3Reply::Error(error)) if error.is_transient() => {
                Err(AttemptError::transient(format!(
                    "CompleteMultipartUpload answered 200 with {error}"
                )))
            }
            Ok(S3Reply::Error(error)) => match error.code.as_str() {
                "InvalidPart" => Ok(CompleteStep::InvalidPart),
                "NoSuchUpload" => no_such_upload(),
                _ => Err(fatal(format!(
                    "CompleteMultipartUpload answered 200 with {error}"
                ))),
            },
            // a body cut off while S3 was still sending whitespace says nothing either way
            Err(err) => Err(AttemptError::transient(format!(
                "CompleteMultipartUpload reply from {} is unreadable: {err:#}",
                response.url
            ))),
        },
        StatusCode::PRECONDITION_FAILED if attempt == 0 => Ok(CompleteStep::Conflict),
        StatusCode::PRECONDITION_FAILED => Ok(CompleteStep::Ambiguous(format!(
            "CompleteMultipartUpload failed its condition (412) after an earlier attempt (retry {attempt}, counting an interrupted run's) got no usable reply, which may have been this write"
        ))),
        StatusCode::NOT_FOUND if code.as_deref() == Some("NoSuchUpload") => no_such_upload(),
        StatusCode::NOT_FOUND if if_match => Ok(CompleteStep::Conflict),
        StatusCode::CONFLICT if code.as_deref() == Some("ConditionalRequestConflict") => Ok(
            CompleteStep::Restart(
                "CompleteMultipartUpload conflicted with a concurrent write (409 ConditionalRequestConflict)"
                    .into(),
            ),
        ),
        StatusCode::BAD_REQUEST if code.as_deref() == Some("InvalidPart") => {
            Ok(CompleteStep::InvalidPart)
        }
        _ => Err(response.into_error("CompleteMultipartUpload")),
    }
}

/// Signals `signal` on fatal classification before releasing `permit`, so queued writers
/// waiting on the same transport budget observe the stop before admission
fn finish_write<T>(
    signal: &FailureSignal,
    permit: RequestSlot,
    result: Result<T, AttemptError>,
) -> Result<Option<T>, AttemptError> {
    if matches!(result, Err(AttemptError::Fatal(_))) {
        signal.stop_only();
    }
    drop(permit);
    result.map(Some)
}

/// Verifies `acks` is the exact sorted set `1..=plan.count()` with every planned part size
/// before `CompleteMultipartUpload` is ever built or sent
fn verify_complete_acks(plan: &PartPlan, acks: &[PartAck]) -> Result<()> {
    let expected = usize::from(plan.count());
    if acks.len() != expected {
        bail!(
            "refusing to complete multipart upload with {} of {expected} planned parts",
            acks.len()
        );
    }
    for (ack, number) in acks.iter().zip(plan.numbers()) {
        let (_, planned_len) = plan.range(number);
        if ack.number != number || ack.size != planned_len {
            bail!(
                "refusing to complete multipart upload: expected part {number} ({planned_len} bytes), got part {} ({} bytes)",
                ack.number,
                ack.size
            );
        }
    }
    Ok(())
}

/// The next tick of `ticker`, or never without one
async fn tick(ticker: Option<&mut tokio::time::Interval>) -> Option<tokio::time::Instant> {
    match ticker {
        Some(ticker) => Some(ticker.tick().await),
        None => std::future::pending().await,
    }
}

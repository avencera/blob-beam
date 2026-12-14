//! S3 and Google Cloud Storage uploads: one local file, a byte range of one, or a multi-object [`UploadPlan`] through
//! one global two-lane scheduler
//!
//! [`Uploader::prepare`] turns an [`UploadJob`] into a [`PreparedUpload`] only if it can run:
//! provider limits, the provider's conditional-write support, metadata room for any
//! [`ContentDigest::Metadata`] hash, and the part size against the memory budget are all
//! checked there, and a single `PutObject` or a multipart plan is chosen.
//! [`Uploader::prepare_plan`] checks an entire [`UploadPlan`] (target collisions and
//! [`WholeFileDigest`] groups included) before any byte is sent. [`Uploader::upload`] and
//! [`Uploader::upload_plan`] both run on the same global scheduler and report each object's
//! [`UploadOutcome`]: an upload whose reply was lost is proved with `HeadObject` before it
//! counts as done. With [`Overwrite::IfChecksumDiffers`], an object the store already holds
//! (same size, full-object CRC-64/NVME and metadata) is skipped after one local read instead.
//!
//! A part is read with `pread` from the source's one descriptor into a buffer from a pool sized
//! by the [`UploadBudget`] (around the page cache for multipart parts by default; see
//! [`ReadMode`]), checksummed (and, with [`ContentDigest::Report`], hashed as a BLAKE3
//! subtree) on the blocking pool, and only then waits for a request slot on the shared
//! [`Transport`], so disk reads never hold a connection and reading one part overlaps sending
//! another.
//!
//! GCS jobs use [`UploadTarget::gcs`] and a [`GcsWritePolicy`]. They verify the generation,
//! length and CRC32C. XML multipart uploads resume by matching a journal fingerprint against
//! the open uploads in the bucket. Only a conditional compose publishes a staged generation.
//! Use [`Uploader::list_gcs_uploads`] and [`Uploader::abort_gcs_upload`] for cleanup.
//! JSON resumable sessions recover offsets during a run and have no journal.
//!
//! # S3 resume
//!
//! A multipart upload keeps a journal in [`UploadConfig::state_dir`] (see [`StateDir`]): the
//! upload ID (saved before any part is sent), the write marker, acknowledged parts (saved
//! about once a second) and everything the upload is bound to. Running the same upload again
//! (same endpoint, bucket, key, source path and range) after a crash, a failed run or a dropped
//! future resumes it: `ListParts` decides which parts are still stored with exactly the saved
//! size, ETag and CRC, and only the others are sent. A journal whose binding no longer matches
//! (metadata, condition, part layout, checksum, digest mode, or a changed source file) aborts
//! its old upload and starts over. A run interrupted while completing proves the result with
//! `HeadObject` before anything is sent again. While a run holds the journal, a second run of
//! the same upload fails at once with "locked". When a `CreateMultipartUpload` needed a retry
//! (or a journal shows attempts whose reply was never saved), the other uploads of the same key
//! initiated while those attempts were sent are listed with `ListMultipartUploads` and aborted,
//! since a lost reply may have left one. The journal is removed once the outcome is settled
//! (unless it is `Unknown` because `HeadObject` failed, which the next run checks again), or
//! once the run has aborted its own upload.
//!
//! ```no_run
//! use blob_beam::source::{Addressing, S3Auth, S3Endpoint};
//! use blob_beam::upload::{
//!     ContentDigest, ObjectMetadata, Overwrite, S3ObjectTarget, StateDir, UploadConfig,
//!     UploadJob, UploadOutcome, UploadSource, Uploader,
//! };
//!
//! # async fn example() -> eyre::Result<()> {
//! let config = UploadConfig::new(StateDir::user_default()?);
//! let uploader = Uploader::new(config, blob_beam::upload::silent())?;
//! let target = S3ObjectTarget::new(
//!     S3Endpoint::new(None, "us-east-1", Addressing::Auto)?,
//!     "my-bucket".parse()?,
//!     "data/x.bin".parse()?,
//!     S3Auth::Unsigned,
//! );
//! let mut metadata = ObjectMetadata::new();
//! metadata.insert("run", "2026-12-01")?;
//! let prepared = uploader.prepare(UploadJob {
//!     source: UploadSource::open("/data/x.bin")?,
//!     target: blob_beam::upload::UploadTarget::s3(target,Overwrite::IfAbsent),
//!     metadata,
//!     digest: ContentDigest::Report,
//! })?;
//! let report = uploader.upload(&prepared).await?;
//! println!("BLAKE3 {:?}, {} parts resumed", report.blake3, report.parts_resumed);
//! match report.outcome {
//!     UploadOutcome::Uploaded { etag, .. } => println!("uploaded, ETag {etag}"),
//!     UploadOutcome::Skipped { etag, .. } => println!("already stored, ETag {etag}"),
//!     UploadOutcome::GcsUploaded { .. } | UploadOutcome::GcsSkipped { .. } => unreachable!(),
//!     UploadOutcome::Conflict => println!("the key already exists"),
//!     UploadOutcome::Unknown { reason } => println!("could not tell: {reason}"),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Wire protocol
//!
//! Pinned against the AWS API reference on 2026-12-01; the mock S3 in `tests/e2e/mock_s3.rs`
//! enforces exactly this set.
//!
//! Every object-creating request carries `x-amz-meta-blob-beam-write: <uuid v4>` (on
//! `PutObject` or `CreateMultipartUpload`; metadata on other verbs is ignored by S3) plus the
//! caller's `x-amz-meta-*`. With [`ChecksumMode::Crc64Nvme`]:
//!
//! | Request | Checksum headers | Body |
//! |---|---|---|
//! | `PutObject` | `x-amz-checksum-crc64nvme: <b64>` (no `x-amz-checksum-type`: it is not a `PutObject` request header, and a single PUT is always `FULL_OBJECT`) | the bytes |
//! | `CreateMultipartUpload` | `x-amz-checksum-algorithm: CRC64NVME`, `x-amz-checksum-type: FULL_OBJECT` | empty |
//! | `UploadPart` | `x-amz-checksum-crc64nvme: <b64 of the part>` | the part |
//! | `CompleteMultipartUpload` | `x-amz-checksum-crc64nvme: <b64 of the whole object>`, `x-amz-checksum-type: FULL_OBJECT` | `<Part><ChecksumCRC64NVME>…</ChecksumCRC64NVME><ETag>…</ETag><PartNumber>…</PartNumber></Part>` per part |
//! | `HeadObject` | `x-amz-checksum-mode: ENABLED` | — |
//!
//! With [`Overwrite::IfChecksumDiffers`], one checksum-mode `HeadObject` goes before the
//! `PutObject` or `CreateMultipartUpload` (whatever the [`ChecksumMode`]), and none with any
//! other [`Overwrite`].
//!
//! `<b64>` is standard base64 of the 8 checksum bytes, big-endian. `x-amz-sdk-checksum-algorithm`
//! is never sent (it is for SDKs). Per-part `<ChecksumCRC64NVME>` in the Complete body is
//! documented as optional; it is sent anyway, since no page says S3 accepts a `FULL_OBJECT`
//! Complete without it. With [`ChecksumMode::None`] none of these checksum headers or elements
//! is sent. Bodies go as `UNSIGNED-PAYLOAD` unless [`UploadConfig::payload`] asks for
//! [`PayloadSigning::Sha256`]; the small Complete body is always signed.
//!
//! Conditions (`If-None-Match: *`, `If-Match: <etag>`) go only on `PutObject` and
//! `CompleteMultipartUpload`, and are signed. A `412` is a failed condition; a `404` to
//! `If-Match` means the object is gone; a `409 ConditionalRequestConflict` on Complete means the
//! upload must start over with a new `CreateMultipartUpload`, and on `PutObject` that the
//! request may be retried.
//!
//! Replies: `PutObject` returns `ETag`, `x-amz-checksum-crc64nvme`, `x-amz-checksum-type:
//! FULL_OBJECT` and `x-amz-version-id` headers. `CompleteMultipartUploadResult` carries `ETag`,
//! `ChecksumCRC64NVME` and `ChecksumType` elements (and `x-amz-version-id` as a header), and may
//! arrive as `200 OK` whose body is an `<Error>`. `HeadObject` in checksum mode returns
//! `x-amz-checksum-crc64nvme` and `x-amz-checksum-type`. `ListParts` lists each part's
//! `PartNumber`, `ETag`, `Size` and `ChecksumCRC64NVME`, or `404 NoSuchUpload` once the upload
//! is completed or aborted. `AbortMultipartUpload` answers `204`, or `404 NoSuchUpload` for an
//! upload that no longer exists. `ListMultipartUploads` (`GET /?uploads&prefix=…`, paged with
//! `key-marker` and `upload-id-marker` from `NextKeyMarker`/`NextUploadIdMarker`) lists each
//! open upload's `Key`, `UploadId` and `Initiated`, sorted by key and then initiation time.
//!
//! Sources:
//! - <https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateMultipartUpload.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompletedPart.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListParts.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html>
//! - <https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html> (part and object limits)
//! - <https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html> (2 KB of user
//!   metadata)

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use eyre::{Result, bail};
use serde::{Deserialize, Serialize};

use crate::checksum::Crc64Nvme;
use crate::retry::{GaveUp, RetryNotice, RetryPolicy, retry};
use crate::s3proto::{ETag, UploadId, VersionId};
use crate::transport::{
    ObjectReply, Transport, TransportConfig, WriteBody, WriteMethod, WriteRequest,
};
use crate::types::{Blake3Hex, RedactedUrl};

pub(crate) mod digest;
mod file;
mod gcs;
mod growing;
mod journal;
mod limits;
mod listing;
mod metadata;
mod plan;
mod scheduler;
#[cfg(feature = "gcs-grpc")]
pub(crate) use scheduler::FailureSignal;
mod session;
mod streaming;
mod target;

use crate::gcs::{GcsObjectTarget, Generation};
pub use digest::{ContentDigest, RangeChecksum, UploadChecksum};
pub use file::{FileIdentity, LocalRange, ReadMode, UploadSource};
pub use gcs::{
    ConditionalWriteUnavailable, GcsInfo, GcsReceipt, GcsUploadInfo, GcsUploadKind, GcsWritePolicy,
    ShardPlan, WritePrecondition,
};
pub use growing::{GrowingFile, GrowingJob, GrowingLen, PreparedGrowing};
pub use journal::{JournaledUpload, StateDir, endpoint_label};
pub use limits::{
    ChecksumMode, MAX_PART_SIZE, MAX_PARTS, MAX_SINGLE_PUT, MIN_PART_SIZE, Overwrite, PartPlan,
    PartSize, PayloadSigning, Provider, S3Provider, SinglePutMax, UploadBudget,
};
pub(crate) use listing::Pages;
pub use listing::{
    AbortOutcome, BucketTarget, ListBucket, ListedEntry, MultipartUploadInfo, S3BucketTarget,
};
pub use metadata::{
    ContentHeader, META_PREFIX, MetadataName, ObjectMetadata, USER_METADATA_LIMIT,
    WRITE_MARKER_NAME, WriteMarker,
};
pub use plan::{
    BulkUploadOptions, BulkUploadReport, DEFAULT_HASH_AHEAD_BYTES, DEFAULT_MAX_OPEN_UPLOADS,
    DEFAULT_SMALL_STREAMS, PreparedUploadPlan, TreeFile, UploadPlan, WholeFileDigest,
    WholeFileDigestMode, WholeFileDigestReport, walk_tree,
};
pub use streaming::{StreamDigest, StreamLayout, StreamPartSize, UploadWriter, WriterJob};
pub use target::{ObjectTarget, RemoteObjectInfo, S3ObjectTarget};

use crate::pool::BufferPool;
use file::PartReads;
use limits::format_bytes;
use plan::BLAKE3_HEX_LEN;
use session::ObjectSpec;
use streaming::WriterLink;
use target::ObjectUrls;

/// How many times one upload starts over after `409 ConditionalRequestConflict` on Complete
pub const MAX_RESTARTS: u32 = 3;

/// How often acknowledged parts are written to an upload's journal by default
pub const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(1);

/// Upload engine settings; client settings (connections, stall timeout, HTTP/2) live in
/// [`TransportConfig`]
#[derive(Clone, Debug)]
pub struct UploadConfig {
    /// Memory for part buffers and the part size aimed for
    pub budget: UploadBudget,
    /// Target bytes per temporary object for explicitly selected gRPC writes (default 256 MiB)
    pub gcs_shard_size: PartSize,
    /// Objects up to this size go as one `PutObject`
    pub single_put_max: SinglePutMax,
    /// S3 checksum override. Leave unset for GCS, which always uses CRC32C
    pub checksum: Option<ChecksumMode>,
    /// Whether bodies are signed (SHA-256) or sent as `UNSIGNED-PAYLOAD`
    pub payload: PayloadSigning,
    /// Retries per request (per part, counted since that part's last acknowledgment)
    pub retry: RetryPolicy,
    /// How multipart uploads read their files: [`ReadMode::Direct`] (the default) reads parts
    /// around the page cache wherever the file allows it and buffered elsewhere (see
    /// [`UploadSource`]); single `PutObject`s, growing files and files hashed before they are
    /// uploaded always read buffered
    pub read_mode: ReadMode,
    /// Drop what buffered reads put in the page cache once each upload ends
    pub drop_page_cache: bool,
    /// Directory for atomic, generation-specific GCS receipts with BLAKE3
    pub gcs_sidecars: Option<PathBuf>,
    /// Where multipart upload journals live
    pub state_dir: StateDir,
    /// How often newly acknowledged parts are written to the journal; must be positive
    pub checkpoint_interval: Duration,
}

impl UploadConfig {
    /// The defaults (64 MiB parts in 4 GiB of buffers, 64 MiB single-PUT limit, the provider's
    /// checksum, unsigned payloads, default retries, direct reads, page-cache dropping,
    /// one-second checkpoints) with journals in `state_dir`
    pub fn new(state_dir: StateDir) -> Self {
        Self {
            budget: UploadBudget::default(),
            gcs_shard_size: PartSize::new(256 << 20).expect("valid shard size"),
            single_put_max: SinglePutMax::default(),
            checksum: None,
            payload: PayloadSigning::Unsigned,
            retry: RetryPolicy::default(),
            read_mode: ReadMode::Direct,
            drop_page_cache: true,
            state_dir,
            gcs_sidecars: None,
            checkpoint_interval: CHECKPOINT_INTERVAL,
        }
    }
}

/// What a plan settles for one of its jobs before [`Uploader::prepare_inner`] plans it
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PlanTerms {
    /// The part size a whole-file BLAKE3 report group needs
    pub(crate) part_size: Option<u64>,
    /// Whether a whole-file BLAKE3 metadata group hashes the file before it is uploaded
    pub(crate) hashed_ahead: bool,
}

/// A destination paired with a policy supported by that provider
#[derive(Clone, Debug)]
pub enum UploadTarget {
    /// An S3-compatible destination
    S3(S3ObjectTarget, Overwrite),
    /// A Cloud Storage destination
    Gcs(GcsObjectTarget, GcsWritePolicy),
}

impl UploadTarget {
    /// Binds an S3 overwrite policy to an object
    pub fn s3(target: S3ObjectTarget, overwrite: Overwrite) -> Self {
        Self::S3(target, overwrite)
    }
    /// Binds a Cloud Storage policy to an object
    pub fn gcs(target: GcsObjectTarget, policy: GcsWritePolicy) -> Self {
        Self::Gcs(target, policy)
    }

    fn comparison(&self) -> UploadChecksum {
        match self {
            Self::S3(_, overwrite) if overwrite.skips_matching() => UploadChecksum::Crc64Nvme,
            Self::Gcs(_, GcsWritePolicy::SkipIfChecksumMatches) => UploadChecksum::Crc32c,
            _ => UploadChecksum::None,
        }
    }
}

impl fmt::Display for UploadTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::S3(t, _) => t.fmt(f),
            Self::Gcs(t, _) => write!(f, "gs://{}/{}", t.identity().bucket, t.identity().object),
        }
    }
}

/// Provider-specific metadata from inspecting an object
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum ObjectInfo {
    /// S3 object metadata
    S3(RemoteObjectInfo),
    /// Cloud Storage object metadata
    Gcs(GcsInfo),
}

/// The object to remove, pinned to the owned version on Cloud Storage
pub enum DeleteTarget<'a> {
    /// S3 DeleteObject
    S3(&'a S3ObjectTarget),
    /// Delete only this Cloud Storage generation
    Gcs(&'a GcsObjectTarget, Generation),
}
impl<'a> From<&'a S3ObjectTarget> for DeleteTarget<'a> {
    fn from(target: &'a S3ObjectTarget) -> Self {
        Self::S3(target)
    }
}

#[derive(Clone, Debug)]
enum PreparedKind {
    S3(ObjectSpec),
    Gcs(gcs::Plan),
}
impl PreparedKind {
    fn checksum(&self) -> UploadChecksum {
        match self {
            Self::S3(spec) => spec.checksum.into(),
            Self::Gcs(_) => UploadChecksum::Crc32c,
        }
    }
    fn s3(&self) -> &ObjectSpec {
        let Self::S3(spec) = self else {
            unreachable!("only S3 jobs enter S3 sessions")
        };
        spec
    }
}

/// One upload as asked for; [`Uploader::prepare`] checks it can run
#[derive(Clone, Debug)]
pub struct UploadJob {
    /// The local bytes
    pub source: UploadSource,
    /// The object to write
    pub target: UploadTarget,
    /// User metadata for the new object
    pub metadata: ObjectMetadata,
    /// Whether the upload also reports the object's BLAKE3
    pub digest: ContentDigest,
}

/// How a prepared upload sends its bytes
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UploadMethod {
    /// One S3 PUT, XML PUT or direct GCS gRPC write
    Single,
    /// Ordered JSON or gRPC resumable upload
    Resumable {
        /// Maximum payload of a chunk
        chunk_size: u64,
    },
    /// Independent gRPC streams published in one Cloud Storage compose
    Sharded {
        /// Ordered layout of the temporary objects
        #[serde(flatten)]
        plan: ShardPlan,
    },
    /// XML multipart upload to a temporary object followed by guarded GCS compose
    Composed {
        /// The XML parts of the single source
        #[serde(flatten)]
        plan: PartPlan,
    },
    /// A multipart upload
    Multipart {
        /// The parts
        #[serde(flatten)]
        plan: PartPlan,
    },
}

/// An upload that [`Uploader::prepare`] found feasible; the only thing
/// [`Uploader::upload`] accepts
#[derive(Clone, Debug)]
pub struct PreparedUpload {
    job: UploadJob,
    method: UploadMethod,
    reads: PartReads,
    kind: PreparedKind,
    workers: usize,
}

impl PreparedUpload {
    /// The job
    pub fn job(&self) -> &UploadJob {
        &self.job
    }

    /// Single `PutObject` or multipart, and the part layout
    pub fn method(&self) -> UploadMethod {
        self.method
    }

    /// How the file is planned to be read; [`UploadReport::read_mode`] says how it was, which
    /// is buffered when the file could not be reopened for direct reads
    pub fn read_mode(&self) -> ReadMode {
        self.reads.mode()
    }

    /// The checksum that will be sent
    pub fn checksum(&self) -> UploadChecksum {
        self.kind.checksum()
    }

    /// Parts read or sent at once: one buffer per connection for sending plus as many read
    /// ahead, within the memory budget
    pub fn workers(&self) -> usize {
        self.workers
    }
}

/// How an upload was shown to have landed
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Confirmation {
    /// The store's own success reply
    Reply,
    /// A `HeadObject` after an ambiguous reply, matching this write's marker, size and checksum
    Head,
}

/// What an upload achieved
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum UploadOutcome {
    /// The object holds exactly the source bytes
    Uploaded {
        /// The object's ETag
        etag: ETag,
        /// The object's CRC-64/NVME, when the upload sent one
        crc64nvme: Option<Crc64Nvme>,
        /// The version ID, on a versioned bucket
        version_id: Option<VersionId>,
        /// What showed it landed
        confirmed_by: Confirmation,
    },
    /// [`Overwrite::IfChecksumDiffers`] found the source's bytes already stored (same size,
    /// full-object CRC-64/NVME and metadata), so nothing was sent and the object was left as it
    /// is
    Skipped {
        /// The stored object's ETag
        etag: ETag,
        /// The stored full-object CRC-64/NVME, equal to the source's
        crc64nvme: Crc64Nvme,
        /// The stored version's ID, on a versioned bucket
        version_id: Option<VersionId>,
    },
    /// Cloud Storage confirmed this generation
    GcsUploaded {
        /// Verified object version
        receipt: GcsReceipt,
        /// Evidence of publication
        confirmed_by: Confirmation,
    },
    /// An existing generation matched the requested bytes and metadata
    GcsSkipped {
        /// Matching object version
        receipt: GcsReceipt,
    },
    /// The condition (`If-None-Match: *` or `If-Match`) failed: the object exists, or is not the
    /// one named, so nothing was written
    Conflict,
    /// A reply was lost and what is stored now could not be shown to be this write
    Unknown {
        /// What was seen
        reason: String,
    },
}

impl UploadOutcome {
    /// Whether either provider confirmed the source bytes or an existing match
    pub fn holds_source(&self) -> bool {
        matches!(
            self,
            Self::Uploaded { .. }
                | Self::Skipped { .. }
                | Self::GcsUploaded { .. }
                | Self::GcsSkipped { .. }
        )
    }
}

/// A non-secret reference to local work left after publication
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CleanupRef {
    /// A GCS journal with outstanding resource cleanup
    GcsJournal(String),
    /// A generation-specific receipt that could not be saved
    Sidecar(String),
    /// Both a GCS journal cleanup and a local sidecar receipt write remain pending
    GcsJournalAndSidecar {
        /// Pending GCS journal name
        journal: String,
        /// Sidecar receipt filename that could not be saved
        sidecar: String,
    },
}

/// What one upload did
#[derive(Clone, Debug, Serialize)]
pub struct UploadReport {
    /// The object URL
    pub target: RedactedUrl,
    /// The local file, or `None` for a stream written through an [`UploadWriter`]
    pub source: Option<PathBuf>,
    /// Where the range starts in the file (0 for a growing file or a stream)
    pub offset: u64,
    /// The object size, or zero for a stream rejected before its length was known
    pub size: u64,
    /// The result
    #[serde(flatten)]
    pub outcome: UploadOutcome,
    /// Single `PutObject` or multipart
    pub method: UploadMethod,
    /// How the file was read: `None` for a stream written through an [`UploadWriter`]
    pub read_mode: Option<ReadMode>,
    /// The checksum sent
    pub checksum: UploadChecksum,
    /// Local action still needed after a verified publication
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cleanup_pending: Option<CleanupRef>,
    /// Body bytes handed to connections, retries and resends included
    pub sent_bytes: u64,
    /// Bytes the store acknowledged (parts or the single PUT); resent parts count again
    pub confirmed_bytes: u64,
    /// Wall time
    pub elapsed_secs: f64,
    /// Requests retried
    pub retries: u64,
    /// Fresh multipart uploads after `409 ConditionalRequestConflict`
    pub restarts: u32,
    /// Parts sent again after an `InvalidPart` reconcile
    pub resent_parts: u32,
    /// Parts a journaled earlier run had sent and `ListParts` still shows, so this run did not
    /// send them
    pub parts_resumed: u32,
    /// The object's BLAKE3, with [`ContentDigest::Report`] or [`ContentDigest::Metadata`] and
    /// an outcome that [holds the source](UploadOutcome::holds_source); a skipped object's
    /// comes from the read that compared its CRC
    pub blake3: Option<Blake3Hex>,
}

impl UploadReport {
    /// Megabytes per second over the source size
    pub fn mb_per_sec(&self) -> f64 {
        if self.elapsed_secs > 0.0 {
            self.size as f64 / 1e6 / self.elapsed_secs
        } else {
            0.0
        }
    }
}

/// Progress and problems reported while uploading; URLs are redacted and upload IDs never
/// appear
#[derive(Clone, Debug)]
pub enum UploadEvent {
    /// A request failed transiently and will be retried
    Retrying {
        /// The object
        target: RedactedUrl,
        /// The retry number since the last success of this request
        attempt: u32,
        /// The wait before it
        delay: Duration,
        /// Why
        reason: String,
    },
    /// The multipart upload starts over with a new upload ID
    Restarting {
        /// The object
        target: RedactedUrl,
        /// Why
        reason: String,
    },
    /// `CompleteMultipartUpload` said `InvalidPart`; parts that `ListParts` does not show as
    /// acknowledged are sent again
    Reconciling {
        /// The object
        target: RedactedUrl,
        /// Parts sent again
        resend: u32,
    },
    /// A reply was ambiguous; `HeadObject` decides whether this write landed
    Confirming {
        /// The object
        target: RedactedUrl,
        /// What was ambiguous
        reason: String,
    },
    /// A journaled multipart upload from an earlier run continues
    Resuming {
        /// The object
        target: RedactedUrl,
        /// Parts already stored that are not sent again
        parts_done: u32,
        /// Parts in all
        parts_total: u32,
    },
    /// [`Overwrite::IfChecksumDiffers`] found an object of the source's size with a
    /// full-object CRC-64/NVME and this upload's metadata, so the source is read once to
    /// compare its CRC before anything is sent. Not sent when the pass that hashed the source
    /// ahead for a [`ContentDigest::Metadata`] digest already took its CRC
    Comparing {
        /// The object
        target: RedactedUrl,
        /// Bytes read to compare
        bytes: u64,
    },
    /// Something about the journal or an old upload could not be done; the upload goes on
    Notice {
        /// The object
        target: RedactedUrl,
        /// What happened
        message: String,
    },
    /// Periodic progress snapshot during a bulk plan run (when
    /// [`BulkUploadOptions::progress_interval`] is set)
    Progress {
        /// `UploadPart` requests currently holding a transport slot on the wire
        active_parts: usize,
        /// `PutObject` requests currently holding a transport slot on the wire
        active_puts: usize,
        /// Body bytes acknowledged by the store so far across this uploader
        bytes_confirmed: u64,
    },
}

impl fmt::Display for UploadEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Retrying {
                target,
                attempt,
                delay,
                reason,
            } => write!(
                f,
                "retry {attempt} in {:.1}s for {target}: {reason}",
                delay.as_secs_f64()
            ),
            Self::Restarting { target, reason } => write!(f, "restarting {target}: {reason}"),
            Self::Reconciling { target, resend } => write!(
                f,
                "reconciling {target} after InvalidPart: resending {resend} parts"
            ),
            Self::Confirming { target, reason } => {
                write!(f, "checking {target} with HEAD: {reason}")
            }
            Self::Resuming {
                target,
                parts_done,
                parts_total,
            } => write!(
                f,
                "resuming {target}: {parts_done} of {parts_total} parts already stored"
            ),
            Self::Comparing { target, bytes } => write!(
                f,
                "comparing {target}: the stored object has the same size and a CRC64NVME, reading {:.1} MB to compare",
                *bytes as f64 / 1e6
            ),
            Self::Notice { target, message } => write!(f, "{target}: {message}"),
            Self::Progress {
                active_parts,
                active_puts,
                bytes_confirmed,
            } => write!(
                f,
                "progress: {active_parts} active parts, {active_puts} active puts, {:.1} MB confirmed",
                *bytes_confirmed as f64 / 1e6
            ),
        }
    }
}

/// Instantaneous activity counters across every upload sharing an [`Uploader`]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct UploadCounters {
    /// `UploadPart` requests currently holding a transport slot on the wire
    pub active_parts: usize,
    /// `PutObject` requests currently holding a transport slot on the wire
    pub active_puts: usize,
    /// Body bytes handed to connections so far, retries included
    pub bytes_sent: u64,
    /// Body bytes acknowledged by the store so far
    pub bytes_confirmed: u64,
    /// Bytes of the memory budget held in part buffers now
    pub buffered_bytes: u64,
    /// The most bytes of the memory budget held in part buffers at once so far
    pub peak_buffered_bytes: u64,
}

/// A callback for [`UploadEvent`]s
pub type UploadEventSink = Arc<dyn Fn(&UploadEvent) + Send + Sync>;

/// An [`UploadEventSink`] that ignores everything
pub fn silent() -> UploadEventSink {
    Arc::new(|_| {})
}

/// A failed multipart upload that could not be aborted, so it still holds its parts
///
/// The upload ID is a capability, so it stays out of `Display` and `Debug`; read it with
/// [`UploadLeftOpen::upload_id`] to abort the upload by hand
pub struct UploadLeftOpen {
    target: String,
    upload_id: UploadId,
    cause: String,
    /// Whether a journal keeps the upload for the next run (a file upload) or nothing does (a
    /// stream or a growing file)
    journaled: bool,
}

impl UploadLeftOpen {
    /// The object, as `s3://bucket/key`
    pub fn target(&self) -> &str {
        &self.target
    }

    /// The open upload's ID, for `aws s3api abort-multipart-upload --upload-id`
    pub fn upload_id(&self) -> &UploadId {
        &self.upload_id
    }
}

impl fmt::Display for UploadLeftOpen {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.journaled {
            write!(
                f,
                "{}; the multipart upload for {} could not be aborted and still holds its parts. Its journal keeps it, so running the same upload again resumes it (or aborts it, if the upload changed); otherwise `blob-beam uploads abort` or an AbortIncompleteMultipartUpload lifecycle rule removes it",
                self.cause, self.target
            )
        } else {
            write!(
                f,
                "{}; the multipart upload for {} could not be aborted and still holds its parts until `blob-beam uploads abort` or an AbortIncompleteMultipartUpload lifecycle rule removes it",
                self.cause, self.target
            )
        }
    }
}

impl fmt::Debug for UploadLeftOpen {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UploadLeftOpen")
            .field("target", &self.target)
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

impl std::error::Error for UploadLeftOpen {}

/// Refuses [`Overwrite::IfChecksumDiffers`] for bytes not known before they are sent, which
/// cannot be compared with the stored object up front
fn check_streamed_overwrite(
    target: &S3ObjectTarget,
    overwrite: &Overwrite,
    what: &str,
) -> Result<()> {
    if overwrite.skips_matching() {
        bail!(
            "{target}: skipping an object the store already holds needs the source's bytes before the upload starts, which {what} cannot give; upload it as a closed file instead"
        );
    }
    Ok(())
}

/// Refuses a condition the provider is not known to honor, which would silently overwrite
fn check_condition(target: &S3ObjectTarget, overwrite: &Overwrite) -> Result<()> {
    let provider = target.provider;
    if overwrite.is_conditional() && !provider.conditional_writes() {
        bail!(
            "{target} is on a provider ({provider}) whose conditional writes are untested, so --if-absent/--if-match could silently overwrite; set the provider explicitly if it honors If-None-Match and If-Match on PutObject and CompleteMultipartUpload"
        );
    }
    Ok(())
}

fn check_s3_metadata(metadata: &ObjectMetadata) -> Result<()> {
    if !metadata.1.is_empty() {
        bail!("content properties require a gs:// destination")
    }
    Ok(())
}

struct Inner {
    transport: Transport,
    config: UploadConfig,
    pool: BufferPool,
    events: UploadEventSink,
    bytes_sent: AtomicU64,
    bytes_confirmed: AtomicU64,
    active_parts: AtomicUsize,
    active_puts: AtomicUsize,
}

/// The shared uploader: one [`Transport`] (HTTP client and request budget) and one buffer
/// pool for every upload it runs
#[derive(Clone)]
pub struct Uploader {
    inner: Arc<Inner>,
}

impl fmt::Debug for Uploader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Uploader")
            .field("transport", &self.inner.transport)
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl Uploader {
    /// Builds an uploader on its own transport with [`TransportConfig::default`]
    pub fn new(config: UploadConfig, events: UploadEventSink) -> Result<Self> {
        Ok(Self::with_transport(
            Transport::new(TransportConfig::default())?,
            config,
            events,
        ))
    }

    /// Builds an uploader on `transport`, sharing its client and request budget with whatever
    /// else uses it (a [`crate::Fetcher`] pulling what this pushes, say)
    pub fn with_transport(
        transport: Transport,
        config: UploadConfig,
        events: UploadEventSink,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                pool: BufferPool::new(config.budget.memory()),
                transport,
                config,
                events,
                bytes_sent: AtomicU64::new(0),
                bytes_confirmed: AtomicU64::new(0),
                active_parts: AtomicUsize::new(0),
                active_puts: AtomicUsize::new(0),
            }),
        }
    }

    /// The engine settings
    pub fn config(&self) -> &UploadConfig {
        &self.inner.config
    }

    /// The transport, to share with other engines
    pub fn transport(&self) -> &Transport {
        &self.inner.transport
    }

    /// Body bytes handed to connections so far by every upload of this uploader
    pub fn bytes_sent(&self) -> u64 {
        self.inner.bytes_sent.load(Ordering::Relaxed)
    }

    /// Instantaneous active request counts and byte totals across this uploader
    pub fn counters(&self) -> UploadCounters {
        UploadCounters {
            active_parts: self.inner.active_parts.load(Ordering::Relaxed),
            active_puts: self.inner.active_puts.load(Ordering::Relaxed),
            bytes_sent: self.inner.bytes_sent.load(Ordering::Relaxed),
            bytes_confirmed: self.inner.bytes_confirmed.load(Ordering::Relaxed),
            buffered_bytes: self.inner.pool.lent_bytes(),
            peak_buffered_bytes: self.inner.pool.peak_lent_bytes(),
        }
    }

    pub(crate) fn pool_fits(&self, len: u64) -> bool {
        self.inner.pool.fits(len)
    }

    fn emit(&self, event: UploadEvent) {
        (self.inner.events)(&event);
    }

    /// Checks that `job` can run and plans it: refuses a condition the provider does not honor,
    /// picks one `PutObject` when the object is at most `single_put_max` and fits the memory
    /// budget, and otherwise a multipart plan whose part size fits both S3's limits and the
    /// budget
    pub fn prepare(&self, job: UploadJob) -> Result<PreparedUpload> {
        self.prepare_inner(job, PlanTerms::default())
    }

    pub(crate) fn prepare_inner(&self, job: UploadJob, terms: PlanTerms) -> Result<PreparedUpload> {
        let config = &self.inner.config;
        if config.checkpoint_interval.is_zero() {
            bail!("the journal checkpoint interval must be positive");
        }
        if let Some(key) = job.digest.metadata_key() {
            job.metadata.check_additional(&[(key, BLAKE3_HEX_LEN)])?;
        }
        let UploadTarget::S3(target, overwrite) = &job.target else {
            return gcs::prepare(self, job, terms);
        };
        check_condition(target, overwrite)?;
        check_s3_metadata(&job.metadata)?;
        let provider = target.provider;
        let checksum = config
            .checksum
            .unwrap_or_else(|| provider.default_checksum());
        let pool = &self.inner.pool;
        let len = job.source.len();
        let connections = self.inner.transport.config().connections.get();
        let single_max = config.single_put_max.get().min(provider.max_request());
        let (method, buffer) = if len <= single_max && pool.fits(len) {
            (UploadMethod::Single, len)
        } else {
            let plan = match terms.part_size {
                Some(size) => PartPlan::with_exact_part_size(len, size, provider.into())?,
                None => match &job.digest {
                    ContentDigest::None | ContentDigest::Metadata { .. } => {
                        PartPlan::new(len, config.budget.part_size(), provider.into())?
                    }
                    ContentDigest::Report => {
                        PartPlan::power_of_two(len, config.budget.part_size(), provider.into())?
                    }
                },
            };
            if !pool.fits(plan.part_size()) {
                bail!(
                    "{} needs {} parts (within 10,000 parts, and a power of two for a BLAKE3 report), which is more than the {} memory budget; raise the memory budget",
                    format_bytes(len),
                    format_bytes(plan.part_size()),
                    format_bytes(config.budget.memory())
                );
            }
            (UploadMethod::Multipart { plan }, plan.part_size())
        };
        let parts = match method {
            UploadMethod::Sharded { .. }
            | UploadMethod::Resumable { .. }
            | UploadMethod::Composed { .. } => unreachable!(),
            UploadMethod::Single => 1,
            UploadMethod::Multipart { plan } => usize::from(plan.count()),
        };
        let buffers = usize::try_from(pool.buffers_of(buffer)).unwrap_or(usize::MAX);
        let workers = buffers.min(connections.saturating_mul(2)).min(parts).max(1);
        // a file hashed before it is uploaded is read buffered, so the upload finds the bytes
        // the hash read in the page cache instead of reading the disk a second time
        let reads = match method {
            UploadMethod::Multipart { plan }
                if !terms.hashed_ahead && job.digest.metadata_key().is_none() =>
            {
                job.source.part_reads(config.read_mode, plan.part_size())
            }
            _ => PartReads::Buffered,
        };
        Ok(PreparedUpload {
            kind: PreparedKind::S3(ObjectSpec {
                target: target.clone(),
                overwrite: overwrite.clone(),
                reporting: job.digest.is_report(),
                checksum,
            }),
            job,
            method,
            reads,
            workers,
        })
    }

    /// Checks that a stream can run and starts its [`UploadWriter`]: refuses a condition the
    /// provider does not honor, [`Overwrite::IfChecksumDiffers`] (a stream's bytes are not
    /// known before they are sent), and a part size outside the provider's limits or the memory
    /// budget. Must be called inside a Tokio runtime, which runs the writer's parts (and its
    /// abort, if the writer is dropped unfinished)
    pub fn writer(&self, job: WriterJob) -> Result<UploadWriter> {
        self.writer_with_max_parts(job, MAX_PARTS)
    }

    /// [`Uploader::writer`] with fewer than S3's 10,000 parts allowed, so tests reach the cap
    /// with a few parts
    #[doc(hidden)]
    pub fn writer_with_max_parts(&self, job: WriterJob, max_parts: u16) -> Result<UploadWriter> {
        let UploadTarget::S3(target, overwrite) = job.target else {
            return gcs::writer(self, job);
        };
        check_streamed_overwrite(&target, &overwrite, "a stream")?;
        check_condition(&target, &overwrite)?;
        check_s3_metadata(&job.metadata)?;
        let config = &self.inner.config;
        let provider = target.provider;
        let layout = StreamLayout::new(
            job.part_size,
            job.digest,
            config.budget.part_size(),
            provider.into(),
        )?
        .with_max_parts(max_parts);
        let max_in_flight = self.stream_workers(layout)?;
        let spec = ObjectSpec {
            target,
            overwrite,
            reporting: job.digest == StreamDigest::Report,
            checksum: config
                .checksum
                .unwrap_or_else(|| provider.default_checksum()),
        };
        let link = Arc::new(WriterLink::new());
        let (parts, done) = session::start_writer(self, spec, job.metadata, layout, link.clone())?;
        Ok(UploadWriter::new(
            layout,
            self.inner.pool.clone(),
            max_in_flight,
            link,
            parts,
            done,
        ))
    }

    /// Checks that a growing-file upload can run: the condition (not
    /// [`Overwrite::IfChecksumDiffers`], since the file's bytes are not all known before the
    /// upload starts), and a part size (from its expected length) within the provider's limits
    /// and the memory budget
    pub fn prepare_growing(&self, job: GrowingJob) -> Result<PreparedGrowing> {
        let UploadTarget::S3(target, overwrite) = &job.target else {
            return gcs::prepare_growing(self, job);
        };
        check_streamed_overwrite(target, overwrite, "a growing file")?;
        check_condition(target, overwrite)?;
        check_s3_metadata(&job.metadata)?;
        let config = &self.inner.config;
        let provider = target.provider;
        let layout = StreamLayout::new(
            StreamPartSize::SizeHint(job.expected_len),
            job.digest,
            config.budget.part_size(),
            provider.into(),
        )?;
        let workers = self.stream_workers(layout)?;
        Ok(PreparedGrowing {
            kind: PreparedKind::S3(ObjectSpec {
                target: target.clone(),
                overwrite: overwrite.clone(),
                reporting: job.digest == StreamDigest::Report,
                checksum: config
                    .checksum
                    .unwrap_or_else(|| provider.default_checksum()),
            }),
            job,
            layout,
            workers,
        })
    }

    /// Parts a stream of `layout` holds at once: one buffer per connection for sending plus as
    /// many filling, within the memory budget; refuses parts the budget cannot hold
    fn stream_workers(&self, layout: StreamLayout) -> Result<usize> {
        let pool = &self.inner.pool;
        if !pool.fits(layout.part_size()) {
            bail!(
                "{} parts are more than the {} memory budget; raise the memory budget or lower the part size",
                format_bytes(layout.part_size()),
                format_bytes(self.inner.config.budget.memory())
            );
        }
        let buffers = usize::try_from(pool.buffers_of(layout.part_size())).unwrap_or(usize::MAX);
        let connections = self.inner.transport.config().connections.get();
        Ok(buffers.min(connections.saturating_mul(2)).max(1))
    }

    /// Validates an entire [`UploadPlan`] before any byte is sent: every job goes through
    /// [`Uploader::prepare`], colliding targets are refused, and every [`WholeFileDigest`]
    /// group is checked for contiguity, alignment and metadata capacity
    pub fn prepare_plan(&self, plan: &UploadPlan) -> Result<PreparedUploadPlan> {
        plan::prepare_plan(self, plan)
    }

    /// Uploads a prepared object on the shared upload scheduler; see [`UploadOutcome`] for
    /// what `Ok` can mean, and the module docs for how a journaled multipart upload resumes.
    /// An integrity error may follow publication. A failed S3 multipart upload
    /// is then either aborted (and its journal removed) or left to resume, as is an upload whose
    /// future is dropped; an [`UploadLeftOpen`] error says the abort itself failed
    pub async fn upload(&self, prepared: &PreparedUpload) -> Result<UploadReport> {
        scheduler::run_single(self, prepared).await
    }

    /// Uploads a growing file as its producer commits bytes, on its own part queue; see
    /// [`GrowingFile`] for the producer contract. Nothing is journaled, so a failed or
    /// interrupted run aborts its multipart upload (best effort) and starts over when run again
    pub async fn upload_growing(&self, prepared: &PreparedGrowing) -> Result<UploadReport> {
        scheduler::run_growing_single(self, prepared).await
    }

    /// Uploads every object in `plan` under one global scheduler (LPT large lane with shared
    /// oldest-open-first part queue, independent small lane with reserved buffer space, and
    /// bounded hash-ahead for metadata digests)
    ///
    /// Every job is prepared up front via [`Uploader::prepare_plan`], so infeasible plans fail
    /// before any byte is sent. On the first fatal error, no new work is scheduled, in-flight
    /// requests drain, every interrupted multipart session flushes and keeps its journal for
    /// resume, and that error is returned
    pub async fn upload_plan(
        &self,
        plan: &UploadPlan,
        options: BulkUploadOptions,
    ) -> Result<BulkUploadReport> {
        let prepared = self.prepare_plan(plan)?;
        scheduler::run_plan(self, prepared, options).await
    }

    /// Inspect S3 with a checksum-mode HEAD or GCS with a JSON metadata request
    ///
    /// A `404` is [`ObjectReply::Missing`]. A `403` is [`ObjectReply::Forbidden`]: S3 answers
    /// it for a missing key when the caller may not `s3:ListBucket` there, so a caller holding
    /// a prefix-scoped grant can fall back to listing the exact key. Other statuses, transport
    /// failures and exhausted retries are errors; [`ObjectReply::into_option`] gives `None` for
    /// a missing object and an error for a `403`
    pub async fn head(&self, target: &ObjectTarget) -> Result<ObjectReply<ObjectInfo>> {
        match target {
            ObjectTarget::S3(t) => self
                .head_at(&ObjectUrls::new(t)?)
                .await?
                .try_map(|x| Ok(ObjectInfo::S3(x))),
            ObjectTarget::Gcs(t) => gcs::head(self, t, None)
                .await?
                .try_map(|x| Ok(ObjectInfo::Gcs(x))),
        }
    }

    async fn head_at(&self, urls: &ObjectUrls) -> Result<ObjectReply<RemoteObjectInfo>> {
        let notice = |notice: RetryNotice| {
            self.emit(UploadEvent::Retrying {
                target: urls.object.clone(),
                attempt: notice.attempt,
                delay: notice.delay,
                reason: format!("HeadObject: {}", notice.reason),
            });
        };
        self.head_reply(urls, notice)
            .await?
            .try_map(|headers| RemoteObjectInfo::from_headers(&headers))
    }

    /// Deletes an S3 object or one pinned GCS generation, retrying transient failures
    ///
    /// S3 answers `204` whether or not the key existed, so `Ok` says only that no object is
    /// left there. A `404 NoSuchKey`, which some S3-compatible stores send for a missing key
    /// (or for a retry whose earlier attempt deleted it), counts as done too; any other status
    /// is an error. On a versioned bucket this adds a delete marker
    ///
    /// The S3 delete is unconditional, and so is each retry, as in the AWS SDKs: when a first
    /// attempt deleted the object but its reply was lost, a retry deletes whatever another
    /// writer put at the key in between, and on a versioned bucket it adds a second delete
    /// marker
    pub async fn delete_object<'a>(&self, target: impl Into<DeleteTarget<'a>>) -> Result<()> {
        let target = match target.into() {
            DeleteTarget::S3(t) => t,
            DeleteTarget::Gcs(t, generation) => return gcs::delete(self, t, generation).await,
        };
        let urls = ObjectUrls::new(target)?;
        let notice = |notice: RetryNotice| {
            self.emit(UploadEvent::Retrying {
                target: urls.object.clone(),
                attempt: notice.attempt,
                delay: notice.delay,
                reason: format!("DeleteObject: {}", notice.reason),
            });
        };
        retry(&self.inner.config.retry, notice, |_| async {
            let request = WriteRequest::new(
                WriteMethod::Delete,
                &urls.object,
                &urls.auth,
                WriteBody::empty(),
            );
            let response = self.inner.transport.send_write(request).await?;
            match response.status {
                status if status.is_success() => Ok(()),
                http::StatusCode::NOT_FOUND
                    if response
                        .s3_error()
                        .is_some_and(|error| error.code.as_str() == "NoSuchKey") =>
                {
                    Ok(())
                }
                _ => Err(response.into_error("DeleteObject")),
            }
        })
        .await
        .map_err(GaveUp::into_report)
    }

    /// One checksum-mode `HeadObject` of `urls`, with retries told to `notice`, under the
    /// shared transport's request budget
    async fn head_reply(
        &self,
        urls: &ObjectUrls,
        notice: impl FnMut(RetryNotice),
    ) -> Result<ObjectReply<http::HeaderMap>> {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "x-amz-checksum-mode",
            http::HeaderValue::from_static("ENABLED"),
        );
        let object = urls.remote();
        retry(&self.inner.config.retry, notice, |_| {
            self.inner.transport.head(&object, &headers)
        })
        .await
        .map_err(GaveUp::into_report)
    }
}

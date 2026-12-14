//! Cloud Storage publication, metadata and generation-specific receipts

mod compose;
#[cfg(feature = "gcs-grpc")]
mod grpc;
mod journal;
#[cfg(feature = "gcs-grpc")]
mod shards;
pub use journal::ShardPlan;
mod mpu;
pub use mpu::{GcsUploadInfo, GcsUploadKind};
mod stream;
use super::session::{SessionInit, SessionRun};
use super::{MAX_PARTS, PartPlan};
use crate::gcs::GcsBucketTarget;
use serde_json::json;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use eyre::{Result, bail, ensure, eyre};
use http::{HeaderMap, HeaderName, StatusCode};
use serde::{Deserialize, Serialize};

use super::scheduler::{FailureSignal, LargeLane, PlanActivity};
use super::{
    Confirmation, ContentHeader, GcsObjectTarget, Generation, GrowingJob, ObjectMetadata,
    PartReads, PayloadSigning, PlanTerms, PreparedGrowing, PreparedKind, PreparedUpload, Provider,
    ReadMode, StreamLayout, StreamPartSize, UploadChecksum, UploadJob, UploadMethod, UploadOutcome,
    UploadReport, UploadTarget, UploadWriter, Uploader, WRITE_MARKER_NAME, WriteMarker, WriterJob,
};
use crate::checksum::Crc32c;
use crate::gcs_auth::{BearerAuth, GcsAuth};
use crate::retry::{AttemptError, GaveUp, parse_retry_after, retry};
use crate::sigv4::{encode_path, encode_query_component};
use crate::source::{Auth, RemoteObject};
use crate::state::{AtomicWrite, write_atomic};
use crate::transport::{
    ObjectReply, RequestSlot, WriteBody, WriteMethod, WriteRequest, WriteResponse,
};
use crate::types::{Blake3Hex, RedactedUrl, parse_decimal};

pub(super) use stream::{growing, writer};

pub(super) const CHUNK: u64 = 8 << 20;
const SINGLE: u64 = 16 << 20;
// both conditions were checked at finalization by live_resumable_finalization_barriers
const GUARDED_RESUMABLE: bool = true;

/// The destination condition on a Cloud Storage publication
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WritePrecondition {
    /// Replace any live object
    Unconditional,
    /// Create only when no live object exists
    IfAbsent,
    /// Replace only the specified live generation
    IfGenerationMatch(Generation),
}
impl WritePrecondition {
    fn wire(self) -> Option<u64> {
        match self {
            Self::Unconditional => None,
            Self::IfAbsent => Some(0),
            Self::IfGenerationMatch(g) => Some(g.get()),
        }
    }
}

/// How to publish a Cloud Storage object
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GcsWritePolicy {
    /// Apply the condition when publishing
    Write(WritePrecondition),
    /// Compare first, then replace unconditionally on a miss
    SkipIfChecksumMatches,
}

/// No protocol can enforce the requested condition at publication
#[derive(Debug)]
pub struct ConditionalWriteUnavailable;
impl fmt::Display for ConditionalWriteUnavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(
            "guarded GCS upload unavailable: use a STANDARD bucket with readable policy, staging permissions and soft delete disabled, or enough memory for a guarded PUT or an 8 MiB resumable chunk",
        )
    }
}
impl std::error::Error for ConditionalWriteUnavailable {}

/// Evidence for a full, immutable object version
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct GcsReceipt {
    generation: Generation,
    size: u64,
    crc32c: Crc32c,
}
impl GcsReceipt {
    /// Constructs a receipt for a complete object within the service limit
    pub fn new(generation: Generation, size: u64, crc32c: Crc32c) -> Result<Self> {
        check_size(size)?;
        Ok(Self {
            generation,
            size,
            crc32c,
        })
    }
    /// The stored generation
    pub fn generation(self) -> Generation {
        self.generation
    }
    /// Size of the stored bytes
    pub fn size(self) -> u64 {
        self.size
    }
    /// Full CRC32C of the stored bytes
    pub fn crc32c(self) -> Crc32c {
        self.crc32c
    }
    fn verify(self, size: u64, crc: Crc32c) -> Result<Self> {
        ensure!(
            self.size == size && self.crc32c == crc,
            "GCS stored size or CRC32C mismatch"
        );
        Ok(self)
    }
}

/// Metadata of one live or selected Cloud Storage generation
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct GcsInfo {
    /// The object version
    pub generation: Generation,
    /// Size in bytes
    pub size: u64,
    /// Full checksum when supplied by the store
    pub crc32c: Option<Crc32c>,
    /// Custom metadata
    pub metadata: BTreeMap<String, String>,
    /// Content properties by HTTP header name
    pub content: BTreeMap<String, String>,
}

impl GcsInfo {
    fn receipt(&self) -> Result<GcsReceipt> {
        GcsReceipt::new(
            self.generation,
            self.size,
            self.crc32c
                .ok_or_else(|| eyre!("missing full GCS CRC32C"))?,
        )
    }
    fn candidate(&self, len: u64, wanted: &ObjectMetadata) -> Option<GcsReceipt> {
        if self.size != len
            || !wanted.is_carried_by(&self.metadata)
            || !wanted
                .1
                .iter()
                .all(|(k, v)| self.content.get(k.names().0) == Some(v))
        {
            return None;
        }
        self.receipt().ok()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Resource {
    bucket: String,
    name: String,
    generation: String,
    size: String,
    crc32c: Option<Crc32c>,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
    content_type: Option<String>,
    content_encoding: Option<String>,
    content_language: Option<String>,
    content_disposition: Option<String>,
    cache_control: Option<String>,
}

fn resource(body: &[u8], target: &GcsObjectTarget, pin: Option<Generation>) -> Result<GcsInfo> {
    let r: Resource =
        serde_json::from_slice(body).map_err(|_| eyre!("invalid GCS object metadata"))?;
    let id = target.identity();
    let generation = r.generation.parse()?;
    ensure!(
        r.bucket == id.bucket.as_str()
            && r.name == id.object.as_str()
            && pin.is_none_or(|g| g == generation),
        "GCS reply identifies a different object or generation"
    );
    let size = parse_decimal(&r.size).ok_or_else(|| eyre!("invalid GCS size"))?;
    check_size(size)?;
    let content = [
        (ContentHeader::Type, r.content_type),
        (ContentHeader::Encoding, r.content_encoding),
        (ContentHeader::Language, r.content_language),
        (ContentHeader::Disposition, r.content_disposition),
        (ContentHeader::CacheControl, r.cache_control),
    ]
    .into_iter()
    .filter_map(|(k, v)| Some((k.names().0.into(), v?)))
    .collect();
    Ok(GcsInfo {
        generation,
        size,
        crc32c: r.crc32c,
        metadata: r.metadata,
        content,
    })
}

fn check_size(len: u64) -> Result<()> {
    ensure!(
        len <= Provider::Gcs.max_object(),
        "GCS objects cannot exceed 5 TiB"
    );
    Ok(())
}

pub(super) fn object_url(target: &GcsObjectTarget) -> Result<RedactedUrl> {
    let id = target.identity();
    RedactedUrl::parse(&format!(
        "https://storage.googleapis.com/{}/{}",
        id.bucket,
        encode_path(id.object.as_str())
    ))
}

#[derive(Clone, Debug)]
pub(super) struct Plan {
    mode: crate::gcs::GcsTransportMode,
    target: GcsObjectTarget,
    policy: GcsWritePolicy,
    single: u64,
}
impl Plan {
    fn bucket(&self) -> GcsBucketTarget {
        GcsBucketTarget::new(
            self.target.identity().bucket.clone(),
            self.target.auth().clone(),
        )
    }
    fn new(uploader: &Uploader, target: &UploadTarget) -> Result<Self> {
        let UploadTarget::Gcs(target, policy) = target else {
            unreachable!("GCS planner")
        };
        ensure!(
            matches!(target.auth(), GcsAuth::Bearer(BearerAuth::Provider(_))),
            "GCS writes require a credential provider"
        );
        let cfg = uploader.config();
        ensure!(
            cfg.checksum.is_none() && cfg.payload == PayloadSigning::Unsigned,
            "GCS uses CRC32C and does not accept S3 checksum or signing options"
        );
        let single = cfg
            .single_put_max
            .get()
            .min(SINGLE)
            .min(cfg.budget.memory());
        Ok(Self {
            mode: uploader.transport().config().gcs_transport,
            target: target.clone(),
            policy: *policy,
            single,
        })
    }
    fn check_route(&self, uploader: &Uploader) -> Result<()> {
        ensure!(
            self.mode == uploader.transport().config().gcs_transport,
            "GCS transport changed since preparation"
        );
        Ok(())
    }
    fn condition(&self) -> WritePrecondition {
        match self.policy {
            GcsWritePolicy::Write(c) => c,
            GcsWritePolicy::SkipIfChecksumMatches => WritePrecondition::Unconditional,
        }
    }
    fn allow_resumable(&self, uploader: &Uploader) -> Result<()> {
        if (!GUARDED_RESUMABLE || !uploader.pool_fits(CHUNK))
            && self.condition() != WritePrecondition::Unconditional
        {
            return Err(ConditionalWriteUnavailable.into());
        }
        ensure!(
            uploader.pool_fits(CHUNK),
            "GCS resumable uploads need 8 MiB of memory"
        );
        Ok(())
    }
    fn stream(&self, uploader: &Uploader, sizing: StreamPartSize) -> Result<StreamLayout> {
        ensure!(
            self.policy != GcsWritePolicy::SkipIfChecksumMatches,
            "checksum skip requires a closed file"
        );
        match sizing {
            StreamPartSize::SizeHint(n) => check_size(n)?,
            StreamPartSize::Exact(s) => ensure!(s.get() == CHUNK, "GCS resumable chunks are 8 MiB"),
            StreamPartSize::Default => {}
        }
        self.allow_resumable(uploader)?;
        Ok(StreamLayout::gcs(
            if !self.mode.grpc()
                && !matches!(sizing, StreamPartSize::Exact(_))
                && self.single > CHUNK
                && uploader.pool_fits(SINGLE)
            {
                SINGLE
            } else {
                CHUNK
            },
        ))
    }
}

fn resumable_allowed(uploader: &Uploader, policy: GcsWritePolicy) -> bool {
    uploader.pool_fits(CHUNK)
        && (GUARDED_RESUMABLE
            || matches!(
                policy,
                GcsWritePolicy::SkipIfChecksumMatches
                    | GcsWritePolicy::Write(WritePrecondition::Unconditional)
            ))
}

// bound the number of saved hashes without enlarging the replay buffer
pub(super) fn shard_grid(len: u64) -> u64 {
    CHUNK.max(len.div_ceil(u64::from(MAX_PARTS)).next_power_of_two())
}

fn multipart(uploader: &Uploader, len: u64) -> bool {
    if uploader.transport().config().gcs_transport.grpc() {
        return false;
    }
    let single = uploader.config().single_put_max.get().min(SINGLE);
    !(len <= single && uploader.pool_fits(len) || len <= CHUNK && uploader.pool_fits(CHUNK))
}

pub(super) fn multipart_for_report(uploader: &Uploader, len: u64, policy: GcsWritePolicy) -> bool {
    if !multipart(uploader, len) {
        return false;
    }
    match PartPlan::power_of_two(len, uploader.config().budget.part_size(), Provider::Gcs) {
        Ok(layout) if uploader.pool_fits(layout.part_size().min(len)) => true,
        // fall back to 8 MiB resumable when XML multipart cannot fit within 10,000 parts in memory
        _ => !resumable_allowed(uploader, policy),
    }
}

pub(super) fn prepare(
    uploader: &Uploader,
    job: UploadJob,
    terms: PlanTerms,
) -> Result<PreparedUpload> {
    let plan = Plan::new(uploader, &job.target)?;
    let len = job.source.len();
    check_size(len)?;
    let mut workers = 1;
    // after a forced single-PUT cutoff, keep a file that fits one replay window on the stream path
    let (method, reads) = if len <= plan.single && uploader.pool_fits(len) {
        (UploadMethod::Single, PartReads::Buffered)
    } else if multipart(uploader, len) {
        let cfg = uploader.config();
        let layout = match terms.part_size {
            Some(n) => PartPlan::with_exact_part_size(len, n, Provider::Gcs),
            None if job.digest.is_report() || cfg.gcs_sidecars.is_some() => {
                PartPlan::power_of_two(len, cfg.budget.part_size(), Provider::Gcs)
            }
            None => PartPlan::new(len, cfg.budget.part_size(), Provider::Gcs),
        };
        match layout {
            Ok(layout) if uploader.pool_fits(layout.part_size().min(len)) => {
                let bytes = layout.part_size().min(len);
                let conns = uploader.transport().config().connections.get();
                workers = usize::from(layout.count())
                    .min(conns.saturating_add(conns.div_ceil(4)))
                    .min(uploader.inner.pool.buffers_of(bytes) as usize)
                    .max(1);
                let reads = if terms.hashed_ahead || job.digest.metadata_key().is_some() {
                    PartReads::Buffered
                } else {
                    job.source.part_reads(cfg.read_mode, layout.part_size())
                };
                let method = if plan.condition() == WritePrecondition::Unconditional {
                    UploadMethod::Multipart { plan: layout }
                } else {
                    UploadMethod::Composed { plan: layout }
                };
                (method, reads)
            }
            outcome => {
                if plan.allow_resumable(uploader).is_ok() {
                    let reads = if terms.hashed_ahead || job.digest.metadata_key().is_some() {
                        PartReads::Buffered
                    } else {
                        job.source.part_reads(cfg.read_mode, CHUNK)
                    };
                    (UploadMethod::Resumable { chunk_size: CHUNK }, reads)
                } else if plan.condition() != WritePrecondition::Unconditional {
                    return Err(ConditionalWriteUnavailable.into());
                } else {
                    let layout = outcome?;
                    let bytes = layout.part_size().min(len);
                    bail!(
                        "GCS multipart upload needs {bytes} bytes per buffer within 10,000 parts"
                    );
                }
            }
        }
    } else {
        plan.allow_resumable(uploader)?;
        let reads = if terms.hashed_ahead || job.digest.metadata_key().is_some() {
            PartReads::Buffered
        } else {
            job.source.part_reads(uploader.config().read_mode, CHUNK)
        };
        let method = if plan.mode.grpc() {
            let cfg = uploader.config();
            let lanes = uploader
                .transport()
                .config()
                .connections
                .get()
                .min(uploader.inner.pool.buffers_of(CHUNK) as usize);
            let layout = ShardPlan::new(
                len,
                cfg.gcs_shard_size.get(),
                lanes,
                terms.part_size.unwrap_or_else(|| shard_grid(len)),
            );
            if layout.count() > 1 {
                workers = usize::from(layout.count());
                UploadMethod::Sharded { plan: layout }
            } else {
                UploadMethod::Resumable { chunk_size: CHUNK }
            }
        } else {
            UploadMethod::Resumable { chunk_size: CHUNK }
        };
        (method, reads)
    };
    Ok(PreparedUpload {
        job,
        kind: PreparedKind::Gcs(plan),
        method,
        reads,
        workers,
    })
}

// the lane must also fit the guarded fallback if policy rules out staging
pub(super) fn buffer_size(uploader: &Uploader, job: &PreparedUpload, layout: PartPlan) -> u64 {
    if matches!(job.method, UploadMethod::Composed { .. }) {
        let size = job.job.source.len();
        let fallback = if size <= uploader.config().single_put_max.get() && uploader.pool_fits(size)
        {
            size
        } else {
            CHUNK
        };
        layout
            .part_size()
            .max(fallback)
            .min(uploader.config().budget.memory())
    } else {
        layout.part_size()
    }
}

pub(super) async fn file(
    mut init: SessionInit,
    lane: Option<Arc<LargeLane>>,
    signal: Arc<FailureSignal>,
) -> Result<SessionRun> {
    if signal.is_stopped() {
        return Ok(SessionRun::Interrupted);
    }
    let PreparedKind::Gcs(plan) = &mut init.prepared.kind else {
        unreachable!()
    };
    plan.check_route(&init.uploader)?;
    let source = &init.prepared.job.source;
    let dir = &init.uploader.config().state_dir;
    let name = journal::job_name(&plan.target, source);
    match init.prepared.method {
        #[cfg(feature = "gcs-grpc")]
        UploadMethod::Sharded { plan: layout } => {
            let resume = journal::Saved::has_obligation(dir, &name)?;
            let permit = tokio::select! {
                biased;
                () = signal.wait_stopped() => return Ok(SessionRun::Interrupted),
                allowed = compose::eligible(&init.uploader, &plan.target, resume) => allowed,
            };
            if resume || matches!(permit, Ok(Some(_))) {
                // the owner drains active writes and performs cleanup even if the caller drops its future
                return tokio::spawn(shards::file(init, lane, signal, layout, permit, name))
                    .await?;
            }
            init.prepared.method = UploadMethod::Resumable { chunk_size: CHUNK };
        }
        UploadMethod::Multipart { plan: layout } | UploadMethod::Composed { plan: layout } => {
            let has_obligation = journal::Saved::has_obligation(dir, &name)?;
            let permit = if matches!(init.prepared.method, UploadMethod::Composed { .. }) {
                tokio::select! {
                    biased;
                    () = signal.wait_stopped() => return Ok(SessionRun::Interrupted),
                    eligible = compose::eligible(&init.uploader, &plan.target, has_obligation) => eligible.unwrap_or(None),
                }
            } else {
                None
            };
            if matches!(init.prepared.method, UploadMethod::Multipart { .. })
                || permit.is_some()
                || has_obligation
            {
                return mpu::file(init, lane, signal, layout, permit, &name).await;
            }
            let len = source.len();
            init.prepared.reads = PartReads::Buffered;
            init.prepared.method = if len <= init.uploader.config().single_put_max.get()
                && init.uploader.pool_fits(len)
            {
                plan.single = len;
                UploadMethod::Single
            } else {
                plan.allow_resumable(&init.uploader)?;
                UploadMethod::Resumable { chunk_size: CHUNK }
            };
        }
        _ => ensure!(
            !journal::Saved::has_obligation(dir, &name)?,
            "unresolved GCS upload journal, retry with the original upload settings"
        ),
    }
    stream::file(init, lane, signal).await
}

pub(super) fn prepare_growing(uploader: &Uploader, job: GrowingJob) -> Result<PreparedGrowing> {
    let plan = Plan::new(uploader, &job.target)?;
    let layout = plan.stream(uploader, StreamPartSize::SizeHint(job.expected_len))?;
    Ok(PreparedGrowing {
        job,
        kind: PreparedKind::Gcs(plan),
        layout,
        workers: 1,
    })
}

struct Endpoint {
    #[cfg(feature = "gcs-grpc")]
    grpc: Option<crate::gcs::grpc::Client>,
    origin: String,
    auth: Auth,
}
impl Endpoint {
    async fn new(uploader: &Uploader, target: &GcsObjectTarget) -> Result<Self> {
        let client = uploader
            .transport()
            .gcs(&Auth::from(target.auth()))
            .await
            .map_err(|e| e.into_report(1))?;
        let origin = client
            .json("")?
            .url()
            .expose()
            .origin()
            .ascii_serialization();
        Ok(Self {
            origin,
            auth: client.auth,
            #[cfg(feature = "gcs-grpc")]
            grpc: client.grpc,
        })
    }
    fn object(&self, target: &GcsObjectTarget) -> Result<RedactedUrl> {
        RedactedUrl::parse(&format!(
            "{}{}",
            self.origin,
            object_url(target)?.expose().path()
        ))
    }
}

pub(super) async fn head(
    uploader: &Uploader,
    target: &GcsObjectTarget,
    pin: Option<Generation>,
) -> Result<ObjectReply<GcsInfo>> {
    let endpoint = Endpoint::new(uploader, target).await?;
    let id = target.identity();
    #[cfg(feature = "gcs-grpc")]
    if let Some(grpc) = endpoint.grpc {
        use crate::gcs::GcsSelection;
        let selection = pin.map_or(GcsSelection::Current, GcsSelection::Pinned);
        let url = object_url(target)?;
        return retry(
            &uploader.config().retry,
            |_| {},
            |_| async {
                let _permit = uploader
                    .transport()
                    .request_permit()
                    .await
                    .map_err(AttemptError::Fatal)?;
                grpc.get(id, &selection, &url).await
            },
        )
        .await
        .map_err(|error| match error {
            GaveUp::Exhausted(e) => e.wrap_err(Deferred::Retry("GCS object inspection failed")),
            GaveUp::Fatal(e) => e,
        });
    }
    let pin_query = pin.map_or(String::new(), |g| format!("?generation={g}"));
    let url = RedactedUrl::parse(&format!(
        "{}/storage/v1/b/{}/o/{}{pin_query}",
        endpoint.origin,
        id.bucket,
        encode_query_component(id.object.as_str())
    ))?;
    let remote = RemoteObject::new(url, endpoint.auth);
    let headers = HeaderMap::new();
    retry(
        &uploader.config().retry,
        |_| {},
        |_| uploader.transport().get_bytes(&remote, &headers, 1 << 20),
    )
    .await
    .map_err(GaveUp::into_report)?
    .try_map(|bytes| resource(&bytes, target, pin))
}

pub(super) async fn delete(
    uploader: &Uploader,
    target: &GcsObjectTarget,
    generation: Generation,
) -> Result<()> {
    delete_generation(uploader, target, generation, false).await
}

async fn delete_generation(
    uploader: &Uploader,
    target: &GcsObjectTarget,
    generation: Generation,
    owned: bool,
) -> Result<()> {
    let endpoint = Endpoint::new(uploader, target).await?;
    ensure!(
        matches!(endpoint.auth, Auth::Bearer(_)),
        "GCS deletes require credentials"
    );
    #[cfg(feature = "gcs-grpc")]
    if let Some(grpc) = endpoint.grpc {
        return retry(
            &uploader.config().retry,
            |_| {},
            |_| async {
                let _permit = uploader
                    .transport()
                    .request_permit()
                    .await
                    .map_err(AttemptError::Fatal)?;
                grpc.delete(target.identity(), generation, owned.then_some(generation))
                    .await
            },
        )
        .await
        .map_err(GaveUp::into_report);
    }
    let url = if owned {
        let id = target.identity();
        RedactedUrl::parse(&format!(
            "{}/storage/v1/b/{}/o/{}?generation={generation}&ifGenerationMatch={generation}",
            endpoint.origin,
            id.bucket,
            encode_query_component(id.object.as_str())
        ))?
    } else {
        RedactedUrl::parse(&format!(
            "{}?generation={generation}",
            endpoint.object(target)?.expose()
        ))?
    };
    retry(
        &uploader.config().retry,
        |_| {},
        |_| async {
            let request = WriteRequest::new(
                WriteMethod::Delete,
                &url,
                &endpoint.auth,
                WriteBody::empty(),
            );
            let reply = uploader.transport().send_write(request).await?;
            match reply.status {
                StatusCode::NO_CONTENT | StatusCode::NOT_FOUND => Ok(()),
                _ if reply.has_transient_token_error() => Err(reply.into_error("GCS DELETE")),
                status if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS => {
                    Err(AttemptError::transient(format!(
                        "GCS DELETE returned {status}"
                    )))
                }
                status => Err(AttemptError::fatal(eyre!("GCS DELETE returned {status}"))),
            }
        },
    )
    .await
    .map_err(GaveUp::into_report)
}

#[derive(Clone, Copy)]
enum Origin<'a> {
    Writer,
    File(&'a super::file::ActiveFile),
    Growing(&'a super::growing::GrowingOrigin),
}
impl Origin<'_> {
    fn before_publish(self) -> Result<()> {
        match self {
            Self::Writer => Ok(()),
            Self::Growing(source) => source.check_unchanged(),
            Self::File(file) => file.source().check_unchanged(),
        }
    }
}

enum Post {
    Response(Box<WriteResponse>),
    Deferred(StatusCode),
    Unsent(eyre::Report),
    Ambiguous,
}

#[derive(Debug)]
enum Deferred {
    Retry(&'static str),
    #[cfg(feature = "gcs-grpc")]
    Interrupted,
}

impl fmt::Display for Deferred {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Retry(reason) => f.write_str(reason),
            #[cfg(feature = "gcs-grpc")]
            Self::Interrupted => f.write_str("GCS upload interrupted"),
        }
    }
}
impl std::error::Error for Deferred {}

enum PutRecovery {
    Confirmed(UploadOutcome),
    Retry,
    Unknown,
}

enum Credit {
    Destination,
    #[cfg(feature = "gcs-grpc")]
    Shard,
}

struct Publication {
    uploader: Uploader,
    plan: Plan,
    endpoint: Endpoint,
    marker: WriteMarker,
    metadata: ObjectMetadata,
    lane: Option<Arc<LargeLane>>,
    activity: Option<Arc<PlanActivity>>,
    stop: Option<Arc<FailureSignal>>,
    sent: Arc<AtomicU64>,
    confirmed: AtomicU64,
    credit: Credit,
    retries: u32,
    started: Instant,
}

impl Publication {
    async fn new(
        uploader: Uploader,
        plan: Plan,
        metadata: ObjectMetadata,
        lane: Option<Arc<LargeLane>>,
        activity: Option<Arc<PlanActivity>>,
        stop: Option<Arc<FailureSignal>>,
    ) -> Result<Self> {
        plan.check_route(&uploader)?;
        let endpoint = Endpoint::new(&uploader, &plan.target).await?;
        Ok(Self {
            uploader,
            plan,
            endpoint,
            metadata,
            lane,
            activity,
            stop,
            marker: WriteMarker::new(),
            sent: Arc::default(),
            confirmed: AtomicU64::new(0),
            credit: Credit::Destination,
            retries: 0,
            started: Instant::now(),
        })
    }

    fn is_stopped(&self) -> bool {
        self.stop.as_ref().is_some_and(|stop| stop.is_stopped())
    }

    fn confirm_up_to(&self, offset: u64) {
        let delta = offset.saturating_sub(self.confirmed.fetch_max(offset, Ordering::Relaxed));
        if delta > 0 && matches!(self.credit, Credit::Destination) {
            self.uploader
                .inner
                .bytes_confirmed
                .fetch_add(delta, Ordering::Relaxed);
        }
    }

    fn stop_plan(&self) {
        // the shard owner records the failing result before stopping its siblings
        if matches!(self.credit, Credit::Destination)
            && let Some(stop) = &self.stop
        {
            stop.stop_only();
        }
    }

    async fn send_request(
        &self,
        mut req: WriteRequest<'_>,
        interruptible: bool,
    ) -> Result<Option<(WriteResponse, RequestSlot)>, AttemptError> {
        let inner = &self.uploader.inner;
        let data = req.method.as_method() == http::Method::PUT && !req.body.is_empty();
        let payload = data
            || (req.method.as_method() == http::Method::PUT
                && !req.headers.contains_key("content-range"));
        if data {
            let sent = self.sent.clone();
            let uploader = self.uploader.clone();
            req.progress = Some(Arc::new(move |n| {
                sent.fetch_add(n, Ordering::Relaxed);
                uploader
                    .transport()
                    .client()
                    .routes
                    .write(crate::gcs::GcsRoute::Http, n);
                uploader.inner.bytes_sent.fetch_add(n, Ordering::Relaxed);
            }));
        }
        let chunk = req.headers.contains_key("content-range")
            || data
                && req
                    .url
                    .expose()
                    .query()
                    .is_some_and(|q| q.starts_with("partNumber="));
        let active = if chunk {
            &inner.active_parts
        } else {
            &inner.active_puts
        };
        let plan_active = self
            .activity
            .as_ref()
            .map(|a| if chunk { a.parts_pair() } else { a.puts_pair() });
        let lane = self.lane.as_ref().and_then(|l| l.requests.as_ref());
        let stop = interruptible
            .then(|| self.stop.as_deref().map(FailureSignal::stop_pair))
            .flatten();
        inner
            .transport
            .send_write_tracked(req, payload, lane, Some(active), plan_active, stop)
            .await
    }

    async fn send(
        &self,
        req: WriteRequest<'_>,
    ) -> Result<Option<(WriteResponse, RequestSlot)>, AttemptError> {
        self.send_request(req, true).await
    }

    async fn send_unstoppable(&self, req: WriteRequest<'_>) -> Result<WriteResponse, AttemptError> {
        let (response, _) = self
            .send_request(req, false)
            .await?
            .expect("no stop signal");
        Ok(response)
    }

    // only an explicit refusal permits another POST, a lost response requires reconciliation
    async fn post(&mut self, url: &RedactedUrl, headers: HeaderMap, body: WriteBody) -> Post {
        let policy = &self.uploader.config().retry;
        let mut attempt = 0;
        let mut last_status = None;
        loop {
            if self.is_stopped() {
                return match last_status {
                    Some(status) => Post::Deferred(status),
                    None => Post::Unsent(eyre!("GCS upload stopped")),
                };
            }
            if let Auth::Bearer(BearerAuth::Provider(provider)) = &self.endpoint.auth
                && let Err(err) = provider.token().await
            {
                return Post::Unsent(err.into());
            }
            let mut req =
                WriteRequest::new(WriteMethod::Post, url, &self.endpoint.auth, body.clone());
            req.headers = headers.clone();
            // send() checks stop only while waiting for a request slot and drains admitted POSTs
            let reply = match self.send(req).await {
                Ok(Some((reply, _))) => reply,
                Ok(None) => {
                    return match last_status {
                        Some(status) => Post::Deferred(status),
                        None => Post::Unsent(eyre!("GCS upload stopped")),
                    };
                }
                Err(_) => return Post::Ambiguous,
            };
            if !(reply.status == StatusCode::TOO_MANY_REQUESTS
                || reply.has_transient_token_error()
                || reply.status == StatusCode::CONFLICT
                    && reply.body.windows(16).any(|w| w == b"OperationAborted"))
            {
                return Post::Response(Box::new(reply));
            }
            last_status = Some(reply.status);
            if attempt >= policy.max_retries {
                return Post::Deferred(reply.status);
            }
            attempt += 1;
            self.retries += 1;
            let sleep = tokio::time::sleep(policy.delay(attempt, None));
            if let Some(stop) = &self.stop {
                tokio::select! {
                    () = stop.wait_stopped() => return Post::Deferred(reply.status),
                    () = sleep => {}
                }
            } else {
                sleep.await;
            }
        }
    }

    async fn settle(&self, size: u64, crc: Crc32c) -> Result<UploadOutcome> {
        if let Ok(ObjectReply::Found(info)) = head(&self.uploader, &self.plan.target, None).await
            && info.metadata.get(WRITE_MARKER_NAME).map(String::as_str)
                == Some(self.marker.as_str())
            && let Ok(receipt) = info.receipt()
        {
            return Ok(UploadOutcome::GcsUploaded {
                receipt: receipt.verify(size, crc)?,
                confirmed_by: Confirmation::Head,
            });
        }
        Ok(UploadOutcome::Unknown {
            reason: "could not verify this write's generation, marker, size and CRC32C".into(),
        })
    }

    fn destination(&self) -> serde_json::Value {
        let mut metadata = json!({});
        for (name, value) in self.metadata.iter() {
            metadata[name] = json!(value);
        }
        metadata[WRITE_MARKER_NAME] = json!(self.marker.as_str());
        let mut body = json!({"metadata":metadata});
        for (name, value) in &self.metadata.1 {
            body[name.names().1] = json!(value);
        }
        body
    }

    fn xml_headers(&self) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        headers.insert("x-goog-meta-blob-beam-write", self.marker.as_str().parse()?);
        for (key, value) in self.metadata.iter() {
            headers.insert(
                HeaderName::from_bytes(format!("x-goog-meta-{key}").as_bytes())?,
                value.parse()?,
            );
        }
        for (key, value) in &self.metadata.1 {
            headers.insert(key.names().0, value.parse()?);
        }
        Ok(headers)
    }

    async fn recover_put(&self, size: u64, crc: Crc32c) -> Result<PutRecovery> {
        let reply = head(&self.uploader, &self.plan.target, None).await;
        if let Ok(ObjectReply::Found(info)) = &reply
            && info.metadata.get(WRITE_MARKER_NAME).map(String::as_str)
                == Some(self.marker.as_str())
            && let Ok(receipt) = info.receipt()
        {
            return Ok(PutRecovery::Confirmed(UploadOutcome::GcsUploaded {
                receipt: receipt.verify(size, crc)?,
                confirmed_by: Confirmation::Head,
            }));
        }
        let safe_to_retry = match self.plan.condition() {
            WritePrecondition::Unconditional => true,
            WritePrecondition::IfAbsent => matches!(reply, Ok(ObjectReply::Missing(_))),
            WritePrecondition::IfGenerationMatch(expected) => {
                matches!(reply, Ok(ObjectReply::Found(info)) if info.generation == expected)
            }
        };
        Ok(if safe_to_retry {
            PutRecovery::Retry
        } else {
            PutRecovery::Unknown
        })
    }

    async fn retry_put(
        &mut self,
        reason: String,
        retry_after: Option<Duration>,
    ) -> Result<Option<bool>> {
        let retry = &self.uploader.config().retry;
        if self.retries >= retry.max_retries {
            return Ok(None);
        }
        self.retries += 1;
        let delay = retry.delay(self.retries, retry_after);
        self.uploader.emit(super::UploadEvent::Retrying {
            target: object_url(&self.plan.target)?,
            attempt: self.retries,
            delay,
            reason,
        });
        Ok(Some(self.wait_delay(delay).await))
    }

    async fn put(&mut self, body: Bytes, crc: Crc32c) -> Result<Option<UploadOutcome>> {
        let url = self.endpoint.object(&self.plan.target)?;
        let size = body.len() as u64;
        let mut headers = self.xml_headers()?;
        headers.insert("x-goog-hash", format!("crc32c={crc}").parse()?);
        if let Some(n) = self.plan.condition().wire() {
            headers.insert("x-goog-if-generation-match", n.into());
        }
        let mut had_ambiguous = false;
        let response = loop {
            let mut req = WriteRequest::new(
                WriteMethod::Put,
                &url,
                &self.endpoint.auth,
                WriteBody::unsigned(body.clone()),
            );
            req.headers = headers.clone();
            let ambiguous = match self.send(req).await {
                Ok(None) => return Ok(None),
                Ok(Some((r, permit)))
                    if r.status == StatusCode::TOO_MANY_REQUESTS
                        || r.status == StatusCode::CONFLICT
                            && r.body.windows(16).any(|w| w == b"OperationAborted")
                        || r.has_transient_token_error() =>
                {
                    drop(permit);
                    if !self.backoff().await? {
                        return Ok(None);
                    }
                    continue;
                }
                Ok(Some((r, permit)))
                    if r.status == StatusCode::PRECONDITION_FAILED
                        && self.plan.condition().wire().is_some() =>
                {
                    drop(permit);
                    if had_ambiguous {
                        // a prior ambiguous attempt may have committed between our HEAD and retry
                        match head(&self.uploader, &self.plan.target, None).await {
                            Ok(ObjectReply::Found(info))
                                if info.metadata.get(WRITE_MARKER_NAME).map(String::as_str)
                                    == Some(self.marker.as_str()) =>
                            {
                                if let Ok(receipt) = info.receipt() {
                                    return Ok(Some(UploadOutcome::GcsUploaded {
                                        receipt: receipt.verify(size, crc)?,
                                        confirmed_by: Confirmation::Head,
                                    }));
                                }
                                return Ok(Some(UploadOutcome::Unknown {
                                    reason: "could not verify this write's generation, marker, size and CRC32C".into(),
                                }));
                            }
                            Ok(ObjectReply::Found(_) | ObjectReply::Missing(_)) => {
                                return Ok(Some(UploadOutcome::Conflict));
                            }
                            Ok(ObjectReply::Forbidden(_)) | Err(_) => {
                                return Ok(Some(UploadOutcome::Unknown {
                                    reason:
                                        "could not verify destination after 412 on retried GCS PUT"
                                            .into(),
                                }));
                            }
                        }
                    }
                    return Ok(Some(UploadOutcome::Conflict));
                }
                Err(AttemptError::Transient {
                    reason,
                    retry_after,
                }) => (reason, retry_after),
                Err(AttemptError::Fatal(e)) => return Err(e),
                Ok(Some((r, permit)))
                    if r.status.is_server_error() || r.status == StatusCode::REQUEST_TIMEOUT =>
                {
                    let status = r.status;
                    let retry_after = r
                        .header("retry-after")
                        .and_then(|value| parse_retry_after(value, SystemTime::now()));
                    drop(permit);
                    (format!("GCS PUT returned {status}"), retry_after)
                }
                Ok(Some((r, permit))) if r.status.is_success() => {
                    drop(permit);
                    break r;
                }
                Ok(Some((r, _permit))) => {
                    self.stop_plan();
                    bail!("GCS PUT returned {}", r.status);
                }
            };
            had_ambiguous = true;
            match self.recover_put(size, crc).await? {
                PutRecovery::Confirmed(outcome) => return Ok(Some(outcome)),
                PutRecovery::Unknown => {
                    return Ok(Some(UploadOutcome::Unknown {
                        reason: "could not verify this write's generation, marker, size and CRC32C"
                            .into(),
                    }));
                }
                PutRecovery::Retry => match self.retry_put(ambiguous.0, ambiguous.1).await? {
                    Some(true) => {}
                    Some(false) => return Ok(None),
                    None => {
                        return Ok(Some(UploadOutcome::Unknown {
                            reason:
                                "could not verify this write's generation, marker, size and CRC32C"
                                    .into(),
                        }));
                    }
                },
            }
        };
        let hash = Crc32c::from_headers(&response.headers)?;
        ensure!(
            hash.is_none_or(|value| value == crc),
            "GCS PUT CRC32C mismatch"
        );
        let Some(generation) = response
            .header("x-goog-generation")
            .map(str::parse)
            .transpose()?
        else {
            return self.settle(size, crc).await.map(Some);
        };
        let receipt = match (response.header("x-goog-stored-content-length"), hash) {
            (Some(len), Some(hash)) => GcsReceipt::new(
                generation,
                parse_decimal(len).ok_or_else(|| eyre!("invalid GCS stored length"))?,
                hash,
            )?,
            _ => match head(&self.uploader, &self.plan.target, Some(generation)).await {
                Ok(ObjectReply::Found(info)) => info.receipt()?,
                _ => return self.settle(size, crc).await.map(Some),
            },
        };
        Ok(Some(UploadOutcome::GcsUploaded {
            receipt: receipt.verify(size, crc)?,
            confirmed_by: Confirmation::Reply,
        }))
    }

    async fn backoff(&mut self) -> Result<bool> {
        let retry = &self.uploader.config().retry;
        if self.retries >= retry.max_retries {
            self.stop_plan();
            return Err(Deferred::Retry("GCS upload retry limit reached").into());
        }
        self.retries += 1;
        Ok(self.wait_for_retry(self.retries).await)
    }

    async fn wait_for_retry(&self, attempt: u32) -> bool {
        let delay = self.uploader.config().retry.delay(attempt, None);
        self.wait_delay(delay).await
    }

    async fn wait_delay(&self, delay: Duration) -> bool {
        if let Some(stop) = &self.stop {
            tokio::select! {
                biased;
                () = stop.wait_stopped() => return false,
                () = tokio::time::sleep(delay) => {}
            }
        } else {
            tokio::time::sleep(delay).await;
        }
        true
    }

    fn report(
        &mut self,
        outcome: UploadOutcome,
        method: UploadMethod,
        size: u64,
        blake3: Option<Blake3Hex>,
        origin: Origin<'_>,
    ) -> Result<UploadReport> {
        let (source, offset, read_mode) = match origin {
            Origin::Writer => (None, 0, None),
            Origin::File(file) => (
                Some(file.source().path().to_owned()),
                file.source().offset(),
                Some(file.mode()),
            ),
            Origin::Growing(source) => {
                (Some(source.path().to_owned()), 0, Some(ReadMode::Buffered))
            }
        };
        let target = object_url(&self.plan.target)?;
        if matches!(outcome, UploadOutcome::GcsUploaded { .. }) {
            self.confirm_up_to(size);
        }
        let confirmed_bytes = self.confirmed.load(Ordering::Relaxed);
        let blake3 = blake3.filter(|_| outcome.holds_source());
        let mut cleanup_pending = None;
        if let Some(directory) = &self.uploader.config().gcs_sidecars
            && let UploadOutcome::GcsUploaded { receipt, .. }
            | UploadOutcome::GcsSkipped { receipt } = &outcome
        {
            let key = blake3::hash(target.expose().as_str().as_bytes());
            let name = format!("{key}-{}.json", receipt.generation);
            let bytes = serde_json::to_vec(
                &serde_json::json!({"object":target,"receipt":receipt,"blake3":blake3}),
            )?;
            if let Err(error) = std::fs::create_dir_all(directory)
                .and_then(|()| write_atomic(&directory.join(&name), &bytes, AtomicWrite::Replace))
            {
                self.uploader.emit(super::UploadEvent::Notice {
                    target: target.clone(),
                    message: format!("could not save {name}: {error}"),
                });
                cleanup_pending = Some(super::CleanupRef::Sidecar(name));
            }
        }
        Ok(UploadReport {
            target,
            source,
            offset,
            size,
            outcome,
            method,
            read_mode,
            checksum: UploadChecksum::Crc32c,
            cleanup_pending,
            sent_bytes: self.sent.load(Ordering::Relaxed),
            confirmed_bytes,
            elapsed_secs: self.started.elapsed().as_secs_f64(),
            retries: self.retries.into(),
            restarts: 0,
            resent_parts: 0,
            parts_resumed: 0,
            blake3,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gcs::GcsBucketTarget;
    #[tokio::test]
    async fn stop_cancels_policy_and_checksum_probes() -> Result<()> {
        use crate::gcs_auth::GcsTokenProvider;
        use crate::source::BearerToken;
        use crate::transport::{Transport, TransportConfig};
        use crate::upload::{self, ContentDigest, StateDir, UploadConfig, UploadSource};
        use tokio::net::TcpListener;
        for policy in [
            GcsWritePolicy::SkipIfChecksumMatches,
            GcsWritePolicy::Write(WritePrecondition::IfAbsent),
        ] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("file");
            std::fs::File::create(&path)?.set_len(17 << 20)?;
            let socket = TcpListener::bind("127.0.0.1:0").await?;
            let provider = GcsTokenProvider::static_token(BearerToken::parse("test")?);
            let transport = Transport::with_gcs_write_emulator(
                TransportConfig::default(),
                socket.local_addr()?,
                &provider,
            )?;
            let state = dir.path().join("state");
            let u = Uploader::with_transport(
                transport,
                UploadConfig::new(StateDir::new(&state)?),
                upload::silent(),
            );
            let target = GcsBucketTarget::new(
                "bucket".parse()?,
                GcsAuth::Bearer(BearerAuth::Provider(provider)),
            )
            .object("key".parse()?);
            let prepared = u.prepare(UploadJob {
                target: UploadTarget::gcs(target, policy),
                source: UploadSource::open(path)?,
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            })?;
            let init = SessionInit {
                uploader: u,
                prepared,
                metadata: ObjectMetadata::new(),
                hashed_ahead: None,
                whole_tree: None,
                activity: None,
                hash_alloc: None,
            };
            let signal = Arc::new(FailureSignal::new());
            let stopped = async {
                let (socket, _) = socket.accept().await.unwrap();
                signal.stop_only();
                socket
            };
            let (reply, _socket) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                tokio::join!(file(init, None, signal.clone()), stopped)
            })
            .await?;
            assert!(matches!(reply, Ok(SessionRun::Interrupted)));
            assert!(!state.exists() || std::fs::read_dir(state)?.next().is_none());
        }
        Ok(())
    }

    #[test]
    fn conditions_and_receipts_cannot_use_a_zero_generation() {
        let g = Generation::try_from(17).unwrap();
        assert_eq!(WritePrecondition::Unconditional.wire(), None);
        assert_eq!(WritePrecondition::IfAbsent.wire(), Some(0));
        assert_eq!(WritePrecondition::IfGenerationMatch(g).wire(), Some(17));
        assert!(Generation::try_from(0).is_err());
        assert!(Generation::try_from(i64::MAX as u64 + 1).is_err());
        let receipt = GcsReceipt::new(g, 9, Crc32c::of(b"123456789")).unwrap();
        assert_eq!(
            serde_json::to_value(receipt).unwrap(),
            serde_json::json!({"generation":17,"size":9,"crc32c":"4waSgw=="})
        );
        assert!(GcsReceipt::new(g, (5 << 40) + 1, Crc32c::of(b"")).is_err());
        let t = GcsBucketTarget::new("bucket".parse().unwrap(), GcsAuth::Unsigned)
            .object("key".parse().unwrap());
        let target = UploadTarget::gcs(t, GcsWritePolicy::SkipIfChecksumMatches);
        assert_eq!(target.comparison(), UploadChecksum::Crc32c);
        assert_eq!(target.to_string(), "gs://bucket/key");
    }

    #[test]
    fn large_file_falls_back_to_resumable_when_xml_parts_exceed_memory() -> Result<()> {
        use crate::gcs_auth::GcsTokenProvider;
        use crate::source::BearerToken;
        use crate::upload::{
            self, ContentDigest, PartSize, StateDir, UploadBudget, UploadConfig, UploadPlan,
            UploadSource, WholeFileDigest, WholeFileDigestMode,
        };

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("huge");
        std::fs::File::create(&path)?.set_len(80 << 30)?;
        let provider = GcsTokenProvider::static_token(BearerToken::parse("test")?);
        let bucket = GcsBucketTarget::new(
            "bucket".parse()?,
            GcsAuth::Bearer(BearerAuth::Provider(provider)),
        );

        let mut cfg = UploadConfig::new(StateDir::new(dir.path().join("state"))?);
        cfg.budget = UploadBudget::new(CHUNK, PartSize::new(CHUNK)?)?;
        let uploader = Uploader::new(cfg, upload::silent())?;

        for policy in [
            GcsWritePolicy::Write(WritePrecondition::IfAbsent),
            GcsWritePolicy::Write(WritePrecondition::Unconditional),
        ] {
            let job = UploadJob {
                target: UploadTarget::gcs(bucket.object("huge".parse()?), policy),
                source: UploadSource::open(&path)?,
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            };
            let prepared = uploader.prepare(job.clone())?;
            assert_eq!(
                prepared.method(),
                UploadMethod::Resumable { chunk_size: CHUNK }
            );
            let plan = UploadPlan {
                jobs: vec![job],
                whole_files: vec![WholeFileDigest {
                    jobs: vec![0],
                    mode: WholeFileDigestMode::Report,
                }],
                ..Default::default()
            };
            let prepared_plan = uploader.prepare_plan(&plan)?;
            assert_eq!(
                prepared_plan.jobs()[0].method(),
                UploadMethod::Resumable { chunk_size: CHUNK }
            );
        }

        // 17 MiB guarded report upload with 9 MiB pool/part target falls back to 8 MiB resumable
        let mid = dir.path().join("mid");
        std::fs::File::create(&mid)?.set_len(17 << 20)?;
        let mut nine = UploadConfig::new(StateDir::new(dir.path().join("nine"))?);
        nine.budget = UploadBudget::new(9 << 20, PartSize::new(9 << 20)?)?;
        let nine_uploader = Uploader::new(nine, upload::silent())?;
        let mid_job = UploadJob {
            target: UploadTarget::gcs(
                bucket.object("mid".parse()?),
                GcsWritePolicy::Write(WritePrecondition::IfAbsent),
            ),
            source: UploadSource::open(&mid)?,
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::Report,
        };
        assert_eq!(
            nine_uploader.prepare(mid_job.clone())?.method(),
            UploadMethod::Resumable { chunk_size: CHUNK }
        );
        let mid_plan = UploadPlan {
            jobs: vec![mid_job],
            whole_files: vec![WholeFileDigest {
                jobs: vec![0],
                mode: WholeFileDigestMode::Report,
            }],
            ..Default::default()
        };
        assert_eq!(
            nine_uploader.prepare_plan(&mid_plan)?.jobs()[0].method(),
            UploadMethod::Resumable { chunk_size: CHUNK }
        );

        // below 8 MiB neither XML multipart nor guarded resumable can fit
        let mut tiny = UploadConfig::new(StateDir::new(dir.path().join("tiny"))?);
        tiny.budget = UploadBudget::new(5 << 20, PartSize::new(5 << 20)?)?;
        let tiny_uploader = Uploader::new(tiny, upload::silent())?;
        let err = tiny_uploader
            .prepare(UploadJob {
                target: UploadTarget::gcs(
                    bucket.object("huge".parse()?),
                    GcsWritePolicy::Write(WritePrecondition::IfAbsent),
                ),
                source: UploadSource::open(&path)?,
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            })
            .unwrap_err();
        assert!(err.downcast_ref::<ConditionalWriteUnavailable>().is_some());
        Ok(())
    }
}

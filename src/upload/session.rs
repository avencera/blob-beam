//! One run of [`Uploader::upload`]: the single `PutObject` path, the multipart path, and the
//! recovery around them (reply classification, `InvalidPart` reconcile, restart after a
//! conditional conflict, abort, and the `HeadObject` proof after an ambiguous reply)

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Instant;

use bytes::Bytes;
use eyre::{Result, WrapErr, bail, eyre};
use futures::StreamExt;
use http::{HeaderMap, HeaderValue, StatusCode};

use crate::checksum::{CRC64NVME_HEADER, Crc64Nvme};
use crate::retry::{AttemptError, GaveUp, retry};
use crate::s3proto::{
    ChecksumType, CompletePart, ETag, ListedPart, PartNumber, S3Reply, UploadId, VersionId,
    complete_multipart_upload_body, parse_complete_multipart_upload,
    parse_initiate_multipart_upload, parse_list_parts,
};
use crate::source::Auth;
use crate::transport::{SendProgress, WriteBody, WriteMethod, WriteResponse};
use crate::types::{RedactedUrl, Sha256Hex};
use crate::upload::limits::{ChecksumMode, MAX_PARTS, Overwrite, PartPlan, PayloadSigning};
use crate::upload::metadata::WriteMarker;
use crate::upload::target::ObjectUrls;
use crate::upload::{
    Confirmation, MAX_RESTARTS, PreparedUpload, UploadEvent, UploadJob, UploadLeftOpen,
    UploadMethod, UploadOutcome, UploadReport, Uploader,
};

/// The largest `ListParts` page body read (1,000 parts of a few hundred bytes each)
const LIST_PARTS_LIMIT: usize = 4 << 20;

/// Bytes read from the source, with what their requests need computed up front
struct Chunk {
    bytes: Bytes,
    crc: Option<Crc64Nvme>,
    sha256: Option<Sha256Hex>,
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

/// A part the store acknowledged
#[derive(Clone, Debug)]
struct PartAck {
    number: PartNumber,
    etag: ETag,
    crc: Option<Crc64Nvme>,
    size: u64,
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

/// Where one multipart upload ID ended up
enum Drive {
    Done(UploadOutcome),
    Conflict,
    Restart(String),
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

/// What `AbortMultipartUpload` found
enum Aborted {
    Removed,
    /// `NoSuchUpload`: completed, or already aborted
    Gone,
}

#[derive(Default)]
struct Stats {
    sent: Arc<AtomicU64>,
    confirmed: AtomicU64,
    retries: AtomicU64,
    restarts: AtomicU32,
    resent: AtomicU32,
}

pub(super) struct Session<'a> {
    uploader: &'a Uploader,
    prepared: &'a PreparedUpload,
    urls: ObjectUrls,
    marker: WriteMarker,
    stats: Stats,
    progress: SendProgress,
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

/// `error` with any copy of the upload ID cut out of the server's text, which the read path
/// keeps for downloads but which may quote the ID here
fn without_upload_id(error: AttemptError, upload: &UploadId) -> AttemptError {
    let scrub = |text: &str| text.replace(upload.as_str(), "<upload-id>");
    match error {
        AttemptError::Transient {
            reason,
            retry_after,
        } => AttemptError::Transient {
            reason: scrub(&reason),
            retry_after,
        },
        AttemptError::Fatal(report) => AttemptError::Fatal(eyre!(scrub(&format!("{report:#}")))),
    }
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

impl<'a> Session<'a> {
    pub(super) fn new(uploader: &'a Uploader, prepared: &'a PreparedUpload) -> Result<Self> {
        let stats = Stats::default();
        let sent = stats.sent.clone();
        let inner = uploader.inner.clone();
        Ok(Self {
            urls: ObjectUrls::new(&prepared.job.target)?,
            uploader,
            prepared,
            marker: WriteMarker::new(),
            stats,
            progress: Arc::new(move |bytes| {
                sent.fetch_add(bytes, Ordering::Relaxed);
                inner.bytes_sent.fetch_add(bytes, Ordering::Relaxed);
            }),
        })
    }

    fn job(&self) -> &UploadJob {
        &self.prepared.job
    }

    fn checksummed(&self) -> bool {
        self.prepared.checksum == ChecksumMode::Crc64Nvme
    }

    pub(super) async fn run(self) -> Result<UploadReport> {
        let started = Instant::now();
        // a file changed since prepare would otherwise only be caught after every part was sent
        let outcome = match self.job().source.check_unchanged() {
            Err(error) => Err(error),
            Ok(()) => match self.prepared.method {
                UploadMethod::Single => self.single().await,
                UploadMethod::Multipart { plan } => self.multipart(&plan).await,
            },
        }
        .wrap_err_with(|| {
            format!(
                "uploading {} to {}",
                self.job().source.path().display(),
                self.job().target
            )
        })?;
        let job = self.job();
        Ok(UploadReport {
            target: self.urls.object.clone(),
            source: job.source.path().to_path_buf(),
            offset: job.source.offset(),
            size: job.source.len(),
            outcome,
            method: self.prepared.method,
            checksum: self.prepared.checksum,
            sent_bytes: self.stats.sent.load(Ordering::Relaxed),
            confirmed_bytes: self.stats.confirmed.load(Ordering::Relaxed),
            elapsed_secs: started.elapsed().as_secs_f64(),
            retries: self.stats.retries.load(Ordering::Relaxed),
            restarts: self.stats.restarts.load(Ordering::Relaxed),
            resent_parts: self.stats.resent.load(Ordering::Relaxed),
        })
    }

    fn emit(&self, event: UploadEvent) {
        self.uploader.emit(event);
    }

    async fn retrying<T, F, Fut>(&self, what: &str, attempt: F) -> Result<T, GaveUp>
    where
        F: FnMut(u32) -> Fut,
        Fut: Future<Output = Result<T, AttemptError>>,
    {
        let notify = |notice: crate::retry::RetryNotice| {
            self.stats.retries.fetch_add(1, Ordering::Relaxed);
            self.emit(UploadEvent::Retrying {
                target: self.urls.object.clone(),
                attempt: notice.attempt,
                delay: notice.delay,
                reason: format!("{what}: {}", notice.reason),
            });
        };
        retry(&self.uploader.inner.config.retry, notify, attempt).await
    }

    /// Sends one write; `counted` bodies add to the sent-bytes totals
    async fn send(
        &self,
        method: WriteMethod,
        url: &RedactedUrl,
        headers: HeaderMap,
        body: WriteBody,
        counted: bool,
    ) -> Result<WriteResponse, AttemptError> {
        let mut request = crate::transport::WriteRequest::new(method, url, &self.urls.auth, body);
        request.headers = headers;
        if counted {
            request.progress = Some(self.progress.clone());
        }
        self.uploader.inner.transport.send_write(request).await
    }

    /// The metadata and write marker every object-creating request carries
    fn creation_headers(&self) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        self.job().metadata.apply(&self.marker, &mut headers)?;
        Ok(headers)
    }

    fn add_condition(&self, headers: &mut HeaderMap) -> Result<()> {
        if let Some((name, value)) = self.job().overwrite.header()? {
            headers.insert(name, value);
        }
        Ok(())
    }

    /// Reads `len` bytes at `offset` of the source into a pool buffer, then checksums and (for
    /// signed payloads) hashes them, all on the blocking pool
    async fn read(&self, offset: u64, len: u64) -> Result<Chunk> {
        let mut buffer = self.uploader.inner.pool.acquire(len).await?;
        let source = self.job().source.clone();
        let checksummed = self.checksummed();
        let signed = self.uploader.inner.config.payload == PayloadSigning::Sha256
            && matches!(self.urls.auth, Auth::SigV4(_));
        let (buffer, crc, sha256) = tokio::task::spawn_blocking(move || -> Result<_> {
            source.read_exact_at(buffer.as_mut_slice(), offset)?;
            let crc = checksummed.then(|| Crc64Nvme::of(buffer.as_ref()));
            let sha256 = signed.then(|| Sha256Hex::digest(buffer.as_ref()));
            Ok((buffer, crc, sha256))
        })
        .await
        .map_err(|err| eyre!("the read task failed: {err}"))??;
        Ok(Chunk {
            bytes: buffer.freeze(),
            crc,
            sha256,
        })
    }

    /// Counts acknowledged bytes and lets the page cache drop them
    fn acknowledged(&self, offset: u64, len: u64) {
        self.stats.confirmed.fetch_add(len, Ordering::Relaxed);
        if self.uploader.inner.config.drop_page_cache {
            self.job().source.drop_cache(offset, len);
        }
    }

    async fn single(&self) -> Result<UploadOutcome> {
        let len = self.job().source.len();
        let chunk = self.read(0, len).await?;
        let crc = chunk.crc;
        self.job().source.check_unchanged()?;
        let mut headers = self.creation_headers()?;
        if let Some(crc) = crc {
            headers.insert(CRC64NVME_HEADER, crc_header(crc));
        }
        self.add_condition(&mut headers)?;
        let url = &self.urls.object;
        let if_match = matches!(self.job().overwrite, Overwrite::IfMatch(_));
        let step = self
            .retrying("PutObject", |attempt| {
                let headers = headers.clone();
                let body = chunk.body();
                async move {
                    let response = self.send(WriteMethod::Put, url, headers, body, true).await?;
                    match response.status {
                        StatusCode::OK => {
                            check_echo(&response, crc, "PutObject")?;
                            Ok(PutStep::Created {
                                etag: etag_of(&response, "PutObject")?,
                                version_id: version_of(&response)?,
                            })
                        }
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
                    }
                }
            })
            .await;
        drop(chunk);
        let outcome = match step {
            Ok(PutStep::Created { etag, version_id }) => UploadOutcome::Uploaded {
                etag,
                crc64nvme: crc,
                version_id,
                confirmed_by: Confirmation::Reply,
            },
            Ok(PutStep::Conflict) => UploadOutcome::Conflict,
            Ok(PutStep::Ambiguous(reason)) => self.prove(reason, crc).await,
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
            self.acknowledged(0, len);
        }
        Ok(outcome)
    }

    async fn multipart(&self, plan: &PartPlan) -> Result<UploadOutcome> {
        let mut restarts = 0u32;
        loop {
            let upload = self.create().await?;
            let reason = match self.drive(&upload, plan).await {
                Drive::Done(outcome) => return Ok(outcome),
                Drive::Failed { error, completing } => {
                    return self.fail(&upload, error, completing).await;
                }
                Drive::Conflict => {
                    // a failed condition leaves the upload open
                    return match self.abort(&upload).await {
                        Ok(_) => Ok(UploadOutcome::Conflict),
                        Err(err) => Err(self.left_open(
                            &upload,
                            format!(
                                "the write condition failed (412), then the abort failed: {err:#}"
                            ),
                        )),
                    };
                }
                Drive::Ambiguous { reason, whole } => {
                    return self.settle_ambiguous(&upload, reason, whole).await;
                }
                Drive::Restart(reason) => reason,
            };
            if let Err(err) = self.abort(&upload).await {
                return Err(self.left_open(
                    &upload,
                    format!("{reason}; starting over needs the old upload aborted, which failed: {err:#}"),
                ));
            }
            restarts += 1;
            self.stats.restarts.store(restarts, Ordering::Relaxed);
            if restarts > MAX_RESTARTS {
                bail!("{reason}, {restarts} times in a row; giving up");
            }
            if !self.condition_still_holds().await {
                return Ok(UploadOutcome::Conflict);
            }
            self.emit(UploadEvent::Restarting {
                target: self.urls.object.clone(),
                reason: format!(
                    "{reason}; starting a new multipart upload ({restarts} of {MAX_RESTARTS})"
                ),
            });
        }
    }

    /// Uploads every part to `upload` and completes it, reconciling once on `InvalidPart`
    async fn drive(&self, upload: &UploadId, plan: &PartPlan) -> Drive {
        let mut acks = match self
            .send_parts(upload, plan, plan.numbers().collect())
            .await
        {
            Ok(acks) => acks,
            Err(error) => {
                return Drive::Failed {
                    error,
                    completing: Completing::No,
                };
            }
        };
        let mut reconciled = false;
        loop {
            if let Err(error) = self.job().source.check_unchanged() {
                return Drive::Failed {
                    error,
                    completing: Completing::No,
                };
            }
            let whole = combined(&acks);
            match self.complete(upload, &acks).await {
                Ok(CompleteStep::Done { etag, version_id }) => {
                    return Drive::Done(UploadOutcome::Uploaded {
                        etag,
                        crc64nvme: combined(&acks),
                        version_id,
                        confirmed_by: Confirmation::Reply,
                    });
                }
                Ok(CompleteStep::Conflict) => return Drive::Conflict,
                Ok(CompleteStep::Restart(reason)) => return Drive::Restart(reason),
                Ok(CompleteStep::Ambiguous(reason)) => return Drive::Ambiguous { reason, whole },
                Ok(CompleteStep::InvalidPart) if !reconciled => {
                    reconciled = true;
                    acks = match self.reconcile(upload, plan, acks).await {
                        Ok(acks) => acks,
                        Err(error) => {
                            return Drive::Failed {
                                error,
                                completing: Completing::No,
                            };
                        }
                    };
                }
                Ok(CompleteStep::InvalidPart) => {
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

    async fn create(&self) -> Result<UploadId> {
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
        self.retrying("CreateMultipartUpload", |_| {
            let headers = headers.clone();
            let url = &url;
            async move {
                let response = self
                    .send(WriteMethod::Post, url, headers, WriteBody::empty(), false)
                    .await?;
                if response.status != StatusCode::OK {
                    return Err(response.into_error("CreateMultipartUpload"));
                }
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
            }
        })
        .await
        .map_err(GaveUp::into_report)
    }

    /// Sends `numbers` concurrently, up to the prepared worker count
    ///
    /// The first failure stops every part from starting another attempt, then waits for the
    /// attempts already on the wire: S3 may still store a part that is in progress during an
    /// abort, so returning (and aborting) only once none are left means the abort removes
    /// everything
    async fn send_parts(
        &self,
        upload: &UploadId,
        plan: &PartPlan,
        numbers: Vec<PartNumber>,
    ) -> Result<Vec<PartAck>> {
        let stop = AtomicBool::new(false);
        let mut acks = Vec::with_capacity(numbers.len());
        let mut failure = None;
        let mut pending = futures::stream::iter(numbers)
            .map(|number| self.send_part(upload, plan, number, &stop))
            .buffer_unordered(self.prepared.workers);
        while let Some(ack) = pending.next().await {
            match ack {
                Ok(ack) => acks.push(ack),
                Err(error) => {
                    stop.store(true, Ordering::Relaxed);
                    failure.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        acks.sort_by_key(|ack| ack.number);
        Ok(acks)
    }

    async fn send_part(
        &self,
        upload: &UploadId,
        plan: &PartPlan,
        number: PartNumber,
        stop: &AtomicBool,
    ) -> Result<PartAck> {
        const STOPPED: &str = "stopped after another part failed";
        if stop.load(Ordering::Relaxed) {
            bail!(STOPPED);
        }
        let (offset, len) = plan.range(number);
        let chunk = self.read(offset, len).await?;
        let crc = chunk.crc;
        let url = self.urls.part(upload, number)?;
        let mut headers = HeaderMap::new();
        if let Some(crc) = crc {
            headers.insert(CRC64NVME_HEADER, crc_header(crc));
        }
        let what = format!("UploadPart {number}");
        let etag = self
            .retrying(&what, |_| {
                let headers = headers.clone();
                let body = chunk.body();
                let (url, what) = (&url, &what);
                async move {
                    if stop.load(Ordering::Relaxed) {
                        return Err(fatal(STOPPED.to_string()));
                    }
                    let response = self
                        .send(WriteMethod::Put, url, headers, body, true)
                        .await?;
                    if response.status != StatusCode::OK {
                        return Err(response.into_error(what));
                    }
                    check_echo(&response, crc, what)?;
                    etag_of(&response, what)
                }
            })
            .await
            .map_err(GaveUp::into_report)?;
        drop(chunk);
        self.acknowledged(offset, len);
        Ok(PartAck {
            number,
            etag,
            crc,
            size: len,
        })
    }

    async fn complete(&self, upload: &UploadId, acks: &[PartAck]) -> Result<CompleteStep, GaveUp> {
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
        let if_match = matches!(self.job().overwrite, Overwrite::IfMatch(_));
        self.retrying("CompleteMultipartUpload", |attempt| {
            let headers = headers.clone();
            let body = WriteBody::sha256(body.clone());
            let url = &url;
            async move {
                let response = self
                    .send(WriteMethod::Post, url, headers, body, false)
                    .await?;
                classify_complete(response, attempt, whole, if_match)
            }
        })
        .await
    }

    /// Lists the upload's parts and resends every part whose size, ETag or checksum differs
    /// from its acknowledgment
    async fn reconcile(
        &self,
        upload: &UploadId,
        plan: &PartPlan,
        acks: Vec<PartAck>,
    ) -> Result<Vec<PartAck>> {
        let listed = self.list_parts(upload).await?;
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
        self.stats.resent.fetch_add(count, Ordering::Relaxed);
        good.extend(self.send_parts(upload, plan, resend).await?);
        good.sort_by_key(|ack| ack.number);
        Ok(good)
    }

    async fn list_parts(&self, upload: &UploadId) -> Result<BTreeMap<PartNumber, ListedPart>> {
        let mut parts = BTreeMap::new();
        let mut marker: Option<PartNumber> = None;
        let headers = HeaderMap::new();
        // 1,000 parts a page, so a well-behaved listing ends within 10 pages
        for _ in 0..=usize::from(MAX_PARTS) / 1000 {
            let object = self.urls.list_parts(upload, marker)?;
            let body = self
                .retrying("ListParts", |_| async {
                    self.uploader
                        .inner
                        .transport
                        .get_bytes(&object, &headers, LIST_PARTS_LIMIT)
                        .await
                        .map_err(|error| without_upload_id(error, upload))
                })
                .await
                .map_err(GaveUp::into_report)?;
            let page = match parse_list_parts(&body)? {
                S3Reply::Success(page) => page,
                S3Reply::Error(error) => bail!("ListParts failed: {error}"),
            };
            if page.upload_id != *upload {
                bail!("ListParts answered for another upload");
            }
            parts.extend(page.parts.into_iter().map(|part| (part.number, part)));
            match page.next_marker {
                None => return Ok(parts),
                Some(next) if marker.is_none_or(|marker| next > marker) => marker = Some(next),
                Some(next) => bail!("ListParts marker went back to part {next}"),
            }
        }
        bail!("ListParts listed more pages than 10,000 parts need")
    }

    async fn abort(&self, upload: &UploadId) -> Result<Aborted> {
        let url = self.urls.upload(upload)?;
        self.retrying("AbortMultipartUpload", |_| {
            let url = &url;
            async move {
                let response = self
                    .send(
                        WriteMethod::Delete,
                        url,
                        HeaderMap::new(),
                        WriteBody::empty(),
                        false,
                    )
                    .await?;
                match response.status {
                    StatusCode::NO_CONTENT | StatusCode::OK => Ok(Aborted::Removed),
                    StatusCode::NOT_FOUND
                        if error_code(&response).as_deref() == Some("NoSuchUpload") =>
                    {
                        Ok(Aborted::Gone)
                    }
                    _ => Err(response.into_error("AbortMultipartUpload")),
                }
            }
        })
        .await
        .map_err(GaveUp::into_report)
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
            (Ok(Aborted::Removed), _) => Err(error.wrap_err("the multipart upload was aborted")),
            // gone after a Complete with no reply: completed, then replaced or removed?
            (Ok(Aborted::Gone), Some(outcome)) => Ok(outcome),
            (Ok(Aborted::Gone), None) => {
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
            Ok(Aborted::Removed) => Ok(UploadOutcome::Conflict),
            Ok(Aborted::Gone) => Ok(outcome),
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
        let expected = match &self.job().overwrite {
            Overwrite::Always => return true,
            Overwrite::IfAbsent => None,
            Overwrite::IfMatch(etag) => Some(etag),
        };
        match self.uploader.head_at(&self.urls).await {
            Ok(info) => info.map(|info| info.etag).as_ref() == expected,
            Err(_) => true,
        }
    }

    /// Whether the stored object is this write: its marker, size and (when sent) full-object
    /// CRC64NVME must all match
    async fn prove(&self, reason: String, crc: Option<Crc64Nvme>) -> UploadOutcome {
        match self.look(reason, crc).await {
            Proof::Ours(outcome) => outcome,
            Proof::NotOurs(reason) | Proof::Unreadable(reason) => UploadOutcome::Unknown { reason },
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
            Ok(Some(info)) => info,
            Ok(None) => return Proof::NotOurs(format!("{reason}; HEAD finds no object")),
            Err(err) => return Proof::Unreadable(format!("{reason}; HEAD failed: {err:#}")),
        };
        let len = self.job().source.len();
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

    fn left_open(&self, upload: &UploadId, cause: String) -> eyre::Report {
        eyre::Report::new(UploadLeftOpen {
            target: self.job().target.to_string(),
            upload_id: upload.clone(),
            cause,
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
                "CompleteMultipartUpload retry {attempt} found no upload after an earlier attempt got no usable reply, which may have completed it"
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
            "CompleteMultipartUpload retry {attempt} failed its condition (412) after an earlier attempt got no usable reply, which may have been this write"
        ))),
        StatusCode::NOT_FOUND if code.as_deref() == Some("NoSuchUpload") => no_such_upload(),
        StatusCode::NOT_FOUND if if_match => Ok(CompleteStep::Conflict),
        StatusCode::CONFLICT if code.as_deref() == Some("ConditionalRequestConflict") => Ok(
            CompleteStep::Restart("CompleteMultipartUpload conflicted with a concurrent write (409 ConditionalRequestConflict)".into()),
        ),
        StatusCode::BAD_REQUEST if code.as_deref() == Some("InvalidPart") => {
            Ok(CompleteStep::InvalidPart)
        }
        _ => Err(response.into_error("CompleteMultipartUpload")),
    }
}

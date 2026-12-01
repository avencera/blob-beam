//! One run of [`Uploader::upload`]: the single `PutObject` path, the multipart path with its
//! journal, and the recovery around them (resume from the journal, reply classification,
//! `InvalidPart` reconcile, restart after a conditional conflict, abort, cleanup after a lost
//! `CreateMultipartUpload` reply, and the `HeadObject` proof after an ambiguous reply)

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use eyre::{Result, WrapErr, bail, eyre};
use futures::StreamExt;
use http::{HeaderMap, HeaderValue, StatusCode};

use crate::checksum::{CRC64NVME_HEADER, Crc64Nvme};
use crate::retry::{AttemptError, GaveUp, RetryNotice, retry};
use crate::s3proto::{
    ChecksumType, CompletePart, ETag, ListedPart, PartNumber, S3Reply, S3Timestamp, UploadId,
    VersionId, complete_multipart_upload_body, parse_complete_multipart_upload,
    parse_initiate_multipart_upload, parse_list_parts,
};
use crate::source::Auth;
use crate::transport::{SendProgress, WriteBody, WriteMethod, WriteResponse};
use crate::types::{Blake3Hex, RedactedUrl, Sha256Hex};
use crate::upload::digest::{ContentDigest, PartHash, PartTree};
use crate::upload::journal::{
    Binding, CreateWindow, FullParts, Journal, Loaded, PartRecord, Record, Stage,
};
use crate::upload::limits::{ChecksumMode, MAX_PARTS, Overwrite, PartPlan, PayloadSigning};
use crate::upload::listing::{AbortOutcome, S3BucketTarget, without_upload_id};
use crate::upload::metadata::WriteMarker;
use crate::upload::target::ObjectUrls;
use crate::upload::{
    Confirmation, MAX_RESTARTS, PreparedUpload, UploadEvent, UploadJob, UploadLeftOpen,
    UploadMethod, UploadOutcome, UploadReport, Uploader,
};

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
}

/// Bytes read from the source, with what their requests need computed up front
struct Chunk {
    bytes: Bytes,
    crc: Option<Crc64Nvme>,
    sha256: Option<Sha256Hex>,
    blake3: Option<PartHash>,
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
    blake3: Option<PartHash>,
}

impl PartAck {
    fn record(&self) -> PartRecord {
        PartRecord {
            number: self.number,
            etag: self.etag.clone(),
            size: self.size,
            crc64nvme: self.crc,
            blake3: self.blake3,
        }
    }

    fn from_record(record: PartRecord) -> Self {
        Self {
            number: record.number,
            etag: record.etag,
            crc: record.crc64nvme,
            size: record.size,
            blake3: record.blake3,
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
}

/// What `ListParts` shows of a journaled upload
enum Listed {
    /// `NoSuchUpload`: completed or aborted
    Gone,
    Parts(BTreeMap<PartNumber, ListedPart>),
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

pub(super) struct Session<'a> {
    uploader: &'a Uploader,
    prepared: &'a PreparedUpload,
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

/// Runs one prepared upload; a multipart upload runs under its journal
pub(super) async fn run(uploader: &Uploader, prepared: &PreparedUpload) -> Result<UploadReport> {
    let started = Instant::now();
    let job = &prepared.job;
    let context = || {
        format!(
            "uploading {} to {}",
            job.source.path().display(),
            job.target
        )
    };
    // a file changed since prepare would otherwise only be caught after every part was sent
    job.source.check_unchanged().wrap_err_with(context)?;
    let session = match prepared.method {
        UploadMethod::Single => {
            let session = Session::new(uploader, prepared, WriteMarker::new(), None)?;
            let outcome = session.single().await.wrap_err_with(context)?;
            return Ok(session.report(started, outcome, None));
        }
        UploadMethod::Multipart { plan } => {
            let journal =
                Journal::open(&uploader.inner.config.state_dir, job).wrap_err_with(context)?;
            let binding = Binding::of(prepared, &plan, uploader.inner.config.payload);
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
                                match FullParts::of(parts, &plan, prepared.checksum, job.digest) {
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
            let session = Session::new(uploader, prepared, marker, Some(ledger))?;
            if let Some((reason, old)) = stale {
                session.abandon_stale(reason, old).await;
            }
            let result = session.multipart(&plan, start).await;
            session.settle_journal(result.is_ok()).await;
            let outcome = result.wrap_err_with(context)?;
            let blake3 = session
                .multipart_blake3(&plan, &outcome)
                .await
                .wrap_err_with(context)?;
            (session, outcome, blake3)
        }
    };
    let (session, outcome, blake3) = session;
    Ok(session.report(started, outcome, blake3))
}

impl<'a> Session<'a> {
    fn new(
        uploader: &'a Uploader,
        prepared: &'a PreparedUpload,
        marker: WriteMarker,
        ledger: Option<Ledger>,
    ) -> Result<Self> {
        let stats = Stats::default();
        let sent = stats.sent.clone();
        let inner = uploader.inner.clone();
        Ok(Self {
            urls: ObjectUrls::new(&prepared.job.target)?,
            uploader,
            prepared,
            marker,
            stats,
            progress: Arc::new(move |bytes| {
                sent.fetch_add(bytes, Ordering::Relaxed);
                inner.bytes_sent.fetch_add(bytes, Ordering::Relaxed);
            }),
            ledger,
            abandoned: AtomicBool::new(false),
            undecided: AtomicBool::new(false),
            completed_parts: Mutex::new(Vec::new()),
            whole_blake3: Mutex::new(None),
        })
    }

    fn job(&self) -> &UploadJob {
        &self.prepared.job
    }

    fn checksummed(&self) -> bool {
        self.prepared.checksum == ChecksumMode::Crc64Nvme
    }

    fn reporting(&self) -> bool {
        self.job().digest == ContentDigest::Report
    }

    fn report(
        &self,
        started: Instant,
        outcome: UploadOutcome,
        multipart_blake3: Option<Blake3Hex>,
    ) -> UploadReport {
        let job = self.job();
        let uploaded = matches!(outcome, UploadOutcome::Uploaded { .. });
        let blake3 = multipart_blake3
            .or_else(|| *self.whole_blake3.lock().expect("blake3 lock"))
            .filter(|_| uploaded);
        UploadReport {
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
            parts_resumed: self.stats.resumed.load(Ordering::Relaxed),
            blake3,
        }
    }

    fn emit(&self, event: UploadEvent) {
        self.uploader.emit(event);
    }

    fn notice(&self, message: String) {
        self.emit(UploadEvent::Notice {
            target: self.urls.object.clone(),
            message,
        });
    }

    fn ledger(&self) -> &Ledger {
        self.ledger
            .as_ref()
            .expect("multipart sessions keep a journal")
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

    async fn retrying<T, F, Fut>(&self, what: &str, attempt: F) -> Result<T, GaveUp>
    where
        F: FnMut(u32) -> Fut,
        Fut: Future<Output = Result<T, AttemptError>>,
    {
        retry(
            &self.uploader.inner.config.retry,
            self.retry_notice(what),
            attempt,
        )
        .await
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
    /// signed payloads or a BLAKE3 report) hashes them, all on the blocking pool
    async fn read(&self, offset: u64, len: u64, hashing: Hashing) -> Result<Chunk> {
        let mut buffer = self.uploader.inner.pool.acquire(len).await?;
        let source = self.job().source.clone();
        let checksummed = self.checksummed();
        let signed = self.uploader.inner.config.payload == PayloadSigning::Sha256
            && matches!(self.urls.auth, Auth::SigV4(_));
        let (buffer, crc, sha256, blake3) = tokio::task::spawn_blocking(move || -> Result<_> {
            source.read_exact_at(buffer.as_mut_slice(), offset)?;
            let bytes = buffer.as_ref();
            let crc = checksummed.then(|| Crc64Nvme::of(bytes));
            let sha256 = signed.then(|| Sha256Hex::digest(bytes));
            let blake3 = match hashing {
                Hashing::None => None,
                Hashing::Whole => Some(PartHash::whole(bytes)),
                Hashing::Part { tree, index } => Some(tree.hash_part(index, bytes)),
            };
            Ok((buffer, crc, sha256, blake3))
        })
        .await
        .map_err(|err| eyre!("the read task failed: {err}"))??;
        Ok(Chunk {
            bytes: buffer.freeze(),
            crc,
            sha256,
            blake3,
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
        let hashing = if self.reporting() {
            Hashing::Whole
        } else {
            Hashing::None
        };
        let chunk = self.read(0, len, hashing).await?;
        let crc = chunk.crc;
        *self.whole_blake3.lock().expect("blake3 lock") = chunk.blake3.map(PartHash::root);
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

    async fn multipart(&self, plan: &PartPlan, mut start: Start) -> Result<UploadOutcome> {
        let mut restarts = 0u32;
        loop {
            let (upload, step) = match start {
                Start::Fresh { orphans } => {
                    let upload = self.create(orphans).await?;
                    let step = self
                        .drive(&upload, plan, Vec::new(), plan.numbers().collect(), false)
                        .await;
                    (upload, step)
                }
                Start::Resume {
                    upload,
                    parts,
                    orphans,
                } => {
                    let parts: Vec<PartAck> = parts.into_iter().map(PartAck::from_record).collect();
                    match self.list_parts(&upload).await? {
                        Listed::Gone => {
                            *self.completed_parts.lock().expect("parts lock") = parts.clone();
                            let reason =
                                "the journaled multipart upload no longer exists".to_string();
                            match self.look(reason, whole_crc(&parts, plan)).await {
                                Proof::Ours(outcome) => {
                                    self.stats
                                        .resumed
                                        .store(u32::from(plan.count()), Ordering::Relaxed);
                                    return Ok(outcome);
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
                            self.ledger().replace(Stage::Initiated {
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
                            let step = self.drive(&upload, plan, done, missing, false).await;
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
                        return Ok(outcome);
                    }
                    self.ledger().replace(Stage::Completing {
                        upload_id: upload.clone(),
                        parts: parts.iter().map(PartAck::record).collect(),
                    });
                    self.emit(UploadEvent::Resuming {
                        target: self.urls.object.clone(),
                        parts_done: resumed,
                        parts_total: u32::from(plan.count()),
                    });
                    let step = self.drive(&upload, plan, parts, Vec::new(), true).await;
                    (upload, step)
                }
            };
            let reason = match step {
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

    /// Uploads parts `send` to `upload`, then completes it with those and `done`, reconciling
    /// once on `InvalidPart`; `maybe_sent` says an earlier run may already have sent this
    /// Complete, so its first attempt is read as a retry
    async fn drive(
        &self,
        upload: &UploadId,
        plan: &PartPlan,
        done: Vec<PartAck>,
        send: Vec<PartNumber>,
        maybe_sent: bool,
    ) -> Drive {
        let mut acks = done;
        match self.send_parts(upload, plan, send).await {
            Ok(sent) => acks.extend(sent),
            Err(error) => {
                return Drive::Failed {
                    error,
                    completing: Completing::No,
                };
            }
        }
        acks.sort_by_key(|ack| ack.number);
        let mut reconciled = false;
        loop {
            if let Err(error) = self.job().source.check_unchanged() {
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
            if let Err(error) = self.ledger().transition(completing).await {
                return Drive::Failed {
                    error,
                    completing: Completing::No,
                };
            }
            match self.complete(upload, &acks, maybe_sent).await {
                Ok(CompleteStep::Done { etag, version_id }) => {
                    return Drive::Done(UploadOutcome::Uploaded {
                        etag,
                        crc64nvme: whole,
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

    /// Creates a new multipart upload, journaling each attempt before it is sent and the
    /// upload ID before returning; then aborts any upload a lost Create reply may have left
    ///
    /// Any Create attempt that got no definite reply may still have created an upload, and the
    /// store gives no way to tell it from anyone else's but its key and initiation time. So
    /// when a Create needed a retry, or an earlier run journaled Create attempts it never saw a
    /// reply to (`inherited`), every other upload of exactly this key initiated while those
    /// attempts were sent (give or take [`ORPHAN_CLOCK_SLACK`]) is aborted. That window is
    /// seconds wide, and only a concurrent writer of the same key inside it could lose an
    /// upload to this, which then fails rather than writing anything wrong
    async fn create(&self, inherited: Option<CreateWindow>) -> Result<UploadId> {
        if let Some(window) = inherited {
            self.sweep(None, window).await;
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
        let upload = self
            .retrying("CreateMultipartUpload", |attempt| {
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
                    self.ledger()
                        .transition(Stage::Creating { attempts })
                        .await
                        .map_err(|err| {
                            AttemptError::Fatal(
                                err.wrap_err("journaling the CreateMultipartUpload attempt"),
                            )
                        })?;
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
            .map_err(GaveUp::into_report)?;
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
        if let Err(error) = self.ledger().transition(initiated).await {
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
        Ok(upload)
    }

    /// Best effort: aborts every upload of this key but `own` that Create attempts in `window`
    /// may have made (see [`Session::create`])
    async fn sweep(&self, own: Option<&UploadId>, window: CreateWindow) {
        let target = &self.job().target;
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
        self.ledger().orphans_cleaned();
    }

    /// Sends `numbers` concurrently, up to the prepared worker count, journaling
    /// acknowledgments about once per checkpoint interval and once more on the way out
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
        let interval = self.uploader.inner.config.checkpoint_interval;
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut pending = futures::stream::iter(numbers)
            .map(|number| self.send_part(upload, plan, number, &stop))
            .buffer_unordered(self.prepared.workers);
        loop {
            tokio::select! {
                next = pending.next() => match next {
                    None => break,
                    Some(Ok(ack)) => {
                        self.ledger().ack(&ack);
                        acks.push(ack);
                    }
                    Some(Err(error)) => {
                        stop.store(true, Ordering::Relaxed);
                        failure.get_or_insert(error);
                    }
                },
                _ = ticker.tick() => {
                    if let Err(error) = self.ledger().flush().await {
                        stop.store(true, Ordering::Relaxed);
                        failure.get_or_insert(error);
                    }
                }
            }
        }
        if let Err(error) = self.ledger().flush().await {
            failure.get_or_insert(error);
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
        let chunk = self
            .read(offset, len, self.part_hashing(plan, number)?)
            .await?;
        let crc = chunk.crc;
        let blake3 = chunk.blake3;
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
            blake3,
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

    /// The object's BLAKE3 for a report: the part hashes the Complete (or a HEAD proof) used,
    /// with any part an earlier run did not journal read and hashed again
    async fn multipart_blake3(
        &self,
        plan: &PartPlan,
        outcome: &UploadOutcome,
    ) -> Result<Option<Blake3Hex>> {
        if !self.reporting() || !matches!(outcome, UploadOutcome::Uploaded { .. }) {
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
        for number in plan.numbers() {
            let hash = match known.get(&number) {
                Some(hash) => *hash,
                None => {
                    let (offset, len) = plan.range(number);
                    let chunk = self
                        .read(offset, len, self.part_hashing(plan, number)?)
                        .await?;
                    chunk.blake3.expect("hashed in report mode")
                }
            };
            hashes.push(hash);
        }
        tree.finish(&hashes).map(Some)
    }

    async fn complete(
        &self,
        upload: &UploadId,
        acks: &[PartAck],
        maybe_sent: bool,
    ) -> Result<CompleteStep, GaveUp> {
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
        let earlier = u32::from(maybe_sent);
        self.retrying("CompleteMultipartUpload", |attempt| {
            let headers = headers.clone();
            let body = WriteBody::sha256(body.clone());
            let url = &url;
            async move {
                let response = self
                    .send(WriteMethod::Post, url, headers, body, false)
                    .await?;
                classify_complete(response, attempt + earlier, whole, if_match)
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
        let Listed::Parts(listed) = self.list_parts(upload).await? else {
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
        self.stats.resent.fetch_add(count, Ordering::Relaxed);
        good.extend(self.send_parts(upload, plan, resend).await?);
        good.sort_by_key(|ack| ack.number);
        Ok(good)
    }

    /// Every part `ListParts` shows for `upload`, page by page, or [`Listed::Gone`] once the
    /// upload is completed or aborted
    async fn list_parts(&self, upload: &UploadId) -> Result<Listed> {
        let mut parts = BTreeMap::new();
        let mut marker: Option<PartNumber> = None;
        let headers = HeaderMap::new();
        // 1,000 parts a page, so a well-behaved listing ends within 10 pages
        for _ in 0..=usize::from(MAX_PARTS) / 1000 {
            let object = self.urls.list_parts(upload, marker)?;
            let reply = self
                .retrying("ListParts", |_| async {
                    self.uploader
                        .inner
                        .transport
                        .get_s3(&object, &headers, LIST_PARTS_LIMIT)
                        .await
                        .map_err(|error| without_upload_id(error, upload))
                })
                .await
                .map_err(GaveUp::into_report)?;
            let body = match reply {
                S3Reply::Success(body) => body,
                S3Reply::Error(error) if error.code.as_str() == "NoSuchUpload" => {
                    return Ok(Listed::Gone);
                }
                S3Reply::Error(error) => bail!("ListParts failed: {error}"),
            };
            let page = match parse_list_parts(&body)? {
                S3Reply::Success(page) => page,
                S3Reply::Error(error) if error.code.as_str() == "NoSuchUpload" => {
                    return Ok(Listed::Gone);
                }
                S3Reply::Error(error) => bail!("ListParts failed: {error}"),
            };
            if page.upload_id != *upload {
                bail!("ListParts answered for another upload");
            }
            parts.extend(page.parts.into_iter().map(|part| (part.number, part)));
            match page.next_marker {
                None => return Ok(Listed::Parts(parts)),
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
            CompleteStep::Restart("CompleteMultipartUpload conflicted with a concurrent write (409 ConditionalRequestConflict)".into()),
        ),
        StatusCode::BAD_REQUEST if code.as_deref() == Some("InvalidPart") => {
            Ok(CompleteStep::InvalidPart)
        }
        _ => Err(response.into_error("CompleteMultipartUpload")),
    }
}

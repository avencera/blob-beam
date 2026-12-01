//! Sessions whose length is known only at their end: the pipeline behind an
//! [`crate::upload::UploadWriter`] and the driver of a [`crate::upload::GrowingFile`] upload
//!
//! Both send parts as their bytes become ready, then finish through the same Complete, HEAD
//! proof and abort paths as a file upload ([`Session::multipart`] with [`Start::Sent`]), or as
//! one `PutObject` when the object fits one part. Neither keeps a journal

use std::sync::Arc;
use std::time::Instant;

use eyre::{Result, WrapErr, eyre};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};
use tokio::task::JoinSet;

use super::{
    Hashing, Inflight, MultipartCtx, ObjectSpec, Origin, PartAck, PartQueue, PartSpec, Session,
    SessionParts, SessionRun, Shape, Start, WholeHashing,
};
use crate::s3proto::{PartNumber, UploadId};
use crate::upload::growing::{Growth, PreparedGrowing};
use crate::upload::limits::PartPlan;
use crate::upload::metadata::{ObjectMetadata, WriteMarker};
use crate::upload::pool::PoolBuffer;
use crate::upload::scheduler::{
    FailureSignal, LargePartQueue, PartResult, PlanActivity, SessionOutput,
};
use crate::upload::streaming::{StreamDigest, StreamLayout, WriterLink};
use crate::upload::{UploadLeftOpen, UploadMethod, UploadReport, Uploader};

/// What an [`crate::upload::UploadWriter`] hands its pipeline
pub(crate) enum WriterMsg {
    /// A full part, which more bytes follow
    Part {
        number: PartNumber,
        buffer: PoolBuffer,
        slot: OwnedSemaphorePermit,
    },
    /// The end of the stream: the bytes after the last full part (none for an empty stream),
    /// and the stream's length
    Finish {
        tail: Option<(PoolBuffer, OwnedSemaphorePermit)>,
        len: u64,
    },
    /// The writer refused more bytes
    Fail(eyre::Report),
}

/// Spawns the pipeline of a new writer on the current Tokio runtime and returns the channel
/// that feeds it and the receiver of its report
pub(crate) fn start_writer(
    uploader: &Uploader,
    spec: ObjectSpec,
    metadata: ObjectMetadata,
    layout: StreamLayout,
    link: Arc<WriterLink>,
) -> Result<(
    mpsc::UnboundedSender<WriterMsg>,
    oneshot::Receiver<Result<UploadReport>>,
)> {
    let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
        eyre!("an UploadWriter is created inside a Tokio runtime, which runs its parts")
    })?;
    let session = Arc::new(Session::new(SessionParts {
        uploader: uploader.clone(),
        spec,
        origin: Origin::Stream,
        shape: None,
        metadata,
        precomputed_blake3: None,
        whole_tree: None,
        activity: None,
        hash_alloc: None,
        marker: WriteMarker::new(),
        ledger: None,
    })?);
    let (parts, messages) = mpsc::unbounded_channel();
    let (done_tx, done) = oneshot::channel();
    runtime.spawn(async move {
        let context = format!("streaming to {}", session.spec.target);
        let notifier = session.clone();
        let result = Pipeline {
            session,
            layout,
            link,
            signal: Arc::new(FailureSignal::new()),
            started: Instant::now(),
        }
        .run(messages)
        .await
        .wrap_err(context);
        // a writer dropped without finish() has no one to tell that its upload stayed open
        if let Err(Err(error)) = done_tx.send(result)
            && error.downcast_ref::<UploadLeftOpen>().is_some()
        {
            notifier.notice(format!("{error:#}"));
        }
    });
    Ok((parts, done))
}

/// One writer's upload, run on its own task
struct Pipeline {
    session: Arc<Session>,
    layout: StreamLayout,
    link: Arc<WriterLink>,
    /// Stops this stream's parts; separate from the writer's own stop, which carries the reason
    signal: Arc<FailureSignal>,
    started: Instant,
}

impl Pipeline {
    fn signal(&self) -> &Arc<FailureSignal> {
        &self.signal
    }

    async fn run(self, mut messages: mpsc::UnboundedReceiver<WriterMsg>) -> Result<UploadReport> {
        let mut upload: Option<UploadId> = None;
        let mut sends: JoinSet<PartResult> = JoinSet::new();
        let mut acks: Vec<PartAck> = Vec::new();
        let ended = loop {
            tokio::select! {
                message = messages.recv() => match message {
                    Some(WriterMsg::Part { number, buffer, slot }) => {
                        let id = match &upload {
                            Some(id) => id.clone(),
                            None => match self.session.create(None, self.signal()).await {
                                Ok(Some(id)) => upload.insert(id).clone(),
                                Ok(None) => break Err(eyre!("the upload was stopped")),
                                Err(error) => break Err(error),
                            },
                        };
                        let session = self.session.clone();
                        let signal = self.signal().clone();
                        let part_size = self.layout.part_size();
                        sends.spawn(async move {
                            let result = session
                                .stream_part(&id, number, part_size, buffer, &signal)
                                .await;
                            drop(slot);
                            result
                        });
                    }
                    Some(WriterMsg::Finish { tail, len }) => break Ok((tail, len)),
                    Some(WriterMsg::Fail(error)) => break Err(error),
                    None => {
                        break Err(eyre!(
                            "the UploadWriter was dropped without finish(), so the upload was abandoned"
                        ));
                    }
                },
                Some(joined) = sends.join_next(), if !sends.is_empty() => {
                    match part_outcome(joined) {
                        Ok(Some(ack)) => acks.push(ack),
                        // stopped by a sibling's failure, which reports itself
                        Ok(None) => {}
                        Err(error) => break Err(error),
                    }
                }
            }
        };
        let (tail, len) = match ended {
            Ok(end) => end,
            Err(error) => return Err(self.abandon(error, &mut sends).await),
        };
        let mut stopped = false;
        while let Some(joined) = sends.join_next().await {
            match part_outcome(joined) {
                Ok(Some(ack)) => acks.push(ack),
                Ok(None) => stopped = true,
                Err(error) => return Err(self.abandon(error, &mut sends).await),
            }
        }
        if stopped {
            let error = eyre!("the upload was stopped");
            return Err(self.abandon(error, &mut sends).await);
        }
        match upload {
            None => self.put(tail, len).await,
            Some(upload) => {
                let Some((buffer, slot)) = tail else {
                    // a write cancelled after it sent the full buffer but before it took a byte
                    // of the next part leaves no tail: the part already sent is the last one
                    if self.session.reporting() && acks.len() == 1 {
                        let error = eyre!(
                            "the stream's one part went out before finish(), hashed as the first of several, so its BLAKE3 cannot be reported; nothing was committed"
                        );
                        return Err(self.abandon(error, &mut sends).await);
                    }
                    acks.sort_by_key(|ack| ack.number);
                    return self.complete(upload, acks, len).await;
                };
                let number = u16::try_from(acks.len() + 1).ok().and_then(PartNumber::new);
                let Some(number) = number else {
                    let error = eyre!("a stream cannot have more than 10,000 parts");
                    return Err(self.abandon(error, &mut sends).await);
                };
                let last = self
                    .session
                    .stream_part(
                        &upload,
                        number,
                        self.layout.part_size(),
                        buffer,
                        self.signal(),
                    )
                    .await;
                drop(slot);
                match part_outcome(Ok(last)) {
                    Ok(Some(ack)) => acks.push(ack),
                    Ok(None) => {
                        let error = eyre!("the upload was stopped");
                        return Err(self.abandon(error, &mut sends).await);
                    }
                    Err(error) => return Err(self.abandon(error, &mut sends).await),
                }
                acks.sort_by_key(|ack| ack.number);
                self.complete(upload, acks, len).await
            }
        }
    }

    /// A stream within one part: one `PutObject`
    async fn put(
        &self,
        tail: Option<(PoolBuffer, OwnedSemaphorePermit)>,
        len: u64,
    ) -> Result<UploadReport> {
        let session = &self.session;
        session.set_shape(Shape {
            len,
            method: UploadMethod::Single,
        });
        let (buffer, slot) = match tail {
            Some((buffer, slot)) => (buffer, Some(slot)),
            None => (
                session.uploader.inner.pool.acquire_capped(0, None).await?,
                None,
            ),
        };
        let chunk = session.chunk_of(buffer, session.whole_hashing()).await?;
        let outcome = session.put(chunk, self.signal()).await;
        drop(slot);
        let outcome = outcome?.ok_or_else(|| eyre!("the upload was stopped"))?;
        Ok(session.report(self.started, outcome, None))
    }

    /// Completes the multipart upload of a stream of `len` bytes whose every part is in `acks`
    async fn complete(
        &self,
        upload: UploadId,
        acks: Vec<PartAck>,
        len: u64,
    ) -> Result<UploadReport> {
        let session = &self.session;
        let plan = match PartPlan::with_exact_part_size(
            len,
            self.layout.part_size(),
            session.spec.target.provider,
        ) {
            Ok(plan) => plan,
            Err(error) => return Err(session.abort_after(&upload, error).await),
        };
        session.set_shape(Shape {
            len,
            method: UploadMethod::Multipart { plan },
        });
        let ctx = MultipartCtx {
            parts: None,
            signal: self.signal(),
        };
        let outcome = session
            .multipart(&plan, Start::Sent { upload, acks }, &ctx)
            .await?;
        let Some(outcome) = outcome else {
            let error = eyre!("the upload was stopped");
            return Err(match session.open() {
                Some(open) => session.abort_after(&open, error).await,
                None => error,
            });
        };
        let blake3 = session.multipart_blake3(&plan, &outcome).await?;
        Ok(session.report(self.started, outcome, blake3))
    }

    /// Fails the writer with `error`: stops its parts, waits for those on the wire, and aborts
    /// the multipart upload if one was created
    async fn abandon(&self, error: eyre::Report, sends: &mut JoinSet<PartResult>) -> eyre::Report {
        self.link.fail(&error);
        self.signal.stop_only();
        while sends.join_next().await.is_some() {}
        match self.session.open() {
            Some(upload) => self.session.abort_after(&upload, error).await,
            None => error,
        }
    }
}

/// A part's acknowledgment, `None` for a part stopped before it was sent, or why it failed
fn part_outcome(joined: Result<PartResult, tokio::task::JoinError>) -> Result<Option<PartAck>> {
    match joined {
        Ok(PartResult::Ack(ack)) => Ok(Some(ack)),
        Ok(PartResult::Failed(error)) => Err(error),
        Ok(PartResult::Stopped) => Ok(None),
        Err(error) => Err(eyre!("a part task failed: {error}")),
    }
}

impl Session {
    /// Aborts the multipart upload of a stream that was stopped from outside, which has no one
    /// to return a failed abort to, so a failure becomes a notice
    async fn abort_interrupted(&self) {
        let Some(open) = self.open() else {
            return;
        };
        if let Err(error) = self.abort(&open).await {
            self.notice(format!(
                "the upload was interrupted, and aborting its multipart upload failed ({error:#}); it still holds its parts until `blob-beam uploads abort` or an AbortIncompleteMultipartUpload lifecycle rule removes it"
            ));
        }
    }

    /// Checksums and hashes a full buffer of a stream as part `number`, then sends it
    async fn stream_part(
        &self,
        upload: &UploadId,
        number: PartNumber,
        part_size: u64,
        buffer: PoolBuffer,
        signal: &FailureSignal,
    ) -> PartResult {
        let index = u64::from(number.get() - 1);
        let hashing = if self.reporting() {
            Hashing::Subtree { part_size, index }
        } else {
            Hashing::None
        };
        match self.chunk_of(buffer, hashing).await {
            Ok(chunk) => {
                self.send_part(upload, number, index * part_size, chunk, signal)
                    .await
            }
            Err(error) => PartResult::Failed(error),
        }
    }

    /// The multipart upload this run created and has not aborted
    fn open(&self) -> Option<UploadId> {
        self.open_upload.lock().expect("open upload lock").clone()
    }

    /// Aborts `upload` after `error`, returning the error to report
    async fn abort_after(&self, upload: &UploadId, error: eyre::Report) -> eyre::Report {
        match self.abort(upload).await {
            Ok(_) => error.wrap_err("the multipart upload was aborted"),
            Err(abort) => self.left_open(upload, format!("{error:#} (abort: {abort:#})")),
        }
    }
}

/// Everything a growing-file session runs with
pub(crate) struct GrowingInit {
    pub(crate) uploader: Uploader,
    pub(crate) prepared: PreparedGrowing,
    pub(crate) activity: Option<Arc<PlanActivity>>,
}

/// Where a growing file's parts ended up
enum Grew {
    /// Every part is acknowledged, and the file is final at `len` bytes
    Sent {
        acks: Vec<PartAck>,
        len: u64,
    },
    /// Another job's fatal error stopped the run
    Interrupted,
    Failed(eyre::Report),
}

/// Uploads a growing file through `queue` at `open_seq`: parts are queued only once their bytes
/// are committed, so the shared workers never wait on the producer, while this session (and its
/// open-upload slot in a plan) does
pub(crate) async fn run_growing(
    init: GrowingInit,
    open_seq: u64,
    queue: Arc<LargePartQueue>,
    signal: Arc<FailureSignal>,
) -> Result<SessionRun> {
    let started = Instant::now();
    let job = &init.prepared.job;
    let layout = init.prepared.layout;
    let context = format!(
        "uploading growing file {} to {}",
        job.source.path().display(),
        job.target
    );
    if signal.is_stopped() {
        return Ok(SessionRun::Interrupted);
    }
    let (mut growth, origin) = Growth::new(&job.source, layout.max_len());
    let session = Arc::new(
        Session::new(SessionParts {
            uploader: init.uploader.clone(),
            spec: ObjectSpec {
                target: job.target.clone(),
                overwrite: job.overwrite.clone(),
                reporting: job.digest == StreamDigest::Report,
                checksum: init.prepared.checksum,
            },
            origin: Origin::Growing(origin),
            shape: None,
            metadata: job.metadata.clone(),
            precomputed_blake3: None,
            whole_tree: None,
            activity: init.activity.clone(),
            hash_alloc: None,
            marker: WriteMarker::new(),
            ledger: None,
        })
        .wrap_err(context.clone())?,
    );
    let part_size = layout.part_size();

    // the object needs a multipart upload once it is known to be longer than one part
    growth.observe().wrap_err(context.clone())?;
    while growth.final_len().is_none() && growth.committed() <= part_size {
        tokio::select! {
            changed = growth.changed() => changed.wrap_err(context.clone())?,
            () = signal.wait_stopped() => return Ok(SessionRun::Interrupted),
        }
    }
    if let Some(len) = growth.final_len()
        && len <= part_size
    {
        session.set_shape(Shape {
            len,
            method: UploadMethod::Single,
        });
        let outcome = match session.single(&signal).await {
            Ok(Some(outcome)) => outcome,
            Ok(None) => return Ok(SessionRun::Interrupted),
            Err(error) => return Err(error.wrap_err(context)),
        };
        return Ok(finished(session.report(started, outcome, None)));
    }

    let Some(upload) = session
        .create(None, &signal)
        .await
        .wrap_err(context.clone())?
    else {
        return Ok(SessionRun::Interrupted);
    };
    let parts = PartQueue {
        open_seq,
        queue: &queue,
    };
    let (acks, len) = match session
        .grow(&upload, layout, &mut growth, parts, &signal)
        .await
    {
        Grew::Sent { acks, len } => (acks, len),
        Grew::Interrupted => {
            session.abort_interrupted().await;
            return Ok(SessionRun::Interrupted);
        }
        Grew::Failed(error) => {
            return Err(session.abort_after(&upload, error).await.wrap_err(context));
        }
    };
    let plan = match PartPlan::with_exact_part_size(len, part_size, job.target.provider) {
        Ok(plan) => plan,
        Err(error) => return Err(session.abort_after(&upload, error).await.wrap_err(context)),
    };
    session.set_shape(Shape {
        len,
        method: UploadMethod::Multipart { plan },
    });
    let ctx = MultipartCtx {
        parts: Some(parts),
        signal: &signal,
    };
    let outcome = match session
        .multipart(&plan, Start::Sent { upload, acks }, &ctx)
        .await
    {
        Ok(Some(outcome)) => outcome,
        Ok(None) => {
            session.abort_interrupted().await;
            return Ok(SessionRun::Interrupted);
        }
        Err(error) => return Err(error.wrap_err(context)),
    };
    let blake3 = session
        .multipart_blake3(&plan, &outcome)
        .await
        .wrap_err(context)?;
    Ok(finished(session.report(started, outcome, blake3)))
}

fn finished(report: UploadReport) -> SessionRun {
    SessionRun::Finished(Box::new(SessionOutput {
        report,
        file_hashes: Some(Vec::new()),
    }))
}

impl Session {
    /// Queues each part of a growing file once its bytes are committed (or the file is final),
    /// until every part of the final file is acknowledged
    async fn grow(
        self: &Arc<Self>,
        upload: &UploadId,
        layout: StreamLayout,
        growth: &mut Growth,
        parts: PartQueue<'_>,
        signal: &FailureSignal,
    ) -> Grew {
        let part_size = layout.part_size();
        let (mut inflight, mut replies) = Inflight::new(parts);
        let mut next: u64 = 0;
        loop {
            let mut ready = Vec::new();
            if !inflight.cancelled {
                loop {
                    let offset = next * part_size;
                    let len = match growth.final_len() {
                        Some(total) if offset < total => part_size.min(total - offset),
                        Some(_) => break,
                        None if offset + part_size <= growth.committed() => part_size,
                        None => break,
                    };
                    let number = u16::try_from(next + 1).ok().and_then(PartNumber::new);
                    let Some(number) = number else {
                        signal.stop_only();
                        inflight.fail(eyre!("a growing file cannot have more than 10,000 parts"));
                        break;
                    };
                    ready.push(PartSpec {
                        number,
                        offset,
                        len,
                        hashing: if self.reporting() {
                            Hashing::Subtree {
                                part_size,
                                index: next,
                            }
                        } else {
                            Hashing::None
                        },
                        whole_hashing: WholeHashing::None,
                    });
                    next += 1;
                }
            }
            if !ready.is_empty() && !inflight.cancelled {
                inflight.submit(self, upload, ready);
            }
            if growth.final_len().is_some() || inflight.cancelled {
                inflight.seal();
            }
            if inflight.expected == 0 && inflight.reply_tx.is_none() {
                break;
            }
            let waiting_for_bytes = growth.final_len().is_none() && !inflight.cancelled;
            tokio::select! {
                reply = replies.recv() => {
                    if !inflight.on_reply(self, reply, signal) {
                        break;
                    }
                }
                changed = growth.changed(), if waiting_for_bytes => {
                    if let Err(error) = changed {
                        signal.stop_only();
                        inflight.fail(error);
                    }
                }
                () = signal.wait_stopped(), if !inflight.cancelled => inflight.cancel(),
            }
        }
        let len = growth.final_len();
        match inflight.settle(self, signal).await {
            super::SendPartsOutcome::AllAcked(acks) => match len {
                Some(len) => Grew::Sent { acks, len },
                None => Grew::Failed(eyre!("the growing file has no final length")),
            },
            super::SendPartsOutcome::Interrupted => Grew::Interrupted,
            super::SendPartsOutcome::OwnError(error) => Grew::Failed(error),
        }
    }
}

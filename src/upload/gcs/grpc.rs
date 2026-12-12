//! Connect the ordered upload owner to Storage RPCs and reconcile lost replies

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use eyre::{Result, bail, ensure, eyre};
use tokio::sync::{Notify, mpsc};

use super::stream::{Initiation, PushStep, Whole};
use super::{
    CHUNK, Confirmation, ContentHeader, Crc32c, Deferred, GcsBucketTarget, GcsObjectTarget,
    GcsWritePolicy, ObjectMetadata, Plan, Publication, UploadOutcome, UploadTarget, Uploader,
    WRITE_MARKER_NAME, WritePrecondition, check_size,
};
use crate::gcs::grpc::Client;
use crate::gcs::grpc::wire::storage::{
    ComposeObjectRequest, Object, ObjectChecksums, ObjectPreconditions, SourceObject,
    WriteObjectSpec,
};
use crate::gcs::grpc::write::{
    Error, PAYLOAD, Progress, QueryError, StreamAttempt, StreamControls, StreamFrame,
    StreamRetryState, Window, Write,
};
use crate::gcs::{GcsKey, GcsSnapshot};
use crate::pool::{BufferPool, PoolBuffer};
use crate::retry::{AttemptError, GaveUp, retry};
use crate::source::Auth;
use crate::transport::{ActiveGuard, RequestSlot};
use crate::upload::file::ActiveFile;
use crate::upload::scheduler::HashAllocation;

impl Publication {
    fn grpc_object(&self) -> Object {
        let id = self.plan.target.identity();
        let mut obj = Object {
            bucket: format!("projects/_/buckets/{}", id.bucket),
            name: id.object.to_string(),
            metadata: self
                .metadata
                .iter()
                .chain([(WRITE_MARKER_NAME, self.marker.as_str())])
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect(),
            ..Object::default()
        };
        for (key, v) in &self.metadata.1 {
            let field = match key {
                ContentHeader::Type => &mut obj.content_type,
                ContentHeader::Language => &mut obj.content_language,
                ContentHeader::CacheControl => &mut obj.cache_control,
                ContentHeader::Encoding => &mut obj.content_encoding,
                ContentHeader::Disposition => &mut obj.content_disposition,
            };
            field.clone_from(v);
        }
        obj
    }

    fn grpc_receipt(&self, obj: Object, size: u64, crc: Crc32c) -> Result<UploadOutcome> {
        let info = obj.info(self.plan.target.identity(), None)?;
        ensure!(
            info.metadata.get(WRITE_MARKER_NAME).map(String::as_str) == Some(self.marker.as_str()),
            "wrong GCS write marker"
        );
        Ok(UploadOutcome::GcsUploaded {
            receipt: info.receipt()?.verify(size, crc)?,
            confirmed_by: Confirmation::Reply,
        })
    }

    pub(super) async fn begin_grpc(
        &mut self,
        client: &Client,
        size: Option<u64>,
        resumable: bool,
    ) -> Result<Initiation<Write>> {
        let spec = WriteObjectSpec {
            resource: Some(self.grpc_object()),
            if_generation_match: self.plan.condition().wire().map(|g| g as i64),
            object_size: size.map(|n| n as i64),
            appendable: (!resumable).then_some(false),
        };
        loop {
            let slot = if resumable {
                let Some(slot) = self.grpc_slot().await? else {
                    return Ok(Initiation::Interrupted);
                };
                Some(slot)
            } else {
                None
            };
            let result = client
                .begin(&self.plan.target.identity().bucket, spec.clone(), resumable)
                .await;
            if matches!(result, Err(Error::Attempt(AttemptError::Fatal(_)))) {
                self.stop_plan();
            }
            drop(slot);
            match result {
                Ok(write) => return Ok(Initiation::Open(write)),
                Err(Error::Conflict { .. }) => return Ok(Initiation::Conflict),
                Err(Error::QueryRefused(e) | Error::Attempt(AttemptError::Fatal(e))) => {
                    return Err(e);
                }
                Err(Error::Refused(_) | Error::Attempt(AttemptError::Transient { .. })) => {
                    if !self.backoff().await? {
                        return Ok(Initiation::Interrupted);
                    }
                }
            }
        }
    }

    async fn grpc_slot(&self) -> Result<Option<RequestSlot>> {
        let inner = &self.uploader.inner;
        let lane = self.lane.as_ref().and_then(|l| l.requests.as_ref());
        let acquire = inner.transport.request_slot(lane);
        let slot = if let Some(stop) = &self.stop {
            tokio::select! {
                biased;
                () = stop.wait_stopped() => return Ok(None),
                permit = acquire => permit,
            }
        } else {
            acquire.await
        }?;
        Ok(Some(slot))
    }

    pub(super) async fn cancel_grpc(&self, write: &Write) -> Result<()> {
        retry(
            &self.uploader.config().retry,
            |_| {},
            |_| async { write.cancel().await },
        )
        .await
        .map_err(GaveUp::into_report)
    }

    async fn grpc_data(
        &mut self,
        write: &mut Write,
        window: &Window,
    ) -> Result<Option<Progress>, Error> {
        let Some(_slot) = self.grpc_slot().await.map_err(AttemptError::Fatal)? else {
            return Ok(None);
        };
        let inner = &self.uploader.inner;
        let (active, plan) = if write.resumable() {
            (
                &inner.active_parts,
                self.activity.as_ref().map(|a| a.parts_pair()),
            )
        } else {
            (
                &inner.active_puts,
                self.activity.as_ref().map(|a| a.puts_pair()),
            )
        };
        let _activity = ActiveGuard::enter(active, plan);
        let sent = self.sent.clone();
        let uploader = self.uploader.clone();
        let stop = self.stop.clone();
        let result = write
            .send(
                window,
                Arc::new(move |n| {
                    sent.fetch_add(n, Ordering::Relaxed);
                    uploader.inner.bytes_sent.fetch_add(n, Ordering::Relaxed);
                }),
                stop.as_deref(),
                &mut self.retries,
            )
            .await;
        if matches!(result, Err(Error::Attempt(AttemptError::Fatal(_)))) {
            self.stop_plan();
        }
        result
    }

    pub(super) async fn push_grpc(
        &mut self,
        write: &mut Write,
        window: Window,
    ) -> Result<PushStep> {
        enum Step {
            Send,
            Query,
        }
        let mut step = Step::Send;
        let mut failures = 0;
        let mut ambiguous = false;
        let mut floor = window.first;
        loop {
            if self.is_stopped() {
                if ambiguous && window.finish.is_some() {
                    break;
                }
                return Ok(PushStep::Interrupted);
            }
            // the pool reserves capacity for status and cancellation even when all data slots are busy
            let result = match step {
                Step::Send => self.grpc_data(write, &window).await,
                Step::Query => match write.query(&window).await {
                    Ok(progress) => Ok(Some(progress)),
                    Err(QueryError::Transient(error)) => Err(Error::Attempt(error)),
                    Err(QueryError::Refused(_)) if ambiguous && window.finish.is_some() => break,
                    Err(QueryError::Refused(error) | QueryError::Protocol(error)) => {
                        self.stop_plan();
                        return Err(error);
                    }
                },
            };
            match result {
                Ok(None) => {
                    if ambiguous && window.finish.is_some() {
                        break;
                    }
                    return Ok(PushStep::Interrupted);
                }
                Ok(Some(Progress::Complete(obj))) => {
                    let crc = window
                        .finish
                        .ok_or_else(|| eyre!("unexpected GCS resource"))?;
                    return self
                        .grpc_receipt(*obj, window.end(), crc)
                        .map(PushStep::Done);
                }
                Ok(Some(Progress::Persisted(offset))) if write.resumable() => {
                    self.confirm_up_to(offset);
                    if offset == window.end() && window.finish.is_none() {
                        return Ok(PushStep::Continue);
                    }
                    let probed = matches!(step, Step::Query);
                    step = Step::Send;
                    if offset > floor {
                        floor = offset;
                        failures = 0;
                        continue;
                    }
                    if probed {
                        continue;
                    }
                }
                Ok(Some(Progress::Persisted(_))) => break,
                Ok(Some(Progress::Expired)) if ambiguous || window.finish.is_some() => break,
                Ok(Some(Progress::Expired)) => return Err(eyre!("GCS upload session expired")),
                Err(Error::Conflict { .. }) if !ambiguous => {
                    let _ = self.cancel_grpc(write).await;
                    return Ok(PushStep::Done(UploadOutcome::Conflict));
                }
                Err(Error::Conflict { .. }) => break,
                Err(Error::QueryRefused(_)) if window.finish.is_some() => break,
                Err(Error::QueryRefused(e)) => {
                    self.stop_plan();
                    return Err(e);
                }
                Err(Error::Refused(reason)) => {
                    if !ambiguous && failures >= self.uploader.config().retry.max_retries {
                        return Err(eyre!(reason)
                            .wrap_err(Deferred::Retry("GCS write retry limit reached")));
                    }
                }
                Err(Error::Attempt(AttemptError::Fatal(e))) => return Err(e),
                Err(Error::Attempt(AttemptError::Transient { .. })) => {
                    ambiguous = window.finish.is_some();
                    if !write.resumable() {
                        break;
                    }
                    step = Step::Query;
                }
            }
            let retry = &self.uploader.config().retry;
            if failures >= retry.max_retries {
                break;
            }
            failures += 1;
            self.retries += 1;
            if !self.wait_for_retry(failures).await {
                if ambiguous && window.finish.is_some() {
                    break;
                }
                return Ok(PushStep::Interrupted);
            }
        }
        if let Some(crc) = window.finish {
            return self.settle(window.end(), crc).await.map(PushStep::Done);
        }
        Err(Deferred::Retry("GCS write checkpoint could not be confirmed").into())
    }
}

/// Frames live outside the read buffer (2 queued in channel + 1 in producer `tx.send` + 1 being encoded)
const STREAM_FRAME_RESERVE_COUNT: u64 = 4;

/// Inputs for streaming one shard range over a persistent `BidiWriteObject` RPC
pub(super) struct ShardStreamInput<'a> {
    pub(super) file: &'a ActiveFile,
    pub(super) range: Range<u64>,
    pub(super) object: Option<Whole>,
    pub(super) file_tree: Option<Whole>,
    pub(super) hash_alloc: Option<&'a HashAllocation>,
}

/// Signals a waiter when dropped so a shard producer never stalls if `send_stream` exits early
struct NotifyOnDrop {
    flag: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.flag.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }
}

/// Pre-computed slice metadata for one `StreamFrame` inside the reusable read buffer
struct FrameSlice {
    offset: u64,
    start: usize,
    end: usize,
    crc: Crc32c,
    finish: Option<Crc32c>,
}

impl Publication {
    pub(super) fn shard_stream_budget(file: &ActiveFile, size: u64) -> (u64, u64) {
        let buf_len = file.buffer_len(CHUNK.min(size));
        let frame_reserve = (STREAM_FRAME_RESERVE_COUNT * PAYLOAD as u64).min(size);
        (buf_len, frame_reserve)
    }

    pub(super) fn can_stream_shard(&self, file: &ActiveFile, size: u64) -> bool {
        let (buf_len, frame_reserve) = Self::shard_stream_budget(file, size);
        let limit = self
            .lane
            .as_ref()
            .and_then(|lane| lane.buffer_limit)
            .unwrap_or_else(|| self.uploader.inner.pool.total_units());
        BufferPool::units_for(buf_len) + BufferPool::units_for(frame_reserve) <= limit
    }

    /// Streams a whole shard range over one persistent `BidiWriteObject` RPC per attempt,
    /// resuming from `QueryWriteStatus` on transient errors, redirects, or auth refresh
    pub(super) async fn stream_grpc_shard(
        &mut self,
        write: &mut Write,
        input: ShardStreamInput<'_>,
    ) -> Result<(UploadOutcome, Crc32c, Option<Whole>, Option<Whole>)> {
        struct HashState {
            object: Option<Whole>,
            file: Option<Whole>,
            crc: Crc32c,
            hashed_up_to: u64,
        }

        enum Step {
            Send,
            Query,
        }

        let ShardStreamInput {
            file,
            range,
            object,
            file_tree,
            hash_alloc,
        } = input;
        let size = range.end - range.start;
        // acquire reusable read buffer + frame headroom atomically before Transport (`BufferPool -> Transport`)
        let cap = self.lane.as_ref().and_then(|l| l.buffers.as_ref());
        let (buf_len, frame_reserve) = Self::shard_stream_budget(file, size);
        let (buf, _frame_reservation) = self
            .uploader
            .inner
            .pool
            .acquire_with_reserve_capped(buf_len, frame_reserve, cap)
            .await?;
        let mut buffer = Some(buf);
        let mut hash_state = Some(HashState {
            object,
            file: file_tree,
            crc: Crc32c::default(),
            hashed_up_to: 0,
        });
        let mut step = Step::Send;
        let mut failures = 0u32;
        let mut floor = 0u64;
        let mut ambiguous = false;
        let mut retry_state = StreamRetryState::default();

        loop {
            if self.is_stopped() {
                if ambiguous {
                    break;
                }
                bail!("GCS shard interrupted");
            }
            let result = match step {
                Step::Query => {
                    let allow_complete =
                        hash_state.as_ref().is_some_and(|h| h.hashed_up_to == size);
                    match write.query_until(size, allow_complete).await {
                        Ok(progress) => Ok(StreamAttempt::Done(progress)),
                        Err(QueryError::Transient(error)) => Err(Error::Attempt(error)),
                        Err(QueryError::Refused(_)) if ambiguous => break,
                        Err(QueryError::Refused(error) | QueryError::Protocol(error)) => {
                            self.stop_plan();
                            return Err(error);
                        }
                    }
                }
                Step::Send => {
                    let Some(_slot) = self.grpc_slot().await? else {
                        if ambiguous {
                            break;
                        }
                        bail!("GCS shard interrupted");
                    };
                    let start = write.confirmed();
                    let state = hash_state.take().expect("hash state present");
                    ensure!(
                        start <= state.hashed_up_to,
                        "GCS confirmed offset past sent shard bytes"
                    );
                    let buf = buffer.take().expect("shard buffer present");
                    let (tx, rx) = mpsc::channel::<StreamFrame>(2);
                    let local_error = Arc::new(Notify::new());
                    let error_notify = local_error.clone();
                    let send_finished = Arc::new(AtomicBool::new(false));
                    let send_done = Arc::new(Notify::new());
                    let send_guard = NotifyOnDrop {
                        flag: send_finished.clone(),
                        notify: send_done.clone(),
                    };
                    let stop_ref = self.stop.as_deref();
                    let range_start = range.start;
                    let producer = async move {
                        let send_frame = |frame: StreamFrame| {
                            let tx = &tx;
                            let send_finished = &send_finished;
                            let send_done = &send_done;
                            async move {
                                if send_finished.load(Ordering::Acquire)
                                    || stop_ref.is_some_and(super::FailureSignal::is_stopped)
                                {
                                    return false;
                                }
                                let done_wait = send_done.notified();
                                tokio::pin!(done_wait);
                                if send_finished.load(Ordering::Acquire) {
                                    return false;
                                }
                                if let Some(stop) = stop_ref {
                                    tokio::select! {
                                        biased;
                                        () = done_wait => false,
                                        () = stop.wait_stopped() => false,
                                        res = tx.send(frame) => res.is_ok(),
                                    }
                                } else {
                                    tokio::select! {
                                        biased;
                                        () = done_wait => false,
                                        res = tx.send(frame) => res.is_ok(),
                                    }
                                }
                            }
                        };
                        let run = async {
                            let mut buf: PoolBuffer = buf;
                            let mut hash_state = state;
                            if start == size {
                                let _ = send_frame(StreamFrame {
                                    offset: size,
                                    content: Bytes::new(),
                                    crc: Crc32c::default(),
                                    finish: Some(hash_state.crc),
                                })
                                .await;
                                return Ok((buf, hash_state));
                            }
                            let mut pos = start;
                            while pos < size {
                                if send_finished.load(Ordering::Acquire)
                                    || stop_ref.is_some_and(super::FailureSignal::is_stopped)
                                {
                                    break;
                                }
                                // align reads down to CHUNK so O_DIRECT offsets stay valid after mid-shard resume
                                let chunk_start = pos - (pos % CHUNK);
                                let chunk_len = CHUNK.min(size - chunk_start);
                                let read_len = file.buffer_len(chunk_len) as usize;
                                let slice_start = (pos - chunk_start) as usize;
                                let last_chunk = chunk_start + chunk_len == size;
                                let reader = file.clone();
                                let step = tokio::task::spawn_blocking(move || {
                                    buf.set_len(read_len);
                                    reader.read_into(
                                        &mut buf,
                                        range_start + chunk_start,
                                        chunk_len,
                                    )?;
                                    let data = buf.as_slice();
                                    let mut frames = Vec::with_capacity(
                                        chunk_len.div_ceil(PAYLOAD as u64) as usize,
                                    );
                                    let mut newly_hashed = 0u64;
                                    if chunk_start + chunk_len > hash_state.hashed_up_to {
                                        let hash_from =
                                            (hash_state.hashed_up_to.saturating_sub(chunk_start))
                                                as usize;
                                        let fresh = &data[hash_from..];
                                        if let Some(tree) = &mut hash_state.object {
                                            tree.append(fresh, last_chunk);
                                        }
                                        if let Some(tree) = &mut hash_state.file {
                                            tree.append(fresh, last_chunk);
                                        }
                                        newly_hashed = fresh.len() as u64;
                                    }
                                    let mut cursor = slice_start;
                                    while cursor < data.len() {
                                        let end = (cursor + PAYLOAD).min(data.len());
                                        let frame_slice = &data[cursor..end];
                                        let frame_crc = Crc32c::of(frame_slice);
                                        let frame_offset = chunk_start + cursor as u64;
                                        let frame_end = chunk_start + end as u64;
                                        if frame_end > hash_state.hashed_up_to {
                                            let overlap = (hash_state
                                                .hashed_up_to
                                                .saturating_sub(frame_offset))
                                                as usize;
                                            if overlap == 0 {
                                                hash_state.crc = hash_state
                                                    .crc
                                                    .combine(frame_crc, frame_slice.len() as u64);
                                            } else {
                                                let fresh = &frame_slice[overlap..];
                                                hash_state.crc = hash_state
                                                    .crc
                                                    .combine(Crc32c::of(fresh), fresh.len() as u64);
                                            }
                                            hash_state.hashed_up_to = frame_end;
                                        }
                                        let is_final = frame_end == size;
                                        frames.push(FrameSlice {
                                            offset: frame_offset,
                                            start: cursor,
                                            end,
                                            crc: frame_crc,
                                            finish: is_final.then_some(hash_state.crc),
                                        });
                                        cursor = end;
                                    }
                                    Ok::<_, eyre::Report>((buf, hash_state, frames, newly_hashed))
                                })
                                .await;
                                let (next_buf, next_hash, frames, newly_hashed) = match step {
                                    Ok(Ok(ok)) => ok,
                                    Ok(Err(err)) => return Err(err),
                                    Err(err) => return Err(eyre!("shard read task failed: {err}")),
                                };
                                buf = next_buf;
                                hash_state = next_hash;
                                if newly_hashed > 0
                                    && let Some(alloc) = hash_alloc
                                {
                                    alloc.release_part(newly_hashed);
                                }
                                for meta in frames {
                                    let content = Bytes::copy_from_slice(
                                        &buf.as_slice()[meta.start..meta.end],
                                    );
                                    if !send_frame(StreamFrame {
                                        offset: meta.offset,
                                        content,
                                        crc: meta.crc,
                                        finish: meta.finish,
                                    })
                                    .await
                                    {
                                        return Ok((buf, hash_state));
                                    }
                                }
                                pos = chunk_start + chunk_len;
                            }
                            Ok((buf, hash_state))
                        }
                        .await;
                        if run.is_err() {
                            error_notify.notify_one();
                        }
                        run
                    };

                    let inner = &self.uploader.inner;
                    let _activity = ActiveGuard::enter(
                        &inner.active_parts,
                        self.activity.as_ref().map(|a| a.parts_pair()),
                    );
                    let sent = self.sent.clone();
                    let uploader = self.uploader.clone();
                    let stop = self.stop.clone();
                    let sent_finish = Arc::new(AtomicBool::new(false));
                    let send_fut = async {
                        let _guard = send_guard;
                        write
                            .send_stream(
                                size,
                                rx,
                                StreamControls {
                                    sent_finish: sent_finish.clone(),
                                    local_error,
                                    count: Arc::new(move |n| {
                                        sent.fetch_add(n, Ordering::Relaxed);
                                        uploader.inner.bytes_sent.fetch_add(n, Ordering::Relaxed);
                                    }),
                                    stop: stop.as_deref(),
                                },
                                &mut retry_state,
                            )
                            .await
                    };
                    let (produced, attempt) = tokio::join!(producer, send_fut);
                    drop(_activity);
                    drop(_slot);
                    let (returned_buf, returned_hash) = produced?;
                    buffer = Some(returned_buf);
                    hash_state = Some(returned_hash);
                    if sent_finish.load(Ordering::Acquire) {
                        ambiguous = true;
                    }
                    if matches!(attempt, Err(Error::Attempt(AttemptError::Fatal(_)))) {
                        self.stop_plan();
                    }
                    attempt
                }
            };

            match result {
                Ok(StreamAttempt::Interrupted) => {
                    if ambiguous {
                        break;
                    }
                    bail!("GCS shard interrupted");
                }
                Ok(StreamAttempt::Resume) => {
                    self.retries += 1;
                    step = Step::Query;
                    continue;
                }
                Ok(StreamAttempt::Done(Progress::Complete(obj))) => {
                    let state = hash_state.take().expect("hash state present");
                    ensure!(
                        state.hashed_up_to == size,
                        "GCS published an incomplete shard"
                    );
                    let outcome = self.grpc_receipt(*obj, size, state.crc)?;
                    return Ok((outcome, state.crc, state.object, state.file));
                }
                Ok(StreamAttempt::Done(Progress::Persisted(offset))) => {
                    let hashed = hash_state
                        .as_ref()
                        .expect("hash state present")
                        .hashed_up_to;
                    ensure!(
                        offset <= hashed,
                        "GCS confirmed offset past sent shard bytes"
                    );
                    self.confirm_up_to(offset);
                    let probed = matches!(step, Step::Query);
                    step = Step::Send;
                    if offset > floor {
                        floor = offset;
                        failures = 0;
                        continue;
                    }
                    if probed {
                        continue;
                    }
                }
                Ok(StreamAttempt::Done(Progress::Expired)) if ambiguous => break,
                Ok(StreamAttempt::Done(Progress::Expired)) => {
                    bail!("GCS upload session expired");
                }
                Err(Error::Conflict { .. }) if !ambiguous => {
                    return Err(eyre!("GCS temporary object already exists"));
                }
                Err(Error::Conflict { .. }) => break,
                Err(Error::QueryRefused(_)) if ambiguous => break,
                Err(Error::QueryRefused(e)) => {
                    self.stop_plan();
                    return Err(e);
                }
                Err(Error::Refused(reason)) => {
                    if failures >= self.uploader.config().retry.max_retries {
                        return Err(eyre!(reason)
                            .wrap_err(Deferred::Retry("GCS write retry limit reached")));
                    }
                }
                Err(Error::Attempt(AttemptError::Fatal(e))) => return Err(e),
                Err(Error::Attempt(AttemptError::Transient { .. })) => {
                    step = Step::Query;
                }
            }
            let retry = &self.uploader.config().retry;
            if failures >= retry.max_retries {
                break;
            }
            failures += 1;
            self.retries += 1;
            if !self.wait_for_retry(failures).await {
                if ambiguous {
                    break;
                }
                bail!("GCS shard interrupted");
            }
        }

        let state = hash_state.take().expect("hash state present");
        if ambiguous && state.hashed_up_to == size {
            let outcome = self.settle(size, state.crc).await?;
            return Ok((outcome, state.crc, state.object, state.file));
        }
        Err(Deferred::Retry("GCS shard upload could not be confirmed").into())
    }
}

impl Uploader {
    /// Checks bucket settings for temporary STANDARD objects over gRPC
    ///
    /// Returns false for a missing or unreadable bucket. This does not test the caller's
    /// object permissions
    ///
    /// Requires the `gcs-grpc` feature
    pub async fn gcs_staging_compatible(&self, bucket: &GcsBucketTarget) -> Result<bool> {
        let grpc = self
            .transport()
            .gcs(&Auth::from(bucket.auth()))
            .await
            .map_err(|e| e.into_report(1))?
            .grpc
            .ok_or_else(|| eyre!("select a GCS gRPC transport"))?;
        let Some(b) = retry(
            &self.config().retry,
            |_| {},
            |_| async {
                let _slot = self
                    .transport()
                    .request_permit()
                    .await
                    .map_err(AttemptError::Fatal)?;
                grpc.bucket(bucket.bucket()).await
            },
        )
        .await?
        else {
            return Ok(false);
        };
        Ok(b.storage_class == "STANDARD"
            && !b.default_event_based_hold
            && b.encryption.is_none()
            && b.retention_policy.is_none()
            && [
                b.object_retention,
                b.versioning,
                b.autoclass,
                b.hierarchical_namespace,
            ]
            .into_iter()
            .flatten()
            .all(|s| !s.enabled)
            && b.soft_delete_policy.and_then(|p| p.retention_duration)
                == Some(prost_types::Duration::default()))
    }

    /// Concatenates one to 32 listed generations in order over gRPC, retaining the sources
    ///
    /// The destination must be in the same bucket. The service checks the condition on publication
    ///
    /// Requires the `gcs-grpc` feature
    pub async fn compose_gcs(
        &self,
        target: &GcsObjectTarget,
        sources: &[GcsSnapshot],
        condition: WritePrecondition,
        metadata: ObjectMetadata,
    ) -> Result<UploadOutcome> {
        ensure!(
            (1..=32).contains(&sources.len()),
            "GCS compose requires one to 32 sources"
        );
        let bucket = &target.identity().bucket;
        let plan = Plan::new(
            self,
            &UploadTarget::gcs(target.clone(), GcsWritePolicy::Write(condition)),
        )?;
        let mut publication =
            Publication::new(self.clone(), plan, metadata, None, None, None).await?;
        let sources = sources
            .iter()
            .map(|source| {
                ensure!(
                    &source.identity().bucket == bucket,
                    "GCS compose requires a single bucket"
                );
                Ok((
                    source.identity().object.clone(),
                    super::GcsReceipt::new(
                        source.generation(),
                        source.stored_size(),
                        source.crc32c(),
                    )?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        publication.compose_sources(Sources::Listed(&sources)).await
    }
}

pub(super) enum Sources<'a> {
    Listed(&'a [(GcsKey, super::GcsReceipt)]),
    Staged(&'a super::journal::ShardRecord),
}

impl Publication {
    pub(super) async fn settle_compose(&self, size: u64, crc: Crc32c) -> UploadOutcome {
        self.settle(size, crc)
            .await
            .unwrap_or_else(|_| UploadOutcome::Unknown {
                reason: "GCS compose readback did not match the expected size and CRC32C".into(),
            })
    }

    pub(super) async fn compose_sources(&mut self, input: Sources<'_>) -> Result<UploadOutcome> {
        let client = self
            .endpoint
            .grpc
            .as_ref()
            .ok_or_else(|| eyre!("select a GCS gRPC transport"))?;
        let bucket = &self.plan.target.identity().bucket;
        let owned;
        let (sources, delete_sources) = match input {
            Sources::Listed(entries) => (entries, false),
            Sources::Staged(record) => {
                owned = record.sources(&self.plan.bucket())?;
                (owned.as_slice(), true)
            }
        };
        let mut size = 0;
        let mut crc = Crc32c::default();
        let mut source_objects = Vec::new();
        for (name, source) in sources {
            size += source.size();
            check_size(size)?;
            crc = crc.combine(source.crc32c(), source.size());
            let generation = source.generation().get() as i64;
            source_objects.push(SourceObject {
                name: name.to_string(),
                generation,
                object_preconditions: Some(ObjectPreconditions {
                    if_generation_match: Some(generation),
                }),
            });
        }
        let req = ComposeObjectRequest {
            destination: Some(self.grpc_object()),
            source_objects,
            if_generation_match: self.plan.condition().wire().map(|g| g as i64),
            object_checksums: Some(ObjectChecksums {
                crc32c: Some(crc.value()),
            }),
            delete_source_objects: Some(delete_sources),
        };
        let retry = &self.uploader.config().retry;
        let mut failures = 0;
        loop {
            let result = {
                let _slot = self.uploader.transport().request_permit().await?;
                if self.is_stopped() {
                    return Err(Deferred::Interrupted.into());
                }
                client.compose(bucket, req.clone()).await
            };
            match result {
                Ok(obj) => match self.grpc_receipt(obj, size, crc) {
                    Ok(outcome) => return Ok(outcome),
                    Err(e) if !delete_sources => return Err(e),
                    Err(_) => return Ok(self.settle_compose(size, crc).await),
                },
                Err(Error::Refused(reason)) => {
                    if failures >= retry.max_retries {
                        return Err(eyre!(reason)
                            .wrap_err(Deferred::Retry("GCS compose retry limit reached")));
                    }
                    failures += 1;
                    self.retries += 1;
                    tokio::time::sleep(retry.delay(failures, None)).await;
                }
                Err(Error::Attempt(AttemptError::Transient { .. })) => {
                    return Ok(self.settle_compose(size, crc).await);
                }
                Err(Error::QueryRefused(e) | Error::Attempt(AttemptError::Fatal(e))) => {
                    return Err(e);
                }
                Err(Error::Conflict {
                    definite_destination: true,
                }) => return Ok(UploadOutcome::Conflict),
                Err(Error::Conflict {
                    definite_destination: false,
                }) => {
                    for (name, s) in sources {
                        let src = self.plan.bucket().object(name.clone());
                        super::head(&self.uploader, &src, Some(s.generation()))
                            .await?
                            .into_found()?
                            .receipt()?
                            .verify(s.size(), s.crc32c())?;
                    }
                    return Ok(UploadOutcome::Conflict);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gcs::GcsTransportMode;
    use crate::gcs_auth::{BearerAuth, GcsAuth, GcsTokenProvider};
    use crate::source::BearerToken;
    use crate::upload::{self, StateDir, UploadConfig};
    use crate::{Transport, TransportConfig};
    use tokio::net::TcpListener;
    use tokio::time::{Duration, timeout};

    async fn publication(listener: &TcpListener) -> Result<(Publication, GcsBucketTarget)> {
        let provider = GcsTokenProvider::static_token(BearerToken::parse("test")?);
        let cfg = TransportConfig {
            connections: 1.try_into()?,
            gcs_transport: GcsTransportMode::Grpc,
            ..Default::default()
        };
        let transport = Transport::with_gcs_write_emulator(cfg, listener.local_addr()?, &provider)?;
        let bucket = GcsBucketTarget::new(
            "bucket".parse()?,
            GcsAuth::Bearer(BearerAuth::Provider(provider)),
        );
        let dir = tempfile::tempdir()?;
        let uploader = Uploader::with_transport(
            transport,
            UploadConfig::new(StateDir::new(dir.path())?),
            upload::silent(),
        );
        let target = UploadTarget::gcs(
            bucket.object("key".parse()?),
            GcsWritePolicy::Write(WritePrecondition::IfAbsent),
        );
        let stop = Arc::new(super::super::FailureSignal::new());
        let p = Publication::new(
            uploader.clone(),
            Plan::new(&uploader, &target)?,
            ObjectMetadata::new(),
            None,
            None,
            Some(stop),
        )
        .await?;
        Ok((p, bucket))
    }

    #[tokio::test]
    async fn fatal_rpc_stops_siblings_before_session_cleanup() -> Result<()> {
        use hyper::server::conn::http2;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use std::convert::Infallible;
        use tonic::{Status, body::Body};

        for resumable in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let (mut p, _) = publication(&listener).await?;
            let client = p.endpoint.grpc.clone().unwrap();
            tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let service = service_fn(|_| async {
                    Ok::<_, Infallible>(Status::permission_denied("denied").into_http::<Body>())
                });
                let _ = http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
            let start = p.begin_grpc(&client, Some(0), resumable).await;
            let error = match start {
                Err(e) if resumable => e,
                Ok(Initiation::Open(mut w)) if !resumable => {
                    let window = Window {
                        data: Default::default(),
                        first: 0,
                        finish: Some(Crc32c::default()),
                    };
                    p.push_grpc(&mut w, window)
                        .await
                        .err()
                        .expect("write denied")
                }
                _ => panic!("unexpected initiation result"),
            };
            assert!(error.to_string().contains("PermissionDenied"));
            assert!(p.is_stopped(), "resumable={resumable}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn stop_interrupts_a_write_waiting_for_a_data_slot() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (mut p, _) = publication(&listener).await?;
        let client = p.endpoint.grpc.clone().unwrap();
        let Initiation::Open(mut write) = p.begin_grpc(&client, Some(0), false).await? else {
            panic!("expected a single write");
        };
        let _slot = p.uploader.transport().request_permit().await?;
        let stop = p.stop.clone().unwrap();
        let window = Window {
            data: Default::default(),
            first: 0,
            finish: Some(Crc32c::default()),
        };
        let push = p.push_grpc(&mut write, window);
        tokio::pin!(push);
        assert!(futures::poll!(&mut push).is_pending());
        stop.stop_only();
        assert!(matches!(
            timeout(Duration::from_secs(1), push).await??,
            PushStep::Interrupted
        ));
        assert!(futures::poll!(Box::pin(listener.accept())).is_pending());
        Ok(())
    }

    #[tokio::test]
    async fn queued_policy_and_start_respect_request_slots_and_stop() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (mut p, bucket) = publication(&listener).await?;
        let uploader = p.uploader.clone();
        let _slot = uploader.transport().request_permit().await?;
        let stop = p.stop.clone().unwrap();
        let client = p.endpoint.grpc.clone().unwrap();
        let policy = uploader.gcs_staging_compatible(&bucket);
        let start = p.begin_grpc(&client, None, true);
        tokio::pin!(policy, start);
        tokio::select! {
            _ = &mut policy => panic!("policy bypassed budget"),
            _ = &mut start => panic!("start bypassed budget"),
            _ = listener.accept() => panic!("RPC bypassed budget"),
            () = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
        stop.stop_only();
        assert!(matches!(
            timeout(Duration::from_secs(1), start).await??,
            Initiation::Interrupted
        ));
        Ok(())
    }

    #[tokio::test]
    async fn stop_cancels_redirect_retry_before_second_rpc() -> Result<()> {
        use crate::gcs::grpc::wire::status::{BidiWriteObjectRedirectedError, Status as RpcStatus};
        use hyper::server::conn::http2;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use prost::Message;
        use std::convert::Infallible;
        use std::sync::atomic::AtomicUsize;
        use tonic::{Code, Status, body::Body};

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (mut p, _) = publication(&listener).await?;
        let stop = p.stop.clone().unwrap();
        let client = p.endpoint.grpc.clone().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let trigger = stop.clone();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let service = service_fn(move |_| {
                let seen = seen.clone();
                let trigger = trigger.clone();
                async move {
                    seen.fetch_add(1, Ordering::SeqCst);
                    trigger.stop_only();
                    let detail = BidiWriteObjectRedirectedError {
                        routing_token: Some("tok".into()),
                        ..Default::default()
                    };
                    let rich = RpcStatus {
                        code: Code::Aborted as i32,
                        details: vec![prost_types::Any {
                            type_url:
                                "type.googleapis.com/google.storage.v2.BidiWriteObjectRedirectedError"
                                    .into(),
                            value: detail.encode_to_vec(),
                        }],
                    };
                    let status = Status::with_details(
                        Code::Aborted,
                        "redirect",
                        rich.encode_to_vec().into(),
                    );
                    Ok::<_, Infallible>(status.into_http::<Body>())
                }
            });
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(socket), service)
                .await;
        });

        let Initiation::Open(mut write) = p.begin_grpc(&client, Some(0), false).await? else {
            panic!("expected single write");
        };
        let window = Window {
            data: Default::default(),
            first: 0,
            finish: Some(Crc32c::default()),
        };
        assert!(matches!(
            p.push_grpc(&mut write, window).await?,
            PushStep::Interrupted
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(p.retries, 0);
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn stop_during_ambiguous_final_retry_settles_instead_of_interrupting() -> Result<()> {
        use crate::gcs::grpc::wire::storage::{StartResumableWriteRequest, UploadId};
        use hyper::server::conn::http2;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use std::convert::Infallible;
        use std::sync::Mutex;
        use tonic::server::{Grpc, UnaryService};
        use tonic::{Request, Response, Status, body::Body};
        use tonic_prost::ProstCodec;

        struct StartSvc;
        impl UnaryService<StartResumableWriteRequest> for StartSvc {
            type Response = UploadId;
            type Future = std::future::Ready<std::result::Result<Response<UploadId>, Status>>;
            fn call(&mut self, _: Request<StartResumableWriteRequest>) -> Self::Future {
                std::future::ready(Ok(Response::new(UploadId {
                    upload_id: "id".into(),
                })))
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (mut p, _) = publication(&listener).await?;
        let stop = p.stop.clone().unwrap();
        let client = p.endpoint.grpc.clone().unwrap();
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let log = calls.clone();
        let trigger = stop.clone();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let log = log.clone();
                let trigger = trigger.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: http::Request<hyper::body::Incoming>| {
                        let log = log.clone();
                        let trigger = trigger.clone();
                        async move {
                            let method = req
                                .uri()
                                .path()
                                .strip_prefix("/google.storage.v2.Storage/")
                                .unwrap()
                                .to_owned();
                            log.lock().unwrap().push(method.clone());
                            let response = match method.as_str() {
                                "StartResumableWrite" => {
                                    Grpc::new(
                                        ProstCodec::<UploadId, StartResumableWriteRequest>::default(
                                        ),
                                    )
                                    .unary(StartSvc, req)
                                    .await
                                }
                                "BidiWriteObject" => {
                                    trigger.stop_only();
                                    Status::unavailable("lost final reply").into_http::<Body>()
                                }
                                "GetObject" => Status::not_found("unconfirmed").into_http::<Body>(),
                                other => panic!("unexpected method {other}"),
                            };
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });

        let Initiation::Open(mut write) = p.begin_grpc(&client, Some(0), true).await? else {
            panic!("expected resumable write");
        };
        let window = Window {
            data: Default::default(),
            first: 0,
            finish: Some(Crc32c::default()),
        };
        let step = p.push_grpc(&mut write, window).await?;
        assert!(matches!(
            step,
            PushStep::Done(UploadOutcome::Unknown { .. })
        ));
        assert_eq!(
            *calls.lock().unwrap(),
            vec!["StartResumableWrite", "BidiWriteObject", "GetObject"]
        );
        server.abort();
        Ok(())
    }
}

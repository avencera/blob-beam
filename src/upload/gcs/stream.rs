//! Ordered resumable writes with one replay window

use bytes::Bytes;
use eyre::{Result, bail, ensure, eyre};
use http::StatusCode;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

use super::{
    CHUNK, Confirmation, Crc32c, GcsWritePolicy, ObjectReply, Origin, Plan, PreparedKind,
    Publication, RedactedUrl, UploadMethod, UploadOutcome, UploadWriter, Uploader, WriteBody,
    WriteMethod, WriteRequest, WriterJob, encode_query_component, parse_decimal, resource,
};
use crate::retry::{AttemptError, GaveUp, is_retryable_status, retry};
use crate::types::Blake3Hex;
use crate::upload::digest::{PartHash, PartTree};
use crate::upload::file::ActiveFile;
use crate::upload::growing::Growth;
use crate::upload::scheduler::{FailureSignal, LargeLane, SessionOutput};
use crate::upload::session::{GrowingInit, SessionInit, SessionRun, WriterMsg};
use crate::upload::streaming::WriterLink;
use crate::upload::{RangeChecksum, StreamDigest};

// the capability must never enter diagnostics, even if a server puts it in the path
struct SessionUrl(RedactedUrl);
impl SessionUrl {
    fn parse(origin: &str, raw: &str) -> Result<Self> {
        let invalid = || eyre!("invalid GCS resumable session location");
        let url = url::Url::parse(raw).map_err(|_| invalid())?;
        if url.origin().ascii_serialization() != origin
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(invalid());
        }
        Ok(Self(RedactedUrl::from_url(url).map_err(|_| invalid())?))
    }
}
impl std::fmt::Debug for SessionUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionUrl(<redacted>)")
    }
}

pub(super) enum Initiation<T> {
    Open(T),
    Conflict,
    Interrupted,
}

pub(super) enum PushStep {
    Continue,
    Done(UploadOutcome),
    Interrupted,
}

enum Step {
    Data(u64),
    Status,
}

fn acknowledged(range: Option<&str>) -> Result<u64> {
    match range {
        None => Ok(0),
        Some(value) => value
            .strip_prefix("bytes=0-")
            .and_then(parse_decimal)
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| eyre!("invalid GCS acknowledged range")),
    }
}

impl Publication {
    async fn start(&mut self) -> Result<Initiation<SessionUrl>> {
        let id = self.plan.target.identity();
        let condition = self
            .plan
            .condition()
            .wire()
            .map_or(String::new(), |g| format!("&ifGenerationMatch={g}"));
        let url = RedactedUrl::parse(&format!(
            "{}/upload/storage/v1/b/{}/o?uploadType=resumable&name={}{}",
            self.endpoint.origin,
            id.bucket,
            encode_query_component(id.object.as_str()),
            condition
        ))?;
        let body = Bytes::from(serde_json::to_vec(&self.destination())?);
        let reply = loop {
            let mut request = WriteRequest::new(
                WriteMethod::Post,
                &url,
                &self.endpoint.auth,
                WriteBody::unsigned(body.clone()),
            );
            request
                .headers
                .insert("content-type", "application/json".parse()?);
            match self.send(request).await {
                Ok(None) => return Ok(Initiation::Interrupted),
                Ok(Some((reply, _permit)))
                    if reply.status == StatusCode::PRECONDITION_FAILED
                        && self.plan.condition().wire().is_some() =>
                {
                    return Ok(Initiation::Conflict);
                }
                Ok(Some((reply, permit)))
                    if !is_retryable_status(reply.status) && !reply.has_transient_token_error() =>
                {
                    if !reply.status.is_success() {
                        self.stop_plan();
                    }
                    drop(permit);
                    break reply;
                }
                Ok(Some((_, permit))) => {
                    drop(permit);
                    if !self.backoff().await? {
                        return Ok(Initiation::Interrupted);
                    }
                }
                Err(AttemptError::Fatal(e)) => return Err(e),
                Err(AttemptError::Transient { .. }) => {
                    if !self.backoff().await? {
                        return Ok(Initiation::Interrupted);
                    }
                }
            }
        };
        ensure!(
            reply.status.is_success(),
            "GCS resumable initiation returned {}",
            reply.status
        );
        SessionUrl::parse(
            &self.endpoint.origin,
            reply
                .header("location")
                .ok_or_else(|| eyre!("GCS omitted the session location"))?,
        )
        .map(Initiation::Open)
    }

    async fn cancel(&self, url: &SessionUrl) -> Result<()> {
        retry(
            &self.uploader.config().retry,
            |_| {},
            |_| async {
                let req = WriteRequest::new(
                    WriteMethod::Delete,
                    &url.0,
                    &self.endpoint.auth,
                    WriteBody::empty(),
                );
                let reply = self.send_unstoppable(req).await?;
                if reply.status.is_success() || matches!(reply.status.as_u16(), 404 | 410 | 499) {
                    Ok(())
                } else if reply.has_transient_token_error() {
                    Err(reply.into_error("GCS session cancel"))
                } else if is_retryable_status(reply.status) {
                    Err(AttemptError::transient(format!(
                        "GCS session cancellation returned {}",
                        reply.status
                    )))
                } else {
                    Err(AttemptError::fatal(eyre!(
                        "GCS session cancellation failed"
                    )))
                }
            },
        )
        .await
        .map_err(GaveUp::into_report)
    }

    async fn chunk(
        &mut self,
        url: &SessionUrl,
        bytes: Bytes,
        first: u64,
        final_crc: Option<Crc32c>,
    ) -> Result<PushStep> {
        let end = first + bytes.len() as u64;
        let total = if final_crc.is_some() {
            end.to_string()
        } else {
            "*".into()
        };
        let mut step = Step::Data(first);
        let mut floor = first;
        let mut ambiguous = false;
        let mut failures = 0;
        loop {
            let (range, body) = match step {
                Step::Data(offset) => (
                    format!("bytes {offset}-{}/{total}", end - 1),
                    bytes.slice((offset - first) as usize..),
                ),
                Step::Status => (format!("bytes */{total}"), Bytes::new()),
            };
            let mut req = WriteRequest::new(
                WriteMethod::Put,
                &url.0,
                &self.endpoint.auth,
                WriteBody::unsigned(body),
            );
            req.headers.insert("content-range", range.parse()?);
            if let (Some(crc), Step::Data(_)) = (final_crc, &step) {
                req.headers
                    .insert("x-goog-hash", format!("crc32c={crc}").parse()?);
            }
            let reply = match self.send(req).await {
                Ok(None) => return Ok(PushStep::Interrupted),
                Ok(Some((r, permit))) if r.has_transient_token_error() => {
                    drop(permit);
                    None
                }
                Ok(Some((r, permit))) if !is_retryable_status(r.status) => Some((r, permit)),
                Err(AttemptError::Fatal(_)) => bail!("GCS session request failed"),
                _ => {
                    ambiguous = true;
                    step = Step::Status;
                    None
                }
            };
            match reply {
                Some((r, permit)) if r.status == StatusCode::PERMANENT_REDIRECT => {
                    drop(permit);
                    let next = acknowledged(r.header("range"))?;
                    ensure!(
                        (floor..=end).contains(&next),
                        "GCS acknowledged an offset outside the replay window"
                    );
                    self.confirm_up_to(next);
                    if next == end && final_crc.is_none() {
                        return Ok(PushStep::Continue);
                    }
                    let progress = next > floor;
                    let probed = matches!(step, Step::Status);
                    if progress {
                        failures = 0;
                    }
                    floor = next;
                    step = if next == end {
                        Step::Status
                    } else {
                        Step::Data(next)
                    };
                    // the lost request already paid for the probe and its replay
                    if next < end && (probed || progress) {
                        continue;
                    }
                }
                Some((r, permit)) if matches!(r.status, StatusCode::OK | StatusCode::CREATED) => {
                    drop(permit);
                    let crc =
                        final_crc.ok_or_else(|| eyre!("GCS published an incomplete stream"))?;
                    let receipt = resource(&r.body, &self.plan.target, None)?
                        .receipt()?
                        .verify(end, crc)?;
                    self.confirm_up_to(end);
                    return Ok(PushStep::Done(UploadOutcome::GcsUploaded {
                        receipt,
                        confirmed_by: Confirmation::Reply,
                    }));
                }
                Some((r, permit))
                    if matches!(r.status, StatusCode::NOT_FOUND | StatusCode::GONE) =>
                {
                    if let Some(crc) = final_crc {
                        drop(permit);
                        return self.settle(end, crc).await.map(PushStep::Done);
                    }
                    self.stop_plan();
                    bail!("GCS resumable session expired before the final chunk")
                }
                Some((r, permit))
                    if r.status == StatusCode::PRECONDITION_FAILED
                        && self.plan.condition().wire().is_some() =>
                {
                    if ambiguous && let Some(crc) = final_crc {
                        drop(permit);
                        return self.settle(end, crc).await.map(PushStep::Done);
                    }
                    return Ok(PushStep::Done(UploadOutcome::Conflict));
                }
                Some((r, _permit)) => {
                    self.stop_plan();
                    bail!("GCS resumable PUT returned {}", r.status);
                }
                None => {}
            }
            let retry = &self.uploader.config().retry;
            if failures >= retry.max_retries {
                if ambiguous && let Some(crc) = final_crc {
                    return self.settle(end, crc).await.map(PushStep::Done);
                }
                self.stop_plan();
                bail!("GCS resumable retry limit reached")
            }
            failures += 1;
            self.retries += 1;
            if !self.wait_for_retry(failures).await {
                return Ok(PushStep::Interrupted);
            }
        }
    }
}

/// An incremental object hash and optional file-relative subtree hashes
struct Hashes {
    crc: Crc32c,
    len: u64,
    digest: Option<Box<blake3::Hasher>>,
    whole: Option<Whole>,
}
pub(super) struct Whole {
    tree: PartTree,
    offset: u64,
    current: blake3::Hasher,
    pub(super) hashes: Vec<(u64, PartHash)>,
}
impl Whole {
    pub(super) fn new(tree: PartTree, offset: u64) -> Self {
        Self {
            current: tree.part_hasher(offset / tree.part_size()),
            tree,
            offset,
            hashes: Vec::new(),
        }
    }
    pub(super) fn append(&mut self, mut data: &[u8], last: bool) {
        let size = self.tree.part_size();
        loop {
            let index = self.offset / size;
            let len = (size - self.offset % size).min(data.len() as u64);
            let (head, rest) = data.split_at(len as usize);
            self.current.update_rayon(head);
            self.offset += len;
            if self.offset.is_multiple_of(size) || last && rest.is_empty() {
                self.hashes.push((index, self.tree.close(&self.current)));
                self.current = self.tree.part_hasher(index + 1);
            }
            if rest.is_empty() {
                break;
            }
            data = rest;
        }
    }
}
impl Hashes {
    fn new(report: bool, whole: Option<Whole>) -> Self {
        Self {
            crc: Crc32c::of(&[]),
            len: 0,
            digest: report.then(|| Box::new(blake3::Hasher::new())),
            whole,
        }
    }
    fn update(&mut self, bytes: &[u8], last: bool) {
        self.crc = self.crc.combine(Crc32c::of(bytes), bytes.len() as u64);
        self.len += bytes.len() as u64;
        if let Some(h) = &mut self.digest {
            h.update_rayon(bytes);
        }
        if let Some(whole) = &mut self.whole {
            whole.append(bytes, last);
        }
    }
    fn digest(&self) -> Option<Blake3Hex> {
        self.digest
            .as_ref()
            .map(|h| Blake3Hex::from_bytes(*h.finalize().as_bytes()))
    }
}

enum Route {
    Lookahead,
    Single,
    Resumable(SessionUrl),
    #[cfg(feature = "gcs-grpc")]
    Grpc(Box<crate::gcs::grpc::write::Write>),
    Rejected,
}

struct Stream {
    publish: Publication,
    route: Route,
    hashes: Hashes,
}
impl Stream {
    fn new(publish: Publication, report: bool, whole: Option<Whole>) -> Self {
        let digest = report || publish.uploader.config().gcs_sidecars.is_some();
        Self {
            publish,
            route: Route::Lookahead,
            hashes: Hashes::new(digest, whole),
        }
    }
    async fn abort(&mut self, error: eyre::Report) -> eyre::Report {
        // stop sibling jobs before waiting for remote cleanup
        self.publish.stop_plan();
        #[cfg(feature = "gcs-grpc")]
        if let Route::Grpc(write) = &self.route
            && self.publish.cancel_grpc(write).await.is_err()
        {
            return eyre!("{error:#}, GCS session cancellation failed");
        }
        if let Route::Resumable(url) = &self.route
            && self.publish.cancel(url).await.is_err()
        {
            return eyre!("{error:#}, GCS session cancellation failed");
        }
        error
    }
    async fn interrupt(&self) -> SessionRun {
        #[cfg(feature = "gcs-grpc")]
        if let Route::Grpc(write) = &self.route {
            let _ = self.publish.cancel_grpc(write).await;
        }
        // the job that stopped the plan still owns its first error
        if let Route::Resumable(url) = &self.route {
            let _ = self.publish.cancel(url).await;
        }
        SessionRun::Interrupted
    }
    async fn hash(&mut self, bytes: Bytes, last: bool) -> Result<Bytes> {
        let mut hashes = std::mem::replace(&mut self.hashes, Hashes::new(false, None));
        let (hashes, bytes) = tokio::task::spawn_blocking(move || {
            hashes.update(&bytes, last);
            (hashes, bytes)
        })
        .await?;
        self.hashes = hashes;
        Ok(bytes)
    }
    fn method(&self) -> UploadMethod {
        match self.route {
            Route::Resumable(_) | Route::Rejected => UploadMethod::Resumable { chunk_size: CHUNK },
            #[cfg(feature = "gcs-grpc")]
            Route::Grpc(ref write) if write.resumable() => {
                UploadMethod::Resumable { chunk_size: CHUNK }
            }
            #[cfg(feature = "gcs-grpc")]
            Route::Grpc(_) => UploadMethod::Single,
            Route::Single => UploadMethod::Single,
            Route::Lookahead => unreachable!("no request yet"),
        }
    }
    async fn push(&mut self, mut bytes: Bytes, last: bool, origin: Origin<'_>) -> Result<PushStep> {
        #[cfg(feature = "gcs-grpc")]
        if matches!(self.route, Route::Lookahead)
            && let Some(client) = self.publish.endpoint.grpc.clone()
        {
            let single = last && bytes.len() as u64 <= self.publish.plan.single;
            let size = match origin {
                Origin::File(file) => Some(file.source().len()),
                _ if last => Some(bytes.len() as u64),
                _ => None,
            };
            self.route = match self.publish.begin_grpc(&client, size, !single).await? {
                Initiation::Open(write) => Route::Grpc(Box::new(write)),
                Initiation::Conflict => {
                    self.route = Route::Rejected;
                    return Ok(PushStep::Done(UploadOutcome::Conflict));
                }
                Initiation::Interrupted => return Ok(PushStep::Interrupted),
            };
        }
        #[cfg(feature = "gcs-grpc")]
        if matches!(self.route, Route::Grpc(_)) {
            if self.publish.is_stopped() {
                return Ok(PushStep::Interrupted);
            }
            let first = self.hashes.len;
            let data = self.hash(bytes, last).await?;
            if last {
                origin.before_publish()?;
            }
            let Route::Grpc(write) = &mut self.route else {
                unreachable!()
            };
            return self
                .publish
                .push_grpc(
                    write,
                    crate::gcs::grpc::write::Window {
                        data,
                        first,
                        finish: last.then_some(self.hashes.crc),
                    },
                )
                .await;
        }
        if matches!(self.route, Route::Lookahead) {
            if last && bytes.len() as u64 <= self.publish.plan.single {
                self.route = Route::Single;
                let bytes = self.hash(bytes, true).await?;
                origin.before_publish()?;
                return Ok(match self.publish.put(bytes, self.hashes.crc).await? {
                    Some(outcome) => PushStep::Done(outcome),
                    None => PushStep::Interrupted,
                });
            }
            self.route = match self.publish.start().await? {
                Initiation::Open(url) => Route::Resumable(url),
                Initiation::Conflict => {
                    self.route = Route::Rejected;
                    return Ok(PushStep::Done(UploadOutcome::Conflict));
                }
                Initiation::Interrupted => return Ok(PushStep::Interrupted),
            };
            // cancel an in-flight session instead of hashing or sending data after a sibling fails
            if self.publish.is_stopped() {
                return Ok(PushStep::Interrupted);
            }
        }
        while !bytes.is_empty() {
            if self.publish.is_stopped() {
                return Ok(PushStep::Interrupted);
            }
            let chunk = bytes.split_to(bytes.len().min(CHUNK as usize));
            let final_chunk = last && bytes.is_empty();
            let first = self.hashes.len;
            let body = self.hash(chunk, final_chunk).await?;
            if final_chunk {
                origin.before_publish()?;
            }
            let Route::Resumable(url) = &self.route else {
                unreachable!("single and rejected writes are terminal")
            };
            match self
                .publish
                .chunk(url, body, first, final_chunk.then_some(self.hashes.crc))
                .await?
            {
                PushStep::Continue => {}
                terminal => return Ok(terminal),
            }
        }
        ensure!(!last, "GCS omitted the final receipt");
        Ok(PushStep::Continue)
    }
}

pub(in crate::upload) fn writer(uploader: &Uploader, job: WriterJob) -> Result<UploadWriter> {
    let plan = Plan::new(uploader, &job.target)?;
    let layout = plan.stream(uploader, job.part_size)?;
    let link = Arc::new(WriterLink::new());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (done_tx, done) = oneshot::channel();
    let writer = UploadWriter::new(
        layout,
        uploader.inner.pool.clone(),
        1,
        link.clone(),
        tx,
        done,
    );
    let uploader = uploader.clone();
    tokio::runtime::Handle::try_current()?.spawn(async move {
        let run = async {
            let publish = Publication::new(uploader, plan, job.metadata, None, None, None).await?;
            let mut stream = Stream::new(publish, job.digest == StreamDigest::Report, None);
            let result = async {
                loop {
                    let (bytes, _slot, last) = match rx.recv().await {
                        Some(WriterMsg::Part { buffer, slot }) => {
                            (buffer.freeze(), Some(slot), false)
                        }
                        Some(WriterMsg::Finish { tail, len }) => {
                            let (bytes, slot) = tail.map_or((Bytes::new(), None), |(buf, slot)| {
                                (buf.freeze(), Some(slot))
                            });
                            ensure!(
                                len == stream.hashes.len + bytes.len() as u64,
                                "stream length changed"
                            );
                            (bytes, slot, true)
                        }
                        Some(WriterMsg::Fail(error)) => return Err(error),
                        None => bail!("writer dropped before finish"),
                    };
                    let total = if last {
                        stream.hashes.len + bytes.len() as u64
                    } else {
                        0
                    };
                    match stream.push(bytes, last, Origin::Writer).await? {
                        PushStep::Done(outcome) => {
                            if !last {
                                link.fail(&eyre!("GCS write condition failed"));
                            }
                            return stream.publish.report(
                                outcome,
                                stream.method(),
                                total,
                                stream.hashes.digest(),
                                Origin::Writer,
                            );
                        }
                        PushStep::Continue => {}
                        PushStep::Interrupted => unreachable!("writer has no plan stop signal"),
                    }
                }
            }
            .await;
            match result {
                Err(e) => Err(stream.abort(e).await),
                ok => ok,
            }
        }
        .await;
        if let Err(e) = &run {
            link.fail(e);
        }
        let _ = done_tx.send(run);
    });
    Ok(writer)
}

pub(in crate::upload) async fn growing(
    init: GrowingInit,
    lane: Option<Arc<LargeLane>>,
    signal: Arc<FailureSignal>,
) -> Result<SessionRun> {
    if signal.is_stopped() {
        return Ok(SessionRun::Interrupted);
    }
    let PreparedKind::Gcs(plan) = init.prepared.kind else {
        unreachable!()
    };
    let job = init.prepared.job;
    let layout = init.prepared.layout;
    let publish = Publication::new(
        init.uploader,
        plan,
        job.metadata,
        lane,
        init.activity,
        Some(signal.clone()),
    )
    .await?;
    let mut stream = Stream::new(publish, job.digest == StreamDigest::Report, None);
    let (mut growth, origin) = Growth::new(&job.source, layout.max_len());
    let result = async {
        growth.observe()?;
        loop {
            let first = stream.hashes.len;
            while growth.final_len().is_none() && growth.committed() - first <= layout.part_size() {
                tokio::select! {
                    biased;
                    () = signal.wait_stopped() => return Ok(stream.interrupt().await),
                    result = growth.changed() => result?,
                }
            }
            if signal.is_stopped() {
                return Ok(stream.interrupt().await);
            }
            let len = (growth.committed() - first).min(layout.part_size());
            let last = growth.final_len() == Some(first + len);
            let cap = stream
                .publish
                .lane
                .as_ref()
                .and_then(|l| l.buffers.as_ref());
            let mut buffer = stream
                .publish
                .uploader
                .inner
                .pool
                .acquire_capped(len, cap)
                .await?;
            let reader = origin.clone();
            let bytes = tokio::task::spawn_blocking(move || {
                reader.read_into(&mut buffer, first, len)?;
                Ok::<_, eyre::Report>(buffer.freeze())
            })
            .await??;
            growth.observe()?;

            if signal.is_stopped() {
                return Ok(stream.interrupt().await);
            }
            match stream.push(bytes, last, Origin::Growing(&origin)).await? {
                PushStep::Done(outcome) => {
                    let report = stream.publish.report(
                        outcome,
                        stream.method(),
                        growth.final_len().unwrap_or(0),
                        stream.hashes.digest(),
                        Origin::Growing(&origin),
                    )?;
                    return Ok(SessionRun::Finished(Box::new(SessionOutput {
                        report,
                        file_hashes: None,
                    })));
                }
                PushStep::Interrupted => return Ok(stream.interrupt().await),
                PushStep::Continue => {}
            }
        }
    }
    .await;
    if stream.publish.uploader.config().drop_page_cache {
        origin.drop_cache();
    }
    match result {
        Err(error) => Err(stream.abort(error).await),
        ok => ok,
    }
}

pub(super) async fn read(
    publish: &Publication,
    file: &ActiveFile,
    offset: u64,
    len: u64,
) -> Result<Bytes> {
    let cap = publish.lane.as_ref().and_then(|l| l.buffers.as_ref());
    let mut buffer = publish
        .uploader
        .inner
        .pool
        .acquire_capped(file.buffer_len(len), cap)
        .await?;
    let reader = file.clone();
    tokio::task::spawn_blocking(move || {
        reader.read_into(&mut buffer, offset, len)?;
        Ok(buffer.freeze())
    })
    .await?
}

// the checksum comparison must also produce any file-relative hashes a skipped range owes
pub(super) async fn compare_multipart(
    init: &SessionInit,
    publish: &mut Publication,
    file: &ActiveFile,
    window: u64,
    receipt: super::GcsReceipt,
) -> Result<Option<SessionOutput>> {
    let report =
        init.prepared.job.digest.is_report() || publish.uploader.config().gcs_sidecars.is_some();
    let whole = init
        .whole_tree
        .map(|tree| Whole::new(tree, file.source().offset()));
    let mut hashes = Hashes::new(report, whole);
    let crc = if let Some(prior) = init.hashed_ahead.filter(|_| init.whole_tree.is_none()) {
        let RangeChecksum::Castagnoli(crc) = prior.crc else {
            bail!("missing precomputed GCS CRC32C")
        };
        crc
    } else {
        let len = file.source().len();
        while hashes.len < len {
            ensure!(!publish.is_stopped(), "GCS comparison stopped");
            let offset = hashes.len;
            let size = window.min(len - offset);
            let bytes = read(publish, file, offset, size).await?;
            hashes = tokio::task::spawn_blocking(move || {
                hashes.update(&bytes, offset + size == len);
                hashes
            })
            .await?;
        }
        hashes.crc
    };
    file.source().check_unchanged()?;
    if crc != receipt.crc32c() {
        return Ok(None);
    }
    let digest = init
        .hashed_ahead
        .map(|d| d.blake3)
        .or_else(|| hashes.digest());
    let report = publish.report(
        UploadOutcome::GcsSkipped { receipt },
        init.prepared.method,
        file.source().len(),
        digest,
        Origin::File(file),
    )?;
    Ok(Some(SessionOutput {
        report,
        file_hashes: hashes.whole.map(|w| w.hashes),
    }))
}

pub(in crate::upload) async fn file(
    init: SessionInit,
    lane: Option<Arc<LargeLane>>,
    signal: Arc<FailureSignal>,
) -> Result<SessionRun> {
    if signal.is_stopped() {
        return Ok(SessionRun::Interrupted);
    }
    let PreparedKind::Gcs(plan) = init.prepared.kind else {
        unreachable!()
    };
    let source = init.prepared.job.source;
    let active = source.activate_reads(init.prepared.reads)?;
    let len = source.len();
    let single = init.prepared.method == UploadMethod::Single;
    let whole = || {
        init.whole_tree
            .map(|tree| Whole::new(tree, source.offset()))
    };
    let publish = Publication::new(
        init.uploader,
        plan,
        init.metadata,
        lane,
        init.activity,
        Some(signal.clone()),
    )
    .await?;
    let report_digest = init.prepared.job.digest.is_report();
    let mut stream = Stream::new(publish, report_digest, whole());
    let result = async {
        let mut buffered = None;
        if stream.publish.plan.policy == GcsWritePolicy::SkipIfChecksumMatches
            && let ObjectReply::Found(info) = tokio::select! {
                biased;
                () = signal.wait_stopped() => return Ok(None),
                reply = super::head(&stream.publish.uploader, &stream.publish.plan.target, None) => reply?,
            }
            && let Some(receipt) = info.candidate(len, &stream.publish.metadata)
        {
            let prior = init.hashed_ahead.filter(|_| init.whole_tree.is_none());
            let crc = if let Some(digest) = prior {
                let RangeChecksum::Castagnoli(crc) = digest.crc else {
                    bail!("missing precomputed GCS CRC32C")
                };
                crc
            } else {
                loop {
                    if signal.is_stopped() {
                        return Ok(None);
                    }
                    let first = stream.hashes.len;
                    let length = if single {
                        len
                    } else {
                        (len - first).min(CHUNK)
                    };
                    let bytes = read(&stream.publish, &active, first, length).await?;
                    let bytes = stream.hash(bytes, first + length == len).await?;
                    if single {
                        buffered = Some(bytes);
                    }
                    if stream.hashes.len == len {
                        break;
                    }
                }
                stream.hashes.crc
            };
            if signal.is_stopped() {
                return Ok(None);
            }
            source.check_unchanged()?;
            if receipt.crc32c() == crc {
                return Ok(Some(UploadOutcome::GcsSkipped { receipt }));
            }
            stream.hashes = Hashes::new(
                report_digest || stream.publish.uploader.config().gcs_sidecars.is_some(),
                whole(),
            );
        }
        loop {
            if signal.is_stopped() {
                return Ok(None);
            }
            let first = stream.hashes.len;
            let length = if single {
                len
            } else {
                (len - first).min(CHUNK)
            };
            let bytes = match buffered.take() {
                Some(bytes) => bytes,
                None => read(&stream.publish, &active, first, length).await?,
            };
            if let Some(alloc) = &init.hash_alloc {
                alloc.release_part(length);
            }
            let last = first + length == len;
            if last {
                source.check_unchanged()?;
            }
            if signal.is_stopped() {
                return Ok(None);
            }
            match stream.push(bytes, last, Origin::File(&active)).await? {
                PushStep::Done(outcome) => return Ok(Some(outcome)),
                PushStep::Interrupted => return Ok(None),
                PushStep::Continue => {}
            }
        }
    }
    .await;
    if stream.publish.uploader.config().drop_page_cache {
        active.drop_cache();
    }
    let outcome = match result {
        Ok(Some(value)) => value,
        Ok(None) => return Ok(stream.interrupt().await),
        Err(e) => return Err(stream.abort(e).await),
    };
    let digest = init
        .hashed_ahead
        .map(|d| d.blake3)
        .or_else(|| stream.hashes.digest());
    let report = stream.publish.report(
        outcome,
        init.prepared.method,
        len,
        digest,
        Origin::File(&active),
    )?;
    Ok(SessionRun::Finished(Box::new(SessionOutput {
        report,
        file_hashes: stream.hashes.whole.map(|w| w.hashes),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gcs::GcsBucketTarget;
    use crate::gcs_auth::GcsAuth;
    use crate::source::BearerToken;
    use crate::upload::{
        self, ContentDigest, GrowingFile, GrowingJob, GrowingLen, ObjectMetadata, StateDir,
        UploadConfig, UploadJob, UploadSource, UploadTarget, WritePrecondition,
    };

    #[tokio::test]
    async fn stopped_sessions_leave_the_first_error_to_the_failing_job() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("source");
        std::fs::write(&path, b"abc")?;
        let uploader = Uploader::new(
            UploadConfig::new(StateDir::new(dir.path())?),
            upload::silent(),
        )?;
        let bucket = GcsBucketTarget::new(
            "bucket".parse()?,
            GcsAuth::static_token(BearerToken::parse("test")?),
        );
        let target = UploadTarget::gcs(
            bucket.object("key".parse()?),
            GcsWritePolicy::Write(WritePrecondition::Unconditional),
        );
        let signal = Arc::new(FailureSignal::new());
        signal.stop_only();
        let init = SessionInit {
            uploader: uploader.clone(),
            prepared: uploader.prepare(UploadJob {
                source: UploadSource::deferred(&path)?,
                target: UploadTarget::gcs(
                    bucket.object("key".parse()?),
                    GcsWritePolicy::SkipIfChecksumMatches,
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            })?,
            metadata: ObjectMetadata::new(),
            hashed_ahead: None,
            whole_tree: None,
            activity: None,
            hash_alloc: None,
        };
        let (_tx, rx) = tokio::sync::watch::channel(GrowingLen::Final(3));
        let growing_init = GrowingInit {
            prepared: uploader.prepare_growing(GrowingJob {
                source: GrowingFile::open(&path, rx)?,
                target,
                expected_len: 3,
                metadata: ObjectMetadata::new(),
                digest: StreamDigest::None,
            })?,
            uploader,
            activity: None,
        };
        std::fs::remove_file(&path)?;
        let closed = file(init, None, signal.clone()).await;
        let open = growing(growing_init, None, signal).await;
        assert!(
            matches!(closed, Ok(SessionRun::Interrupted))
                && matches!(open, Ok(SessionRun::Interrupted)),
            "closed error {:?}, growing error {:?}",
            closed.err(),
            open.err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn stopping_a_checksum_skip_cancels_the_metadata_read() -> Result<()> {
        use crate::gcs_auth::{BearerAuth, GcsTokenProvider};
        use crate::transport::{Transport, TransportConfig};
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio::time::timeout;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("source");
        std::fs::write(&path, b"abc")?;
        let server = TcpListener::bind("127.0.0.1:0").await?;
        let provider = GcsTokenProvider::static_token(BearerToken::parse("test")?);
        let transport = Transport::with_gcs_write_emulator(
            TransportConfig::default(),
            server.local_addr()?,
            &provider,
        )?;
        let uploader = Uploader::with_transport(
            transport,
            UploadConfig::new(StateDir::new(dir.path())?),
            upload::silent(),
        );
        let bucket = GcsBucketTarget::new(
            "bucket".parse()?,
            GcsAuth::Bearer(BearerAuth::Provider(provider)),
        );
        let init = SessionInit {
            prepared: uploader.prepare(UploadJob {
                source: UploadSource::open(&path)?,
                target: UploadTarget::gcs(
                    bucket.object("key".parse()?),
                    GcsWritePolicy::SkipIfChecksumMatches,
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            })?,
            uploader,
            metadata: ObjectMetadata::new(),
            hashed_ahead: None,
            whole_tree: None,
            activity: None,
            hash_alloc: None,
        };
        let signal = Arc::new(FailureSignal::new());
        let task = tokio::spawn(file(init, None, signal.clone()));
        let (_socket, _) = timeout(Duration::from_secs(5), server.accept()).await??;
        signal.stop_only();
        let run = timeout(Duration::from_secs(1), task).await???;
        assert!(matches!(run, SessionRun::Interrupted));
        Ok(())
    }

    #[tokio::test]
    async fn stopping_a_plan_cancels_queued_gcs_write_before_sending() -> Result<()> {
        use crate::gcs_auth::{BearerAuth, GcsTokenProvider};
        use crate::transport::{Transport, TransportConfig};
        use std::num::NonZeroUsize;
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio::time::timeout;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("source");
        std::fs::write(&path, b"abc")?;
        let server = TcpListener::bind("127.0.0.1:0").await?;
        let provider = GcsTokenProvider::static_token(BearerToken::parse("test")?);
        let tcfg = TransportConfig {
            connections: NonZeroUsize::new(1).unwrap(),
            ..Default::default()
        };
        let transport = Transport::with_gcs_write_emulator(tcfg, server.local_addr()?, &provider)?;
        let held = transport.request_slot(None).await?;
        let uploader = Uploader::with_transport(
            transport,
            UploadConfig::new(StateDir::new(dir.path())?),
            upload::silent(),
        );
        let bucket = GcsBucketTarget::new(
            "bucket".parse()?,
            GcsAuth::Bearer(BearerAuth::Provider(provider)),
        );
        let init = SessionInit {
            prepared: uploader.prepare(UploadJob {
                source: UploadSource::open(&path)?,
                target: UploadTarget::gcs(
                    bucket.object("key".parse()?),
                    GcsWritePolicy::Write(WritePrecondition::Unconditional),
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            })?,
            uploader,
            metadata: ObjectMetadata::new(),
            hashed_ahead: None,
            whole_tree: None,
            activity: None,
            hash_alloc: None,
        };
        let signal = Arc::new(FailureSignal::new());
        let task = tokio::spawn(file(init, None, signal.clone()));
        tokio::time::sleep(Duration::from_millis(50)).await;
        signal.stop_only();
        drop(held);
        let run = timeout(Duration::from_secs(1), task).await???;
        assert!(matches!(run, SessionRun::Interrupted));
        assert!(
            timeout(Duration::from_millis(100), server.accept())
                .await
                .is_err(),
            "stopped queued write must not send a request"
        );
        Ok(())
    }

    #[test]
    fn session_capabilities_are_bound_to_the_storage_origin() {
        let origin = "https://storage.googleapis.com";
        let ok = SessionUrl::parse(
            origin,
            "https://storage.googleapis.com/private?upload_id=secret",
        )
        .unwrap();
        assert_eq!(format!("{ok:?}"), "SessionUrl(<redacted>)");
        for raw in [
            "http://storage.googleapis.com/secret",
            "https://user@storage.googleapis.com/secret",
            "https://storage.googleapis.com:4433/secret",
            "https://storage.googleapis.com.example/secret",
            "https://storage.googleapis.com/secret#fragment",
            "secret",
        ] {
            let err = SessionUrl::parse(origin, raw).unwrap_err();
            assert_eq!(err.to_string(), "invalid GCS resumable session location");
            assert!(!format!("{err:?}").contains("secret"));
        }
    }
    #[test]
    fn acknowledged_offsets_are_inclusive_and_checked() {
        assert_eq!(CHUNK % (256 << 10), 0);
        assert_eq!(acknowledged(None).unwrap(), 0);
        assert_eq!(acknowledged(Some("bytes=0-8388607")).unwrap(), CHUNK);
        for bad in [
            "bytes=1-2",
            "bytes=0-18446744073709551615",
            "bytes=0--1",
            "bytes=0-2,4-6",
        ] {
            assert!(acknowledged(Some(bad)).is_err());
        }
    }
}

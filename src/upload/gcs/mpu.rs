//! Parallel XML parts and recovery of the one call allowed to publish a destination

use std::collections::{BTreeMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Instant;

use crate::gcs::Generation;
use crate::s3proto::S3Timestamp;
use bytes::Bytes;
use eyre::{Result, bail, ensure, eyre};
use futures::{StreamExt, stream};
use http::{HeaderMap, StatusCode};
use serde::Serialize;

use super::compose::{self, StagingAllowed};
use super::journal::{
    Binding, Commit, Decision, Fingerprint, Owned, Part, Phase, Record, Saved, ShardDecision,
    ShardPhase,
};
use super::{
    Confirmation, Crc32c, Endpoint, FailureSignal, GcsBucketTarget, GcsObjectTarget, GcsReceipt,
    GcsWritePolicy, LargeLane, ObjectReply, Origin, PartPlan, Post, PreparedKind, Publication,
    RedactedUrl, SessionInit, SessionRun, UploadOutcome, Uploader, WriteBody, WriteMethod,
    WriteRequest, encode_query_component, head,
};
use crate::retry::{AttemptError, GaveUp, is_retryable_status, retry};
use crate::s3proto::{
    CompletePart, ETag, ListedPart, ListedUpload, PartNumber, S3Reply, UploadId,
    complete_multipart_upload_body, parse_complete_multipart_upload,
    parse_initiate_multipart_upload, parse_list_multipart_uploads, parse_list_parts,
};
use crate::source::{Auth, RemoteObject};
use crate::upload::CleanupRef;
use crate::upload::digest::PartTree;
use crate::upload::file::ActiveFile;
use crate::upload::journal::Journal;
use crate::upload::scheduler::SessionOutput;

async fn get(uploader: &Uploader, url: RedactedUrl, auth: &Auth) -> Result<Bytes> {
    let object = RemoteObject::new(url, auth.clone());
    let headers = HeaderMap::new();
    // neither the transport error nor the response body may be shown with a capability
    retry(
        &uploader.config().retry,
        |_| {},
        |_| uploader.transport().get_bytes(&object, &headers, 8 << 20),
    )
    .await
    .ok()
    .and_then(|r| r.into_found().ok())
    .ok_or_else(|| {
        eyre!("GCS XML listing failed, resume needs permission to list multipart uploads and parts")
    })
}

async fn list(
    uploader: &Uploader,
    bucket: &GcsBucketTarget,
    prefix: &str,
    max_pages: usize,
) -> Result<Vec<ListedUpload>> {
    let read = uploader
        .transport()
        .gcs(&Auth::from(bucket.auth()))
        .await
        .map_err(|_| eyre!("GCS credentials unavailable"))?;
    ensure!(
        matches!(read.auth, Auth::Bearer(_)),
        "GCS multipart administration requires credentials"
    );
    let origin = read.json("")?.url().expose().origin().ascii_serialization();
    let base = format!(
        "{origin}/{}?uploads&prefix={}",
        bucket.bucket(),
        encode_query_component(prefix)
    );
    let mut cursor = String::new();
    let mut seen = HashSet::new();
    let mut result = Vec::new();
    for _ in 0..max_pages {
        let url = RedactedUrl::parse(&format!("{base}{cursor}"))?;
        let bytes = get(uploader, url, &read.auth).await?;
        let Ok(S3Reply::Success(page)) = parse_list_multipart_uploads(&bytes) else {
            bail!("invalid GCS ListMultipartUploads reply")
        };
        ensure!(
            page.uploads.iter().all(|x| x.key.starts_with(prefix)),
            "GCS returned an unrelated multipart key"
        );
        result.extend(page.uploads);
        let Some(next) = page.next else {
            return Ok(result);
        };
        cursor = format!(
            "&key-marker={}&upload-id-marker={}",
            encode_query_component(&next.key),
            encode_query_component(next.upload_id.as_str())
        );
        ensure!(
            seen.insert(blake3::hash(cursor.as_bytes())),
            "repeated GCS upload cursor"
        );
    }
    bail!("GCS multipart listing exceeded {max_pages} pages")
}

async fn rediscover(
    uploader: &Uploader,
    bucket: &GcsBucketTarget,
    target: &GcsObjectTarget,
    f: Fingerprint,
) -> Result<Option<UploadId>> {
    let key = target.identity().object.as_str();
    Ok(list(uploader, bucket, key, 100)
        .await?
        .into_iter()
        .find(|r| r.key == key && Fingerprint::of(target, &r.upload_id) == f)
        .map(|r| r.upload_id))
}

fn url(
    endpoint: &Endpoint,
    target: &GcsObjectTarget,
    id: &UploadId,
    query: &str,
) -> Result<RedactedUrl> {
    RedactedUrl::parse(&format!(
        "{}?{query}uploadId={}",
        endpoint.object(target)?.expose(),
        encode_query_component(id.as_str())
    ))
}

async fn abort(uploader: &Uploader, target: &GcsObjectTarget, id: &UploadId) -> Result<()> {
    let endpoint = Endpoint::new(uploader, target).await?;
    let url = url(&endpoint, target, id, "")?;
    retry(
        &uploader.config().retry,
        |_| {},
        |_| async {
            let req = WriteRequest::new(
                WriteMethod::Delete,
                &url,
                &endpoint.auth,
                WriteBody::empty(),
            );
            let reply = uploader.transport().send_write(req).await?;
            if matches!(
                reply.status,
                StatusCode::OK | StatusCode::NO_CONTENT | StatusCode::NOT_FOUND
            ) {
                Ok(())
            } else if is_retryable_status(reply.status) || reply.has_transient_token_error() {
                Err(AttemptError::transient("GCS abort failed"))
            } else {
                Err(AttemptError::fatal(eyre!("GCS abort rejected")))
            }
        },
    )
    .await
    .map_err(|_| eyre!("could not abort GCS multipart upload"))
}

async fn abort_finalizing_stage(
    uploader: &Uploader,
    bucket: &GcsBucketTarget,
    target: &GcsObjectTarget,
    lock: &Journal,
    record: &mut Record,
    f: Fingerprint,
) -> Result<()> {
    let stage = match compose::inspect(uploader, target, record).await? {
        Some(g) => Some(g),
        None => {
            if let Some(id) = rediscover(uploader, bucket, target, f).await? {
                abort(uploader, target, &id).await?;
            }
            // completion can win while discovery or abort is in flight
            compose::inspect(uploader, target, record).await?
        }
    };
    if let Some(g) = stage {
        record
            .persist(
                lock,
                Phase::CleanupPending(Owned::Stage(g), Decision::Failed),
            )
            .await?;
        compose::cleanup(uploader, target, record, g).await?;
    }
    Ok(())
}

async fn list_parts(
    p: &Publication,
    target: &GcsObjectTarget,
    id: &UploadId,
) -> Result<BTreeMap<PartNumber, ListedPart>> {
    let base = url(&p.endpoint, target, id, "")?;
    let mut parts = BTreeMap::new();
    let mut marker = None;
    loop {
        let url = match marker {
            None => base.clone(),
            Some(n) => RedactedUrl::parse(&format!("{}&part-number-marker={n}", base.expose()))?,
        };
        let bytes = get(&p.uploader, url, &p.endpoint.auth).await?;
        let Ok(S3Reply::Success(page)) = parse_list_parts(&bytes) else {
            bail!("invalid GCS ListParts reply")
        };
        ensure!(
            page.upload_id == *id
                && page.parts.len() <= 1000
                && page.parts.iter().all(|x| Some(x.number) > marker),
            "invalid GCS part page"
        );
        parts.extend(page.parts.into_iter().map(|x| (x.number, x)));
        marker = page.next_marker;
        if marker.is_none() {
            return Ok(parts);
        }
    }
}

enum Initiate {
    Created(UploadId),
    Rejected(StatusCode),
    Unsent(eyre::Report),
}

async fn initiate(
    p: &mut Publication,
    target: &GcsObjectTarget,
    staging: bool,
) -> Result<Initiate> {
    let url = RedactedUrl::parse(&format!("{}?uploads", p.endpoint.object(target)?.expose()))?;
    let mut headers = p.xml_headers()?;
    if staging {
        headers.insert("x-goog-storage-class", "STANDARD".parse()?);
    }
    match p.post(&url, headers, WriteBody::empty()).await {
        Post::Deferred(status) => return Ok(Initiate::Rejected(status)),
        Post::Unsent(err) => return Ok(Initiate::Unsent(err)),
        Post::Ambiguous => {}
        Post::Response(reply) => {
            if reply.status.is_client_error() && reply.status != StatusCode::REQUEST_TIMEOUT {
                return Ok(Initiate::Rejected(reply.status));
            }
            if reply.status.is_success()
                && let Ok(S3Reply::Success(id)) = parse_initiate_multipart_upload(&reply.body)
            {
                return Ok(Initiate::Created(id));
            }
        }
    }
    bail!(
        "GCS multipart initiation was not confirmed, check uploads list for an unclaimed upload of {}",
        target.identity().object
    )
}

struct Transfer<'a> {
    p: &'a Publication,
    target: &'a GcsObjectTarget,
    file: &'a ActiveFile,
    layout: PartPlan,
    tree: Option<PartTree>,
    whole: Option<PartTree>,
}

impl Transfer<'_> {
    async fn send(
        &self,
        id: &UploadId,
        n: PartNumber,
    ) -> Result<ControlFlow<PartNumber, (Part, u32)>> {
        // acquire a shared part-reader slot before BufferPool so open uploads cannot drain memory
        let _part_slot = if let Some(slots) =
            self.p.lane.as_ref().and_then(|l| l.part_slots.as_ref())
        {
            let acquire = slots.clone().acquire_owned();
            let permit = if let Some(stop) = &self.p.stop {
                if stop.is_stopped() {
                    bail!("GCS upload stopped");
                }
                tokio::select! {
                    biased;
                    () = stop.wait_stopped() => bail!("GCS upload stopped"),
                    permit = acquire => permit.map_err(|_| eyre!("part slot semaphore closed"))?,
                }
            } else {
                acquire
                    .await
                    .map_err(|_| eyre!("part slot semaphore closed"))?
            };
            Some(permit)
        } else {
            None
        };
        let (offset, size) = self.layout.range(n);
        let bytes = super::stream::read(self.p, self.file, offset, size).await?;
        let tree = self.tree;
        let whole = self.whole;
        let file_offset = self.file.source().offset() + offset;
        let (bytes, crc, digest, file_digest) = tokio::task::spawn_blocking(move || {
            let crc = Crc32c::of(&bytes);
            let digest = tree.map(|t| t.hash_part(u64::from(n.get() - 1), &bytes));
            let file_digest = whole.map(|t| t.hash_part(file_offset / t.part_size(), &bytes));
            (bytes, crc, digest, file_digest)
        })
        .await?;
        let p = self.p;
        let url = url(&p.endpoint, self.target, id, &format!("partNumber={n}&"))?;
        let mut retries = 0;
        let reply = match retry(
            &p.uploader.config().retry,
            |_| retries += 1,
            |_| async {
                let mut req = WriteRequest::new(
                    WriteMethod::Put,
                    &url,
                    &p.endpoint.auth,
                    WriteBody::unsigned(bytes.clone()),
                );
                req.headers.insert(
                    "x-goog-hash",
                    format!("crc32c={crc}")
                        .parse()
                        .map_err(AttemptError::fatal)?,
                );
                let Some((r, _permit)) = p.send(req).await? else {
                    return Err(AttemptError::fatal(eyre!("stopped")));
                };
                if is_retryable_status(r.status)
                    || r.has_transient_token_error()
                    || r.status == StatusCode::CONFLICT
                        && r.body.windows(16).any(|w| w == b"OperationAborted")
                {
                    return Err(AttemptError::transient("GCS part failed"));
                }
                Ok(r)
            },
        )
        .await
        {
            Ok(reply) => reply,
            Err(GaveUp::Exhausted(_)) => return Ok(ControlFlow::Break(n)),
            Err(GaveUp::Fatal(_)) => bail!("GCS part {n} failed"),
        };
        ensure!(
            reply.status.is_success(),
            "GCS part {n} returned {}",
            reply.status
        );
        ensure!(
            Crc32c::from_headers(&reply.headers).ok().flatten() == Some(crc),
            "GCS part {n} CRC32C mismatch"
        );
        let etag: ETag = reply
            .header("etag")
            .filter(|e| !e.contains(id.as_str()))
            .ok_or_else(|| eyre!("missing GCS part ETag"))?
            .parse()?;
        Ok(ControlFlow::Continue((
            Part {
                number: n,
                size,
                crc,
                etag,
                digest,
                file_digest,
            },
            retries,
        )))
    }
}

enum Finish {
    Accepted(Option<Generation>),
    Ambiguous,
    Rejected,
    Deferred(StatusCode),
    Unsent(eyre::Report),
}

async fn complete(
    p: &mut Publication,
    target: &GcsObjectTarget,
    id: &UploadId,
    r: &Record,
) -> Result<Finish> {
    let (_, crc) = r.proof()?;
    let parts = r
        .parts
        .values()
        .map(|x| CompletePart {
            number: x.number,
            etag: x.etag.clone(),
            crc64nvme: None,
        })
        .collect::<Vec<_>>();
    let body = complete_multipart_upload_body(&parts)?;
    let url = url(&p.endpoint, target, id, "")?;
    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/xml".parse()?);
    let reply = match p
        .post(&url, headers, WriteBody::unsigned(body.into()))
        .await
    {
        Post::Response(reply) => reply,
        Post::Deferred(status) => return Ok(Finish::Deferred(status)),
        Post::Unsent(err) => return Ok(Finish::Unsent(err)),
        Post::Ambiguous => return Ok(Finish::Ambiguous),
    };
    if reply.status.is_server_error() || reply.status == StatusCode::REQUEST_TIMEOUT {
        return Ok(Finish::Ambiguous);
    }
    if !reply.status.is_success() {
        return Ok(Finish::Rejected);
    }
    match parse_complete_multipart_upload(&reply.body) {
        Ok(S3Reply::Success(_)) => {
            ensure!(
                Crc32c::from_headers(&reply.headers)?.is_none_or(|c| c == crc),
                "GCS complete CRC32C mismatch"
            );
            Ok(Finish::Accepted(
                reply
                    .header("x-goog-generation")
                    .map(str::parse)
                    .transpose()?,
            ))
        }
        Ok(S3Reply::Error(e)) if e.is_transient() => Ok(Finish::Ambiguous),
        Ok(S3Reply::Error(_)) => Ok(Finish::Rejected),
        Err(_) => Ok(Finish::Ambiguous),
    }
}

struct Run<'a> {
    p: Publication,
    lock: Journal,
    r: Record,
    target: GcsObjectTarget,
    file: ActiveFile,
    layout: PartPlan,
    tree: Option<PartTree>,
    init: &'a SessionInit,
    permit: Option<StagingAllowed>,
    resumed: u32,
    pending: bool,
}

impl Run<'_> {
    async fn send_parts(&mut self, id: &UploadId) -> Result<ControlFlow<PartNumber>> {
        let mut confirmed: u64 = self.r.parts.values().map(|part| part.size).sum();
        self.p.confirm_up_to(confirmed);
        if confirmed > 0
            && let Some(a) = &self.init.hash_alloc
        {
            a.release_part(confirmed);
        }
        let transfer = Transfer {
            p: &self.p,
            target: &self.target,
            file: &self.file,
            layout: self.layout,
            tree: self.tree,
            whole: self.init.whole_tree,
        };
        let missing = self
            .layout
            .numbers()
            .filter(|n| !self.r.parts.contains_key(n))
            .collect::<Vec<_>>();
        self.resumed = self.r.parts.len() as u32;
        let mut sent = stream::iter(missing)
            .map(|number| transfer.send(id, number))
            .buffer_unordered(self.init.prepared.workers);
        let mut last = Instant::now();
        let mut retries = 0;
        while let Some(reply) = sent.next().await {
            let (part, count) = match reply? {
                ControlFlow::Break(n) => return Ok(ControlFlow::Break(n)),
                ControlFlow::Continue(pair) => pair,
            };
            retries += count;
            confirmed += part.size;
            self.p.confirm_up_to(confirmed);
            if let Some(a) = &self.init.hash_alloc {
                a.release_part(part.size);
            }
            self.r.parts.insert(part.number, part);
            if self.r.parts.len() == 1
                || last.elapsed() >= self.p.uploader.config().checkpoint_interval
            {
                self.lock.save(&self.r).await?;
                last = Instant::now();
            }
        }
        drop(sent);
        self.p.retries += retries;
        self.file.source().check_unchanged()?;
        self.r.proof()?;
        Ok(ControlFlow::Continue(()))
    }

    async fn cleanup(
        &mut self,
        owned: Owned,
        result: Decision,
        id: Option<&UploadId>,
    ) -> Result<()> {
        self.r
            .persist(&self.lock, Phase::CleanupPending(owned, result))
            .await?;
        match owned {
            Owned::Stage(g) => compose::cleanup(&self.p.uploader, &self.target, &self.r, g).await?,
            Owned::FinalizingStage(f) => {
                abort_finalizing_stage(
                    &self.p.uploader,
                    &self.p.plan.bucket(),
                    &self.target,
                    &self.lock,
                    &mut self.r,
                    f,
                )
                .await?;
            }
            Owned::Upload(f) => {
                let recovered;
                let id = if let Some(id) = id {
                    Some(id)
                } else {
                    recovered =
                        rediscover(&self.p.uploader, &self.p.plan.bucket(), &self.target, f)
                            .await?;
                    recovered.as_ref()
                };
                if let Some(id) = id {
                    abort(&self.p.uploader, &self.target, id).await?;
                }
            }
        }
        self.r.close(&self.lock, result).await
    }

    async fn fail(
        &mut self,
        owned: Owned,
        id: Option<&UploadId>,
        error: eyre::Report,
    ) -> Result<UploadOutcome> {
        if let Err(cleanup) = self.cleanup(owned, Decision::Failed, id).await {
            bail!("{error}, cleanup pending: {cleanup}")
        }
        Err(error)
    }

    async fn settle(
        &mut self,
        commit: Commit,
        reply: Option<UploadOutcome>,
    ) -> Result<UploadOutcome> {
        let (len, crc) = self.r.proof()?;
        if let Err(err) = self.r.persist(&self.lock, Phase::Settling(commit)).await {
            // keep a verified reply instead of dropping the published receipt on a disk error
            if let Some(outcome) = reply {
                self.pending = true;
                return Ok(outcome);
            }
            return Err(err);
        }
        let outcome = match reply {
            Some(outcome) => outcome,
            // a readback mismatch cannot establish what the missing publish reply contained
            None => self
                .p
                .settle(len, crc)
                .await
                .unwrap_or_else(|_| UploadOutcome::Unknown {
                    reason:
                        "destination size or CRC32C differs after an unconfirmed GCS publication"
                            .into(),
                }),
        };
        let result = match outcome {
            UploadOutcome::GcsUploaded { receipt, .. } => Decision::Confirmed(receipt.generation()),
            UploadOutcome::Conflict => Decision::Conflict,
            _ => {
                self.r.persist(&self.lock, Phase::Unknown(commit)).await?;
                return Ok(outcome);
            }
        };
        self.pending = match commit {
            Commit::Direct(_) => self.r.close(&self.lock, result).await.is_err(),
            Commit::Compose(g) => self.cleanup(Owned::Stage(g), result, None).await.is_err(),
        };
        Ok(outcome)
    }

    async fn publish(&mut self, g: Generation) -> Result<UploadOutcome> {
        let permit = self
            .permit
            .as_ref()
            .ok_or_else(|| eyre!("GCS staging no longer allowed, guarded upload retained"))?;
        if let Err(error) = self.file.source().check_unchanged() {
            return self.fail(Owned::Stage(g), None, error).await;
        }
        ensure!(!self.p.is_stopped(), "GCS upload stopped");
        self.r.persist(&self.lock, Phase::Publishing(g)).await?;
        let outcome = match compose::publish(&mut self.p, permit, &self.target, g, &self.r).await? {
            compose::Reply::Published(outcome) => Some(outcome),
            compose::Reply::Ambiguous => None,
            compose::Reply::Deferred(status) => {
                self.r.persist(&self.lock, Phase::Staged(g)).await?;
                bail!("GCS compose deferred ({status}), verified stage retained for retry")
            }
            compose::Reply::Unsent(err) => {
                self.r.persist(&self.lock, Phase::Staged(g)).await?;
                return Err(err);
            }
            compose::Reply::Rejected(status) => {
                let error = eyre!(
                    "GCS compose rejected ({status}), check the source generation and destination policy"
                );
                return self.fail(Owned::Stage(g), None, error).await;
            }
        };
        self.settle(Commit::Compose(g), outcome).await
    }

    async fn staged(&mut self, pin: Option<Generation>) -> Result<UploadOutcome> {
        if let Ok(Some(g)) = compose::inspect(&self.p.uploader, &self.target, &self.r).await
            && pin.is_none_or(|p| p == g)
        {
            self.r.persist(&self.lock, Phase::Staged(g)).await?;
            return self.publish(g).await;
        }
        Ok(UploadOutcome::Unknown {
            reason: "could not verify GCS stage after completion, journal retained".into(),
        })
    }

    async fn transfer(&mut self, id: UploadId, f: Fingerprint) -> Result<UploadOutcome> {
        match self.send_parts(&id).await {
            Ok(ControlFlow::Break(n)) => {
                self.lock.save(&self.r).await?;
                bail!("GCS part {n} exhausted retries, upload retained for resume")
            }
            _ if self.p.is_stopped() => {
                self.lock.save(&self.r).await?;
                bail!("GCS upload stopped")
            }
            Err(e) => return self.fail(Owned::Upload(f), Some(&id), e).await,
            Ok(ControlFlow::Continue(())) => {}
        }
        self.r.persist(&self.lock, Phase::Finalizing(f)).await?;
        let result = complete(&mut self.p, &self.target, &id, &self.r).await?;
        if let Finish::Deferred(status) = result {
            self.r.persist(&self.lock, Phase::Sending(f)).await?;
            bail!("GCS complete deferred ({status}), parts retained for retry")
        }
        if let Finish::Unsent(err) = result {
            self.r.persist(&self.lock, Phase::Sending(f)).await?;
            return Err(err);
        }
        if matches!(result, Finish::Rejected) {
            return self
                .fail(
                    Owned::Upload(f),
                    Some(&id),
                    eyre!("GCS XML complete rejected"),
                )
                .await;
        }
        let pin = match result {
            Finish::Accepted(g) => g,
            _ => None,
        };
        if self.r.staged() {
            if let Some(g) = pin {
                self.r.persist(&self.lock, Phase::VerifyingStage(g)).await?;
            }
            self.staged(pin).await
        } else {
            let receipt = if let Some(g) = pin
                && let Ok(ObjectReply::Found(info)) =
                    head(&self.p.uploader, &self.target, Some(g)).await
            {
                let (size, crc) = self.r.proof()?;
                Some(UploadOutcome::GcsUploaded {
                    receipt: info.receipt()?.verify(size, crc)?,
                    confirmed_by: Confirmation::Reply,
                })
            } else {
                None
            };
            self.settle(Commit::Direct(f), receipt).await
        }
    }

    async fn resume(&mut self, f: Fingerprint) -> Result<UploadOutcome> {
        ensure!(
            !self.r.staged() || self.permit.is_some(),
            "GCS staging no longer allowed, use uploads abort to release saved parts"
        );
        let Some(id) = rediscover(&self.p.uploader, &self.p.plan.bucket(), &self.target, f).await?
        else {
            bail!(
                "journaled GCS upload not found, use uploads abort --include-journaled to retire it"
            )
        };
        let remote = list_parts(&self.p, &self.target, &id).await?;
        self.r.parts.retain(|n, local| {
            remote
                .get(n)
                .is_some_and(|r| r.size == local.size && r.etag == local.etag)
        });
        self.r.persist(&self.lock, Phase::Sending(f)).await?;
        self.transfer(id, f).await
    }

    async fn run(&mut self) -> Result<UploadOutcome> {
        match self.r.phase {
            Phase::Planned => {
                if let Err(e) = self.file.source().check_unchanged() {
                    self.lock.remove()?;
                    return Err(e);
                }
                if self.p.is_stopped() {
                    self.lock.remove()?;
                    bail!("GCS upload stopped")
                }
                self.r.persist(&self.lock, Phase::Initiating).await?;
                let id = match initiate(&mut self.p, &self.target, self.r.staged()).await? {
                    Initiate::Created(id) => id,
                    Initiate::Rejected(status) => {
                        self.r.close(&self.lock, Decision::Failed).await?;
                        bail!("GCS multipart initiation rejected ({status})")
                    }
                    Initiate::Unsent(err) => {
                        self.r.close(&self.lock, Decision::Failed).await?;
                        return Err(err);
                    }
                };
                let f = Fingerprint::of(&self.target, &id);
                self.r.persist(&self.lock, Phase::Sending(f)).await?;
                self.transfer(id, f).await
            }
            Phase::Initiating => bail!(
                "prior GCS initiation unconfirmed, check uploads list for an unclaimed upload of {}",
                self.target.identity().object
            ),
            Phase::Sending(f) => self.resume(f).await,
            // only the private object could have committed here
            Phase::Finalizing(f) if self.r.staged() => {
                match compose::inspect(&self.p.uploader, &self.target, &self.r).await? {
                    Some(g) => {
                        self.r.persist(&self.lock, Phase::Staged(g)).await?;
                        self.publish(g).await
                    }
                    None => self.resume(f).await,
                }
            }
            Phase::VerifyingStage(g) => self.staged(Some(g)).await,
            Phase::Finalizing(f) => self.settle(Commit::Direct(f), None).await,
            Phase::Staged(g) => {
                ensure!(
                    compose::inspect(&self.p.uploader, &self.target, &self.r).await? == Some(g),
                    "GCS source generation changed"
                );
                self.publish(g).await
            }
            Phase::Publishing(g) => self.settle(Commit::Compose(g), None).await,
            Phase::Settling(commit) | Phase::Unknown(commit) => self.settle(commit, None).await,
            Phase::CleanupPending(_, decision) | Phase::Closed(decision) => {
                if let Phase::CleanupPending(resource, _) = self.r.phase {
                    self.pending = self.cleanup(resource, decision, None).await.is_err();
                } else {
                    self.lock.remove()?;
                }
                match decision {
                    Decision::Confirmed(generation) => {
                        let (size, crc) = self.r.proof()?;
                        Ok(UploadOutcome::GcsUploaded {
                            receipt: GcsReceipt::new(generation, size, crc)?,
                            confirmed_by: Confirmation::Head,
                        })
                    }
                    Decision::Conflict => Ok(UploadOutcome::Conflict),
                    Decision::Failed => {
                        bail!("prior GCS upload failed, cleanup pending: {}", self.pending)
                    }
                }
            }
        }
    }
}

pub(super) async fn file(
    init: SessionInit,
    lane: Option<Arc<LargeLane>>,
    signal: Arc<FailureSignal>,
    layout: PartPlan,
    permit: Option<StagingAllowed>,
    name: &str,
) -> Result<SessionRun> {
    if signal.is_stopped() {
        return Ok(SessionRun::Interrupted);
    }
    let PreparedKind::Gcs(plan) = &init.prepared.kind else {
        unreachable!()
    };
    let file = init
        .prepared
        .job
        .source
        .activate_reads(init.prepared.reads)?;
    let source = file.source();
    let mut p = Publication::new(
        init.uploader.clone(),
        plan.clone(),
        init.metadata.clone(),
        lane,
        init.activity.clone(),
        Some(signal.clone()),
    )
    .await?;
    let lock = Journal::named(
        &init.uploader.config().state_dir,
        name,
        "GCS multipart upload",
    )?;
    let binding = Binding::new(&init, plan, layout);
    let tree = (init.prepared.job.digest.is_report()
        || init.uploader.config().gcs_sidecars.is_some())
    .then(|| PartTree::new(layout.len(), layout.part_size()))
    .transpose()?;
    let r = if let Some(r) = Record::read(lock.path())?.filter(|r| r.phase != Phase::Planned) {
        ensure!(
            r.matches(&binding),
            "GCS journal binding mismatch, check the source, policy, metadata and layout"
        );
        r
    } else {
        if plan.policy == GcsWritePolicy::SkipIfChecksumMatches {
            let compare = async {
                if let ObjectReply::Found(info) = head(&p.uploader, &plan.target, None).await?
                    && let Some(receipt) = info.candidate(source.len(), &p.metadata)
                {
                    return super::stream::compare_multipart(
                        &init,
                        &mut p,
                        &file,
                        layout.part_size(),
                        receipt,
                    )
                    .await;
                }
                Ok(None)
            };
            let result = tokio::select! {
                biased;
                () = signal.wait_stopped() => Err(eyre!("GCS comparison stopped")),
                result = compare => result,
            };
            if signal.is_stopped() {
                lock.remove()?;
                return Ok(SessionRun::Interrupted);
            }
            if !matches!(result, Ok(None)) {
                lock.remove()?;
            }
            if let Some(output) = result? {
                return Ok(SessionRun::Finished(Box::new(output)));
            }
        }
        let r = Record::new(binding);
        if r.staged() && permit.is_none() {
            lock.remove()?;
            bail!("GCS staging unavailable, retry to select a guarded upload method")
        }
        lock.save(&r).await?;
        r
    };
    p.marker = r.marker.clone();
    let target = r.xml(&plan.bucket())?;
    let mut run = Run {
        p,
        lock,
        r,
        target,
        file,
        layout,
        tree,
        init: &init,
        permit,
        resumed: 0,
        pending: false,
    };
    let result = run.run().await;
    if init.uploader.config().drop_page_cache {
        run.file.drop_cache();
    }
    let outcome = match result {
        Err(_) if signal.is_stopped() => return Ok(SessionRun::Interrupted),
        other => other?,
    };
    let parts = &run.r.parts;
    let digest = if let Some(tree) = tree {
        Some(tree.finish(&parts.values().filter_map(|x| x.digest).collect::<Vec<_>>())?)
    } else {
        init.hashed_ahead.map(|d| d.blake3)
    };
    let file_hashes = init.whole_tree.map(|t| {
        let first = run.file.source().offset() / t.part_size();
        parts
            .values()
            .filter_map(|x| x.file_digest)
            .enumerate()
            .map(|(n, d)| (first + n as u64, d))
            .collect()
    });
    let mut report = run.p.report(
        outcome,
        init.prepared.method,
        layout.len(),
        digest,
        Origin::File(&run.file),
    )?;
    report.parts_resumed = run.resumed;
    if run.pending {
        report.cleanup_pending = match report.cleanup_pending.take() {
            Some(CleanupRef::Sidecar(sidecar)) => Some(CleanupRef::GcsJournalAndSidecar {
                journal: name.to_owned(),
                sidecar,
            }),
            _ => Some(CleanupRef::GcsJournal(name.to_owned())),
        };
    }
    Ok(SessionRun::Finished(Box::new(SessionOutput {
        report,
        file_hashes,
    })))
}

/// Where an outstanding GCS upload can be recovered
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GcsUploadKind {
    /// Open XML upload matched by its fingerprint
    RemoteXml,
    /// A local staging operation under the logical destination
    LocalStaged,
    /// A local direct upload with no open XML upload in this listing
    LocalDirect,
    /// An XML upload with no matching local fingerprint
    Unclaimed,
    /// An unconfirmed creation with no saved fingerprint
    Initiating,
    /// Publication may already have committed
    Unknown,
}

/// A non-secret upload listing entry, including local cleanup obligations
#[derive(Debug, Serialize)]
pub struct GcsUploadInfo {
    /// Logical destination or unclaimed XML key
    pub key: String,
    /// Upload fingerprint or local journal reference
    pub upload: String,
    /// Initiation time
    pub initiated: S3Timestamp,
    /// Origin and recovery status
    pub kind: GcsUploadKind,
    /// Whether a local journal owns this entry
    pub journaled: bool,
    #[serde(skip)]
    action: Action,
}

#[derive(Debug)]
enum Action {
    Local(String, super::WriteMarker),
    Shards(String, super::WriteMarker),
    Remote(UploadId, Vec<String>),
}

impl Uploader {
    /// Lists XML uploads together with this state directory's GCS journals
    pub async fn list_gcs_uploads(
        &self,
        bucket: &GcsBucketTarget,
        prefix: &str,
        max_pages: usize,
    ) -> Result<Vec<GcsUploadInfo>> {
        self.transport().config().gcs_transport.require_http()?;
        let remote = list(self, bucket, prefix, max_pages).await?;
        let records = Saved::list(&self.config().state_dir, bucket.bucket())?;
        let mut rows = Vec::new();
        let mut known = HashSet::new();
        let mut initiating: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for saved in records {
            let r = match saved {
                Saved::Xml(r) => r,
                Saved::Shards(r) => {
                    if r.key().starts_with(prefix) {
                        rows.push(GcsUploadInfo {
                            key: r.key().to_owned(),
                            upload: r.name(),
                            initiated: r.initiated,
                            kind: if matches!(r.phase, ShardPhase::Publishing | ShardPhase::Unknown)
                            {
                                GcsUploadKind::Unknown
                            } else {
                                GcsUploadKind::LocalStaged
                            },
                            journaled: true,
                            action: Action::Shards(r.name(), r.marker),
                        });
                    }
                    continue;
                }
            };
            let target = r.xml(bucket)?;
            let xml_key = target.identity().object.as_str();
            if r.phase == Phase::Initiating {
                initiating
                    .entry(xml_key.to_owned())
                    .or_default()
                    .push(r.name());
            }
            let f = r.phase.fingerprint();
            if let Some(f) = f {
                known.insert(f.0);
            }
            if !r.key().starts_with(prefix) {
                continue;
            }
            let matched = f.and_then(|id| {
                remote
                    .iter()
                    .find(|x| x.key == xml_key && Fingerprint::of(&target, &x.upload_id) == id)
            });
            let kind = match r.phase {
                Phase::Finalizing(_) if r.staged() => GcsUploadKind::LocalStaged,
                Phase::Publishing(_)
                | Phase::Unknown(_)
                | Phase::Settling(_)
                | Phase::Finalizing(_) => GcsUploadKind::Unknown,
                Phase::Initiating => GcsUploadKind::Initiating,
                _ if r.staged() => GcsUploadKind::LocalStaged,
                _ if matched.is_some() => GcsUploadKind::RemoteXml,
                _ => GcsUploadKind::LocalDirect,
            };
            rows.push(GcsUploadInfo {
                key: r.key().to_owned(),
                upload: f.map_or_else(|| r.name(), |f| f.0.to_string()),
                initiated: matched.map_or(r.initiated, |m| m.initiated),
                kind,
                journaled: true,
                action: Action::Local(r.name(), r.marker),
            });
        }
        for x in remote {
            let target = bucket.object(x.key.parse()?);
            let f = Fingerprint::of(&target, &x.upload_id);
            if known.contains(&f.0) {
                continue;
            }
            let locks = initiating.get(&x.key).cloned().unwrap_or_default();
            rows.push(GcsUploadInfo {
                key: x.key,
                upload: f.0.to_string(),
                initiated: x.initiated,
                kind: GcsUploadKind::Unclaimed,
                journaled: false,
                action: Action::Remote(x.upload_id, locks),
            });
        }
        rows.sort_by(|a, b| (&a.key, a.initiated).cmp(&(&b.key, b.initiated)));
        Ok(rows)
    }

    /// Aborts a listed upload, returning false for protected entries
    ///
    /// A live writer's lock is always respected, including with journal cleanup enabled
    pub async fn abort_gcs_upload(
        &self,
        bucket: &GcsBucketTarget,
        row: &GcsUploadInfo,
        include_journaled: bool,
    ) -> Result<bool> {
        self.transport().config().gcs_transport.require_http()?;
        let dir = &self.config().state_dir;
        match &row.action {
            Action::Remote(id, locks) => {
                let target = bucket.object(row.key.parse()?);
                ensure!(
                    Fingerprint::of(&target, id).0.to_string() == row.upload,
                    "wrong GCS abort target"
                );
                if !locks.is_empty() && !include_journaled {
                    return Ok(false);
                }
                let mut held = Vec::new();
                for name in locks {
                    let lock = Journal::named(dir, name, "GCS multipart upload")?;
                    if let Some(r) = Record::read(lock.path())?
                        && r.phase != Phase::Initiating
                    {
                        return Ok(false);
                    }
                    held.push(lock);
                }
                abort(self, &target, id).await?;
            }
            Action::Shards(name, marker) => {
                if !include_journaled {
                    return Ok(false);
                }
                let lock = Journal::named(dir, name, "GCS shards")?;
                let Some(Saved::Shards(mut r)) = Saved::read(lock.path())? else {
                    return Ok(false);
                };
                ensure!(
                    r.marker == *marker && r.key() == row.key,
                    "GCS upload changed since listing"
                );
                if matches!(r.phase, ShardPhase::Publishing | ShardPhase::Unknown) {
                    return Ok(false);
                }
                r.phase = ShardPhase::Cleanup(ShardDecision::Failed);
                lock.save(&r).await?;
                r.cleanup(self, bucket).await?;
                lock.remove()?;
            }
            Action::Local(name, marker) => {
                if !include_journaled {
                    return Ok(false);
                }
                let lock = Journal::named(dir, name, "GCS multipart upload")?;
                let Some(mut r) = Record::read(lock.path())? else {
                    return Ok(false);
                };
                ensure!(
                    r.marker == *marker && r.key() == row.key,
                    "GCS upload changed since listing"
                );
                let target = r.xml(bucket)?;
                match r.phase {
                    Phase::Finalizing(f) if r.staged() => {
                        r.persist(
                            &lock,
                            Phase::CleanupPending(Owned::FinalizingStage(f), Decision::Failed),
                        )
                        .await?;
                        abort_finalizing_stage(self, bucket, &target, &lock, &mut r, f).await?;
                    }
                    Phase::CleanupPending(Owned::FinalizingStage(f), _) => {
                        abort_finalizing_stage(self, bucket, &target, &lock, &mut r, f).await?;
                    }
                    Phase::Unknown(_)
                    | Phase::Settling(_)
                    | Phase::Publishing(_)
                    | Phase::Finalizing(_) => return Ok(false),
                    Phase::Sending(f) | Phase::CleanupPending(Owned::Upload(f), _) => {
                        if let Some(id) = rediscover(self, bucket, &target, f).await? {
                            r.persist(
                                &lock,
                                Phase::CleanupPending(Owned::Upload(f), Decision::Failed),
                            )
                            .await?;
                            abort(self, &target, &id).await?;
                        }
                    }
                    Phase::VerifyingStage(g)
                    | Phase::Staged(g)
                    | Phase::CleanupPending(Owned::Stage(g), _) => {
                        if matches!(r.phase, Phase::VerifyingStage(_) | Phase::Staged(_)) {
                            r.persist(
                                &lock,
                                Phase::CleanupPending(Owned::Stage(g), Decision::Failed),
                            )
                            .await?;
                        }
                        compose::cleanup(self, &target, &r, g).await?;
                    }
                    Phase::Initiating if r.staged() => {
                        let key = target.identity().object.as_str();
                        for upload in list(self, bucket, key, 100)
                            .await?
                            .into_iter()
                            .filter(|u| u.key == key)
                        {
                            abort(self, &target, &upload.upload_id).await?;
                        }
                    }
                    Phase::Planned | Phase::Initiating | Phase::Closed(_) => {}
                }
                lock.remove()?;
            }
        }
        Ok(true)
    }
}

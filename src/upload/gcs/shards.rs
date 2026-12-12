//! One owner per shard, one journal writer and a single destination publication

use std::sync::Arc;
use std::time::Instant;

use eyre::{Result, bail, ensure, eyre};
use futures::{StreamExt, stream};

use super::compose::StagingAllowed;
use super::grpc::{ShardStreamInput, Sources};
use super::journal::{Binding, Proof, Saved, Shard, ShardDecision, ShardPhase, ShardRecord};
use super::stream::{Initiation, PushStep, Whole, compare_multipart, read};
use super::{
    CHUNK, Crc32c, Credit, Deferred, FailureSignal, GcsObjectTarget, GcsReceipt, GcsWritePolicy,
    LargeLane, ObjectMetadata, ObjectReply, Origin, PreparedKind, Publication, SessionInit,
    SessionRun, ShardPlan, UploadOutcome, WRITE_MARKER_NAME, WritePrecondition, head, object_url,
};
use crate::gcs::grpc::write::Window;
use crate::upload::digest::PartTree;
use crate::upload::file::ActiveFile;
use crate::upload::journal::Journal;
use crate::upload::scheduler::SessionOutput;
use crate::upload::{CleanupRef, UploadEvent};

struct Transfer<'a> {
    parent: &'a Publication,
    file: &'a ActiveFile,
    init: &'a SessionInit,
    object_tree: Option<PartTree>,
    layout: ShardPlan,
}

enum ShardResult {
    Verified(Proof, u32, bool),
    MissingGeneration,
}

enum Next {
    Compose,
    Settle,
}

impl Transfer<'_> {
    async fn send(
        &self,
        index: usize,
        target: GcsObjectTarget,
        shard: Shard,
        resume: bool,
        _permit: &StagingAllowed,
    ) -> Result<ShardResult> {
        let range = self.layout.range(index as u8).expect("planned shard");
        let size = range.end - range.start;
        let mut plan = self.parent.plan.clone();
        plan.target = target;
        plan.policy = GcsWritePolicy::Write(WritePrecondition::IfAbsent);
        let mut p = Publication::new(
            self.parent.uploader.clone(),
            plan,
            ObjectMetadata::new(),
            self.parent.lane.clone(),
            self.parent.activity.clone(),
            self.parent.stop.clone(),
        )
        .await?;
        p.marker = shard.marker;
        p.sent = self.parent.sent.clone();
        p.credit = Credit::Shard;
        let mut recovered = None;
        if resume {
            match head(&p.uploader, &p.plan.target, None).await? {
                ObjectReply::Missing(_) if shard.proof.is_some() => {
                    return Ok(ShardResult::MissingGeneration);
                }
                ObjectReply::Missing(_) => {}
                reply => {
                    let info = reply.into_found()?;
                    ensure!(
                        info.metadata.get(WRITE_MARKER_NAME).map(String::as_str)
                            == Some(p.marker.as_str()),
                        "GCS shard owner changed"
                    );
                    let receipt = info.receipt()?;
                    if let Some(proof) = shard.proof {
                        ensure!(
                            receipt.generation() == proof.generation,
                            "GCS shard generation changed"
                        );
                        receipt.verify(size, proof.crc)?;
                        if let Some(a) = &self.init.hash_alloc {
                            a.release_part(size);
                        }
                        return Ok(ShardResult::Verified(proof, 0, true));
                    }
                    // a crash between finish and fsync leaves no local proof, so hash the original bytes
                    recovered = Some(receipt);
                }
            }
        }
        let mut write = if recovered.is_none() {
            let client = p
                .endpoint
                .grpc
                .clone()
                .ok_or_else(|| eyre!("missing GCS gRPC transport"))?;
            match p.begin_grpc(&client, Some(size), true).await? {
                Initiation::Open(write) => Some(write),
                Initiation::Conflict => bail!("GCS temporary object already exists"),
                Initiation::Interrupted => bail!("GCS shard interrupted"),
            }
        } else {
            None
        };
        let result = async {
            let mut object = self.object_tree.map(|t| Whole::new(t, range.start));
            let mut file = self
                .init
                .whole_tree
                .map(|t| Whole::new(t, self.file.source().offset() + range.start));
            let (receipt, crc) = if let Some(write) = &mut write {
                if p.can_stream_shard(self.file, size) {
                    let (outcome, crc, next_object, next_file) = p
                        .stream_grpc_shard(
                            write,
                            ShardStreamInput {
                                file: self.file,
                                range: range.clone(),
                                object,
                                file_tree: file,
                                hash_alloc: self.init.hash_alloc.as_ref(),
                            },
                        )
                        .await?;
                    object = next_object;
                    file = next_file;
                    let receipt = match outcome {
                        UploadOutcome::GcsUploaded { receipt, .. } => receipt,
                        UploadOutcome::Unknown { .. } => {
                            return Err(Deferred::Retry(
                                "GCS shard completion could not be confirmed",
                            )
                            .into());
                        }
                        _ => bail!("GCS shard completion could not be verified"),
                    };
                    (receipt, crc)
                } else {
                    // fall back to zero-copy per-chunk windows when budget cannot hold extra frame headroom
                    let mut crc = Crc32c::default();
                    let mut first = 0;
                    let mut receipt = None;
                    while first < size {
                        ensure!(!p.is_stopped(), "GCS shard interrupted");
                        let len = CHUNK.min(size - first);
                        let last = first + len == size;
                        let bytes = read(&p, self.file, range.start + first, len).await?;
                        if let Some(a) = &self.init.hash_alloc {
                            a.release_part(len);
                        }
                        let (data, next_object, next_file, chunk_crc) =
                            tokio::task::spawn_blocking(move || {
                                if let Some(tree) = &mut object {
                                    tree.append(&bytes, last);
                                }
                                if let Some(tree) = &mut file {
                                    tree.append(&bytes, last);
                                }
                                let chunk_crc = Crc32c::of(&bytes);
                                (bytes, object, file, chunk_crc)
                            })
                            .await?;
                        object = next_object;
                        file = next_file;
                        crc = crc.combine(chunk_crc, len);
                        let window = Window {
                            data,
                            first,
                            finish: last.then_some(crc),
                        };
                        match p.push_grpc(write, window).await? {
                            PushStep::Continue if !last => {}
                            PushStep::Done(UploadOutcome::GcsUploaded { receipt: r, .. })
                                if last =>
                            {
                                receipt = Some(r);
                            }
                            PushStep::Interrupted => bail!("GCS shard interrupted"),
                            PushStep::Done(UploadOutcome::Unknown { .. }) => {
                                return Err(Deferred::Retry(
                                    "GCS shard completion could not be confirmed",
                                )
                                .into());
                            }
                            _ => bail!("GCS shard completion could not be verified"),
                        }
                        first += len;
                    }
                    (
                        receipt.ok_or_else(|| eyre!("missing GCS shard receipt"))?,
                        crc,
                    )
                }
            } else {
                let mut crc = Crc32c::default();
                let mut first = 0;
                while first < size {
                    ensure!(!p.is_stopped(), "GCS shard interrupted");
                    let len = CHUNK.min(size - first);
                    let last = first + len == size;
                    let bytes = read(&p, self.file, range.start + first, len).await?;
                    if let Some(a) = &self.init.hash_alloc {
                        a.release_part(len);
                    }
                    let (next_object, next_file, chunk_crc) =
                        tokio::task::spawn_blocking(move || {
                            if let Some(tree) = &mut object {
                                tree.append(&bytes, last);
                            }
                            if let Some(tree) = &mut file {
                                tree.append(&bytes, last);
                            }
                            let chunk_crc = Crc32c::of(&bytes);
                            (object, file, chunk_crc)
                        })
                        .await?;
                    object = next_object;
                    file = next_file;
                    crc = crc.combine(chunk_crc, len);
                    first += len;
                }
                (
                    recovered.ok_or_else(|| eyre!("missing GCS shard receipt"))?,
                    crc,
                )
            };
            let receipt = receipt.verify(size, crc)?;
            let hashes = |tree: Option<Whole>| {
                tree.into_iter()
                    .flat_map(|w| w.hashes)
                    .map(|(_, h)| h)
                    .collect()
            };
            Ok(ShardResult::Verified(
                Proof {
                    generation: receipt.generation(),
                    crc,
                    object: hashes(object),
                    file: hashes(file),
                },
                p.retries,
                recovered.is_some(),
            ))
        }
        .await;
        if result.is_err()
            && let Some(write) = &write
        {
            let _ = p.cancel_grpc(write).await;
        }
        result
    }
}

struct Run<'a> {
    init: &'a SessionInit,
    p: Publication,
    r: ShardRecord,
    lock: Journal,
    file: ActiveFile,
    tree: Option<PartTree>,
    resumed: u32,
}

impl Run<'_> {
    async fn transfer(&mut self, permit: &StagingAllowed, resume: bool) -> Result<Next> {
        let bucket = self.p.plan.bucket();
        let layout = self.r.layout();
        let transfer = Transfer {
            parent: &self.p,
            file: &self.file,
            init: self.init,
            object_tree: self.tree,
            layout,
        };
        let complete = self.r.shards.iter().all(|s| s.proof.is_some());
        let work = self
            .r
            .shards
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, s)| Ok((i, s, self.r.stage(&bucket, i)?)))
            .collect::<Result<Vec<_>>>()?;
        let mut pending = stream::iter(work)
            .map(|(i, s, target)| {
                let send = transfer.send(i, target, s, resume, permit);
                async move { (i, send.await) }
            })
            .buffer_unordered(self.init.prepared.workers);
        let mut failure = None;
        let mut confirmed = 0;
        let mut retries = 0;
        let mut last_save = Instant::now();
        let mut saved_any = false;
        let mut dirty = false;
        while let Some((i, result)) = pending.next().await {
            // a compose may have consumed a complete set. All outstanding calls are reads here
            if complete && matches!(result, Ok(ShardResult::MissingGeneration)) {
                return Ok(Next::Settle);
            }
            let saved = async {
                let ShardResult::Verified(proof, count, resumed) = result? else {
                    bail!("verified GCS shard disappeared before publication")
                };
                retries += count;
                self.resumed += u32::from(resumed);
                let range = layout.range(i as u8).expect("planned shard");
                confirmed += range.end - range.start;
                self.p.confirm_up_to(confirmed);
                if self.r.shards[i].proof.is_none() {
                    self.r.shards[i].proof = Some(proof);
                    dirty = true;
                    if !saved_any
                        || last_save.elapsed() >= self.p.uploader.config().checkpoint_interval
                    {
                        self.lock.save(&self.r).await?;
                        last_save = Instant::now();
                        saved_any = true;
                        dirty = false;
                    }
                }
                Ok::<_, eyre::Report>(())
            }
            .await;
            if let Err(e) = saved
                && !self.p.is_stopped()
            {
                failure = Some(e);
                self.p.stop_plan();
            }
        }
        drop(pending);
        if dirty && (failure.is_some() || self.p.is_stopped()) {
            let _ = self.lock.save(&self.r).await;
        }
        if let Some(e) = failure {
            return Err(e);
        }
        self.p.retries += retries;
        self.file.source().check_unchanged()?;
        if self.p.is_stopped() {
            return Err(Deferred::Interrupted.into());
        }
        Ok(Next::Compose)
    }

    async fn run(
        &mut self,
        permit: Result<Option<StagingAllowed>>,
        resume: bool,
    ) -> Result<UploadOutcome> {
        let bucket = self.p.plan.bucket();
        if self.r.phase == ShardPhase::Sending {
            let permit = permit
                .map_err(|e| e.wrap_err(Deferred::Retry("GCS staging check failed")))?
                .ok_or_else(|| eyre!("GCS staging is no longer available"))?;
            match self.transfer(&permit, resume).await? {
                Next::Compose => {
                    self.r.phase = ShardPhase::Publishing;
                    self.lock.save(&self.r).await?;
                    self.file.source().check_unchanged()?;
                    return self.p.compose_sources(Sources::Staged(&self.r)).await;
                }
                Next::Settle => self.r.phase = ShardPhase::Unknown,
            }
        }
        if self.r.phase == ShardPhase::Cleanup(ShardDecision::Failed) {
            bail!("previous GCS shard upload failed");
        }
        let sources = self.r.sources(&bucket)?;
        self.resumed = sources.len() as u32;
        let len = self.file.source().len();
        if let Some(a) = &self.init.hash_alloc {
            a.release_part(len);
        }
        let crc = sources.iter().fold(Crc32c::default(), |crc, (_, s)| {
            crc.combine(s.crc32c(), s.size())
        });
        match self.r.phase {
            ShardPhase::Publishing | ShardPhase::Unknown => {
                Ok(self.p.settle_compose(len, crc).await)
            }
            ShardPhase::Cleanup(ShardDecision::Confirmed(g, confirmed_by)) => {
                Ok(UploadOutcome::GcsUploaded {
                    receipt: GcsReceipt::new(g, len, crc)?,
                    confirmed_by,
                })
            }
            ShardPhase::Cleanup(ShardDecision::Conflict) => Ok(UploadOutcome::Conflict),
            _ => unreachable!("sending and failed handled above"),
        }
    }

    async fn finish(&mut self, decision: ShardDecision) -> Result<()> {
        self.r.phase = ShardPhase::Cleanup(decision);
        self.lock.save(&self.r).await?;
        self.r
            .cleanup(&self.p.uploader, &self.p.plan.bucket())
            .await?;
        self.lock.remove()
    }
}

pub(super) async fn file(
    init: SessionInit,
    lane: Option<Arc<LargeLane>>,
    signal: Arc<FailureSignal>,
    layout: ShardPlan,
    permit: Result<Option<StagingAllowed>>,
    name: String,
) -> Result<SessionRun> {
    let PreparedKind::Gcs(plan) = &init.prepared.kind else {
        unreachable!()
    };
    let file = init
        .prepared
        .job
        .source
        .activate_reads(init.prepared.reads)?;
    let len = file.source().len();
    let mut p = Publication::new(
        init.uploader.clone(),
        plan.clone(),
        init.metadata.clone(),
        lane,
        init.activity.clone(),
        Some(signal.clone()),
    )
    .await?;
    let lock = Journal::named(&init.uploader.config().state_dir, &name, "GCS shards")?;
    let binding = Binding::for_layout(&init, plan, layout.alignment(), layout.count().into());
    let tree = (init.prepared.job.digest.is_report()
        || init.uploader.config().gcs_sidecars.is_some())
    .then(|| PartTree::new(len, layout.alignment()))
    .transpose()?;
    let (r, resume) = match Saved::read(lock.path())? {
        Some(Saved::Xml(_)) => {
            bail!("unresolved GCS XML journal, retry with the original settings")
        }
        Some(Saved::Shards(r)) => {
            ensure!(
                r.binding == binding,
                "GCS shard journal binding mismatch, retry with the original file and upload settings"
            );
            (r, true)
        }
        None => {
            ensure!(matches!(permit, Ok(Some(_))), "GCS staging unavailable");
            if plan.policy == GcsWritePolicy::SkipIfChecksumMatches
                && let ObjectReply::Found(info) = head(&p.uploader, &plan.target, None).await?
                && let Some(receipt) = info.candidate(len, &p.metadata)
                && let Some(output) =
                    compare_multipart(&init, &mut p, &file, CHUNK, receipt).await?
            {
                lock.remove()?;
                return Ok(SessionRun::Finished(Box::new(output)));
            }
            let r = ShardRecord::new(binding);
            lock.save(&r).await?;
            (r, false)
        }
    };
    p.marker = r.marker.clone();
    let mut run = Run {
        init: &init,
        p,
        r,
        lock,
        file,
        tree,
        resumed: 0,
    };
    let result = run.run(permit, resume).await;
    if init.uploader.config().drop_page_cache {
        run.file.drop_cache();
    }
    let outcome = match result {
        Ok(o) => o,
        Err(e) if !signal.is_cancelled() && e.is::<Deferred>() => {
            // only a definite pre-dispatch refusal can move publication back to sending
            if run.r.phase == ShardPhase::Publishing {
                run.r.phase = ShardPhase::Sending;
                run.lock.save(&run.r).await?;
            }
            let message = format!("GCS upload retained for resume in {name}");
            if matches!(e.downcast_ref::<Deferred>(), Some(Deferred::Interrupted)) {
                init.uploader.emit(UploadEvent::Notice {
                    target: object_url(&plan.target)?,
                    message,
                });
                return Ok(SessionRun::Interrupted);
            }
            return Err(e.wrap_err(message));
        }
        Err(e) => {
            run.p.stop_plan();
            run.finish(ShardDecision::Failed).await.map_err(|cleanup| {
                eyre!("{e:#}, GCS shard cleanup pending in {name}: {cleanup:#}")
            })?;
            return Err(e);
        }
    };
    let pending = match outcome {
        UploadOutcome::GcsUploaded {
            receipt,
            confirmed_by,
        } => run
            .finish(ShardDecision::Confirmed(receipt.generation(), confirmed_by))
            .await
            .is_err(),
        UploadOutcome::Conflict => run.finish(ShardDecision::Conflict).await.is_err(),
        UploadOutcome::Unknown { .. } => {
            run.r.phase = ShardPhase::Unknown;
            run.lock.save(&run.r).await?;
            true
        }
        _ => unreachable!("only a compose result"),
    };
    let proofs = || run.r.shards.iter().filter_map(|s| s.proof.as_ref());
    let digest = if let Some(tree) = tree {
        Some(
            tree.finish(
                &proofs()
                    .flat_map(|p| p.object.iter().copied())
                    .collect::<Vec<_>>(),
            )?,
        )
    } else {
        init.hashed_ahead.map(|h| h.blake3)
    };
    let file_hashes = init.whole_tree.map(|t| {
        let start = run.file.source().offset() / t.part_size();
        proofs()
            .flat_map(|p| p.file.iter().copied())
            .enumerate()
            .map(|(i, h)| (start + i as u64, h))
            .collect()
    });
    let mut report = run.p.report(
        outcome,
        init.prepared.method,
        len,
        digest,
        Origin::File(&run.file),
    )?;
    report.parts_resumed = run.resumed;
    if pending {
        report.cleanup_pending = Some(match report.cleanup_pending.take() {
            Some(CleanupRef::Sidecar(sidecar)) => CleanupRef::GcsJournalAndSidecar {
                journal: name,
                sidecar,
            },
            _ => CleanupRef::GcsJournal(name),
        });
    }
    Ok(SessionRun::Finished(Box::new(SessionOutput {
        report,
        file_hashes,
    })))
}

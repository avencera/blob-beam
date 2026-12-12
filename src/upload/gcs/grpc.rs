//! Connect the ordered upload owner to Storage RPCs and reconcile lost replies

use std::sync::Arc;
use std::sync::atomic::Ordering;

use eyre::{Result, ensure, eyre};

use super::stream::PushStep;
use super::{
    Confirmation, ContentHeader, Crc32c, GcsBucketTarget, GcsObjectTarget, GcsWritePolicy,
    ObjectMetadata, Plan, Publication, UploadOutcome, UploadTarget, Uploader, WRITE_MARKER_NAME,
    WritePrecondition, check_size,
};
use crate::gcs::GcsSnapshot;
use crate::gcs::grpc::Client;
use crate::gcs::grpc::wire::storage::{
    ComposeObjectRequest, Object, ObjectChecksums, ObjectPreconditions, SourceObject,
    WriteObjectSpec,
};
use crate::gcs::grpc::write::{Error, Progress, Window, Write};
use crate::retry::{AttemptError, retry};
use crate::source::Auth;
use crate::transport::ActiveGuard;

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
    ) -> Result<Option<Write>> {
        let spec = WriteObjectSpec {
            resource: Some(self.grpc_object()),
            if_generation_match: self.plan.condition().wire().map(|g| g as i64),
            object_size: size.map(|n| n as i64),
            appendable: (!resumable).then_some(false),
        };
        let result = retry(
            &self.uploader.config().retry,
            |_| self.retries += 1,
            |_| async {
                match client
                    .begin(&self.plan.target.identity().bucket, spec.clone(), resumable)
                    .await
                {
                    Ok(write) => Ok(Some(write)),
                    Err(Error::Conflict) => Ok(None),
                    Err(Error::Attempt(e)) => Err(e),
                }
            },
        )
        .await?;
        Ok(result)
    }

    async fn grpc_data(
        &self,
        write: &mut Write,
        window: &Window,
    ) -> Result<Option<Progress>, Error> {
        let inner = &self.uploader.inner;
        let lane = self.lane.as_ref().and_then(|l| l.requests.as_ref());
        let acquire = inner.transport.request_slot(lane);
        let _slot = if let Some(stop) = &self.stop {
            tokio::select! {
                biased;
                ()=stop.wait_stopped()=>return Ok(None),
                permit=acquire=>permit,
            }
        } else {
            acquire.await
        }
        .map_err(AttemptError::Fatal)?;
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
        write
            .send(
                window,
                Arc::new(move |n| {
                    sent.fetch_add(n, Ordering::Relaxed);
                    uploader.inner.bytes_sent.fetch_add(n, Ordering::Relaxed);
                }),
            )
            .await
            .map(Some)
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
            let result = match step {
                Step::Send => self.grpc_data(write, &window).await,
                Step::Query => write.query(&window).await.map(Some).map_err(Error::Attempt),
            };
            match result {
                Ok(None) => return Ok(PushStep::Interrupted),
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
                Err(Error::Conflict) if !ambiguous => {
                    return Ok(PushStep::Done(UploadOutcome::Conflict));
                }
                Err(Error::Conflict) => break,
                Err(Error::Attempt(AttemptError::Fatal(e))) => {
                    if ambiguous && window.finish.is_some() {
                        break;
                    }
                    return Err(e);
                }
                Err(Error::Attempt(AttemptError::Transient { .. })) => {
                    ambiguous = true;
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
            tokio::time::sleep(retry.delay(failures, None)).await;
        }
        if let Some(crc) = window.finish {
            return self.settle(window.end(), crc).await.map(PushStep::Done);
        }
        Err(eyre!("GCS write checkpoint could not be confirmed"))
    }
}

impl Uploader {
    /// Checks bucket settings for temporary STANDARD objects over gRPC
    ///
    /// This does not test the caller's object permissions
    pub async fn gcs_staging_compatible(&self, bucket: &GcsBucketTarget) -> Result<bool> {
        let grpc = self
            .transport()
            .gcs(&Auth::from(bucket.auth()))
            .await
            .map_err(|e| e.into_report(1))?
            .grpc
            .ok_or_else(|| eyre!("select a GCS gRPC transport"))?;
        let b = retry(
            &self.config().retry,
            |_| {},
            |_| grpc.bucket(bucket.bucket()),
        )
        .await?;
        Ok(b.storage_class == "STANDARD"
            && !b.default_event_based_hold
            && b.encryption.is_none()
            && b.retention_policy.is_none()
            && b.object_retention.is_none()
            && [b.versioning, b.autoclass, b.hierarchical_namespace]
                .into_iter()
                .flatten()
                .all(|s| !s.enabled)
            && b.soft_delete_policy.and_then(|p| p.retention_duration)
                == Some(prost_types::Duration::default()))
    }

    /// Concatenates one to 32 listed generations in order over gRPC, retaining the sources
    ///
    /// The destination must be in the same bucket. The service checks the condition on publication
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
        let publication = Publication::new(self.clone(), plan, metadata, None, None, None).await?;
        let client = publication
            .endpoint
            .grpc
            .as_ref()
            .ok_or_else(|| eyre!("select a GCS gRPC transport"))?;
        let mut size = 0;
        let mut crc = Crc32c::default();
        let mut source_objects = Vec::new();
        for source in sources {
            ensure!(
                &source.identity().bucket == bucket,
                "GCS compose requires a single bucket"
            );
            size += source.stored_size();
            check_size(size)?;
            crc = crc.combine(source.crc32c(), source.stored_size());
            let generation = source.generation().get() as i64;
            source_objects.push(SourceObject {
                name: source.identity().object.to_string(),
                generation,
                object_preconditions: Some(ObjectPreconditions {
                    if_generation_match: Some(generation),
                }),
            });
        }
        let req = ComposeObjectRequest {
            destination: Some(publication.grpc_object()),
            source_objects,
            if_generation_match: condition.wire().map(|g| g as i64),
            object_checksums: Some(ObjectChecksums {
                crc32c: Some(crc.value()),
            }),
            delete_source_objects: Some(false),
        };
        let result = {
            let _slot = self.transport().request_permit().await?;
            client.compose(bucket, req).await
        };
        match result {
            Ok(obj) => publication.grpc_receipt(obj, size, crc),
            Err(Error::Attempt(AttemptError::Transient { .. })) => {
                publication.settle(size, crc).await
            }
            Err(Error::Attempt(AttemptError::Fatal(e))) => Err(e),
            Err(Error::Conflict) => {
                for s in sources {
                    let src = GcsBucketTarget::new(bucket.clone(), target.auth().clone())
                        .object(s.identity().object.clone());
                    super::head(self, &src, Some(s.generation()))
                        .await?
                        .into_found()?
                        .receipt()?
                        .verify(s.stored_size(), s.crc32c())?;
                }
                Ok(UploadOutcome::Conflict)
            }
        }
    }
}

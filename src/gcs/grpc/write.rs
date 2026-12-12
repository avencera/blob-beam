//! Standard, non-appendable writes. A session ID never leaves the RPC owner

use std::sync::Arc;

use bytes::Bytes;
use eyre::{ensure, eyre};
use tokio::sync::Notify;
use tokio_stream::StreamExt;
use tonic::{Code, Status};
use tonic_prost::ProstCodec;

use super::pool::{Lane, PAYLOAD};
use super::wire::status::{BidiWriteObjectRedirectedError, ErrorInfo};
use super::wire::storage::{
    BidiWriteObjectRequest, Bucket, ChecksummedData, ComposeObjectRequest, DeleteObjectRequest,
    FirstMessage, GetBucketRequest, Object, ObjectChecksums, StartResumableWriteRequest,
    TestIamPermissionsRequest, TestIamPermissionsResponse, UploadId, WriteObjectSpec,
    WriteResponse, WriteStatus,
};
use super::{Client, Replay, RpcError, bucket_name, detail, failure, params, path, request};
use crate::checksum::Crc32c;
use crate::gcs::{GcsBucketName, Generation};
use crate::retry::AttemptError;
use crate::source::GcsObject;
use crate::upload::FailureSignal;

pub(crate) enum Error {
    Conflict {
        // AlreadyExists identifies an existing destination under IfAbsent rather than a source guard
        definite_destination: bool,
    },
    // no publication was possible, even on a single-shot request
    Refused(String),
    // QueryWriteStatus after an in-send token refresh was refused without proving publication
    QueryRefused(eyre::Report),
    Attempt(AttemptError),
}

pub(crate) enum QueryError {
    Transient(AttemptError),
    // the status check was refused without proving whether an ambiguous final write published
    Refused(eyre::Report),
    // the service returned a malformed or out-of-window status reply
    Protocol(eyre::Report),
}

impl From<AttemptError> for Error {
    fn from(e: AttemptError) -> Self {
        Self::Attempt(e)
    }
}

fn before_send(error: AttemptError) -> Error {
    match error {
        AttemptError::Transient { reason, .. } => Error::Refused(reason),
        fatal => Error::Attempt(fatal),
    }
}

fn classify(e: RpcError, guarded: bool) -> Error {
    let s = match e {
        RpcError::Local(error) => return before_send(error),
        RpcError::Status(status) => status,
    };
    if s.code() == Code::ResourceExhausted {
        return before_send(failure(s.code()));
    }
    if guarded
        && matches!(s.code(), Code::FailedPrecondition | Code::AlreadyExists)
        && (s.code() == Code::AlreadyExists
            || detail::<ErrorInfo>(&s, "google.rpc.ErrorInfo").is_some_and(|i| {
                matches!(i.reason.as_str(), "conditionNotMet" | "CONDITION_NOT_MET")
            })
            || s.message().trim()
                == "At least one of the pre-conditions you specified did not hold.")
    {
        return Error::Conflict {
            definite_destination: s.code() == Code::AlreadyExists,
        };
    }
    Error::Attempt(failure(s.code()))
}

pub(crate) enum Progress {
    Expired,
    Persisted(u64),
    Complete(Box<Object>),
}

pub(crate) struct Write {
    client: Client,
    bucket: GcsBucketName,
    first: FirstMessage,
    guarded: bool,
    routing: Option<String>,
    confirmed: u64,
}

pub(crate) struct Window {
    pub(crate) data: Bytes,
    pub(crate) first: u64,
    pub(crate) finish: Option<Crc32c>,
}

impl Window {
    pub(crate) fn end(&self) -> u64 {
        self.first + self.data.len() as u64
    }

    fn messages(
        &self,
        first: FirstMessage,
        offset: u64,
    ) -> impl Iterator<Item = BidiWriteObjectRequest> + use<> {
        let mut first = Some(first);
        let mut data = self.data.slice((offset - self.first) as usize..);
        let mut pos = offset;
        let finish = self.finish;
        std::iter::from_fn(move || {
            if data.is_empty() && first.is_none() {
                return None;
            }
            let content = data.split_to(data.len().min(PAYLOAD));
            let crc32c = Some(Crc32c::of(&content).value());
            let last = data.is_empty();
            let write_offset = pos as i64;
            pos += content.len() as u64;
            Some(BidiWriteObjectRequest {
                first_message: first.take(),
                write_offset,
                checksummed_data: Some(ChecksummedData { content, crc32c }),
                object_checksums: finish.filter(|_| last).map(|c| ObjectChecksums {
                    crc32c: Some(c.value()),
                }),
                state_lookup: last && finish.is_none(),
                flush: last && finish.is_none(),
                finish_write: last && finish.is_some(),
            })
        })
    }
}

// match the HTTP policy probe for a missing or unreadable bucket
fn policy_reply<T>(reply: Result<T, RpcError>) -> Result<Option<T>, AttemptError> {
    match reply {
        Ok(value) => Ok(Some(value)),
        Err(RpcError::Status(s)) if matches!(s.code(), Code::PermissionDenied | Code::NotFound) => {
            Ok(None)
        }
        Err(e) => Err(e.attempt()),
    }
}

impl Client {
    pub(crate) async fn begin(
        &self,
        bucket: &GcsBucketName,
        spec: WriteObjectSpec,
        resumable: bool,
    ) -> Result<Write, Error> {
        let guarded = spec.if_generation_match.is_some();
        let first = if resumable {
            let req = StartResumableWriteRequest {
                write_object_spec: Some(spec),
            };
            let id: UploadId = self
                .unary(bucket, "StartResumableWrite", Replay::Rejected, req)
                .await
                .map_err(|e| classify(e, guarded))?;
            if id.upload_id.is_empty() {
                return Err(AttemptError::fatal(eyre!("GCS omitted upload ID")).into());
            }
            FirstMessage::UploadId(id.upload_id)
        } else {
            FirstMessage::Spec(Box::new(spec))
        };
        Ok(Write {
            client: self.clone(),
            bucket: bucket.clone(),
            first,
            guarded,
            routing: None,
            confirmed: 0,
        })
    }

    pub(crate) async fn delete(
        &self,
        id: &GcsObject,
        generation: Generation,
        guard: Option<Generation>,
    ) -> Result<(), AttemptError> {
        let generation = generation.get() as i64;
        let req = DeleteObjectRequest {
            bucket: bucket_name(&id.bucket),
            object: id.object.to_string(),
            generation,
            if_generation_match: guard.map(|g| g.get() as i64),
        };
        match self
            .unary(&id.bucket, "DeleteObject", Replay::Rejected, req)
            .await
        {
            Ok(()) => Ok(()),
            Err(RpcError::Status(e)) if e.code() == Code::NotFound => Ok(()),
            Err(e) => Err(e.attempt()),
        }
    }

    pub(crate) async fn permits(
        &self,
        bucket: &GcsBucketName,
        required: &[&str],
    ) -> Result<bool, AttemptError> {
        let request = TestIamPermissionsRequest {
            resource: bucket_name(bucket),
            permissions: required.iter().map(|p| (*p).to_owned()).collect(),
        };
        let reply: Option<TestIamPermissionsResponse> = policy_reply(
            self.unary(bucket, "TestIamPermissions", Replay::Read, request)
                .await,
        )?;
        Ok(reply.is_some_and(|reply| {
            required
                .iter()
                .all(|name| reply.permissions.iter().any(|p| p == name))
        }))
    }

    pub(crate) async fn bucket(
        &self,
        bucket: &GcsBucketName,
    ) -> Result<Option<Bucket>, AttemptError> {
        let name = bucket_name(bucket);
        let r: Option<Bucket> = policy_reply(
            self.unary(
                bucket,
                "GetBucket",
                Replay::Read,
                GetBucketRequest { name: name.clone() },
            )
            .await,
        )?;
        if r.as_ref()
            .is_some_and(|b| b.name != name || b.storage_class.is_empty())
        {
            return Err(AttemptError::fatal(eyre!("invalid GCS bucket metadata")));
        }
        Ok(r)
    }

    pub(crate) async fn compose(
        &self,
        bucket: &GcsBucketName,
        req: ComposeObjectRequest,
    ) -> Result<Object, Error> {
        let guarded = req.if_generation_match.is_some();
        self.unary(bucket, "ComposeObject", Replay::publication(guarded), req)
            .await
            .map_err(|e| classify(e, guarded))
    }
}

impl Write {
    pub(crate) fn resumable(&self) -> bool {
        matches!(self.first, FirstMessage::UploadId(_))
    }

    pub(crate) async fn cancel(&self) -> Result<(), AttemptError> {
        let FirstMessage::UploadId(id) = &self.first else {
            return Ok(());
        };
        match self
            .client
            .unary(
                &self.bucket,
                "CancelResumableWrite",
                Replay::Rejected,
                UploadId {
                    upload_id: id.clone(),
                },
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(RpcError::Status(s)) if s.code() == Code::NotFound => Ok(()),
            Err(e) => Err(e.attempt()),
        }
    }

    fn accept(&mut self, status: WriteStatus, window: &Window) -> eyre::Result<Progress> {
        match status {
            WriteStatus::PersistedSize(n) => {
                let next = u64::try_from(n)?;
                ensure!(
                    (self.confirmed..=window.end()).contains(&next),
                    "GCS offset outside replay window"
                );
                self.confirmed = next;
                Ok(Progress::Persisted(next))
            }
            WriteStatus::Resource(obj) => {
                ensure!(window.finish.is_some(), "GCS published an incomplete write");
                Ok(Progress::Complete(obj))
            }
        }
    }

    pub(crate) async fn query(&mut self, window: &Window) -> Result<Progress, QueryError> {
        let FirstMessage::UploadId(id) = &self.first else {
            unreachable!("only resumable writes have status")
        };
        let result = self
            .client
            .unary(
                &self.bucket,
                "QueryWriteStatus",
                Replay::Read,
                UploadId {
                    upload_id: id.clone(),
                },
            )
            .await;
        let r: WriteResponse = match result {
            Ok(reply) => reply,
            Err(RpcError::Status(s)) if s.code() == Code::NotFound => return Ok(Progress::Expired),
            Err(e) => {
                return Err(match e.attempt() {
                    error @ AttemptError::Transient { .. } => QueryError::Transient(error),
                    AttemptError::Fatal(error) => QueryError::Refused(error),
                });
            }
        };
        let status = r
            .write_status
            .ok_or_else(|| QueryError::Protocol(eyre!("missing GCS write status")))?;
        self.accept(status, window).map_err(QueryError::Protocol)
    }

    pub(crate) async fn send(
        &mut self,
        window: &Window,
        count: Arc<dyn Fn(u64) + Send + Sync>,
        stop: Option<&FailureSignal>,
        retries: &mut u32,
    ) -> Result<Option<Progress>, Error> {
        let mut client = self.client.clone();
        let mut token = client.token().await.map_err(before_send)?;
        let mut refreshed = false;
        let mut redirects = 0;
        let mut dispatched = 0u32;
        loop {
            if stop.is_some_and(FailureSignal::is_stopped) {
                return Ok(None);
            }
            let route = params(&self.bucket, true, self.routing.as_deref());
            let acquire = client.acquire(Lane::Data, &self.bucket, "BidiWriteObject", &route);
            let mut call = if let Some(stop) = stop {
                tokio::select! {
                    biased;
                    () = stop.wait_stopped() => return Ok(None),
                    acquired = acquire => acquired,
                }
            } else {
                acquire.await
            }
            .map_err(before_send)?;
            let ready = if let Some(stop) = stop {
                tokio::select! {
                    biased;
                    () = stop.wait_stopped() => return Ok(None),
                    result = client.ready(&mut call.grpc) => result,
                }
            } else {
                client.ready(&mut call.grpc).await
            };
            ready.map_err(before_send)?;
            if stop.is_some_and(FailureSignal::is_stopped) {
                return Ok(None);
            }
            if dispatched > 0 {
                *retries += 1;
            }
            dispatched += 1;
            call.start(true);
            let actual = call.route();
            let metrics = client.pool.metrics.clone();
            let progress = count.clone();
            let activity = Arc::new(Notify::new());
            let sent = activity.clone();
            let start = if self.resumable() { self.confirmed } else { 0 };
            let messages =
                tokio_stream::iter(window.messages(self.first.clone(), start)).map(move |msg| {
                    if let Some(data) = &msg.checksummed_data {
                        metrics.write(actual, data.content.len() as u64);
                        progress(data.content.len() as u64);
                        sent.notify_one();
                    }
                    msg
                });
            let req = request(messages, &route, token.as_ref());
            let mut last = None;
            let result = {
                let transfer = async {
                    let mut replies = call
                        .grpc
                        .streaming(
                            req,
                            path("BidiWriteObject"),
                            ProstCodec::<_, WriteResponse>::default(),
                        )
                        .await
                        .map_err(RpcError::Status)?
                        .into_inner();
                    while let Some(reply) = replies.message().await.map_err(RpcError::Status)? {
                        if matches!(last, Some(Progress::Complete(_))) {
                            return Err(AttemptError::fatal(eyre!("extra write reply")).into());
                        }
                        if let Some(status) = reply.write_status {
                            last = Some(self.accept(status, window).map_err(AttemptError::Fatal)?);
                            activity.notify_one();
                        }
                    }
                    if let Ok(Some(metadata)) = replies.trailers().await {
                        call.report(&metadata)
                    }
                    Ok::<_, RpcError>(())
                };
                // servers may withhold headers until the last frame of the window
                tokio::pin!(transfer);
                loop {
                    tokio::select! {
                        result = &mut transfer => break result,
                        () = activity.notified() => continue,
                        () = tokio::time::sleep(client.pool.timeout) =>
                            break Err(RpcError::Status(Status::deadline_exceeded("GCS write stalled"))),
                    }
                }
            };
            drop(call.permit);
            if call.backend.is_some()
                && let Err(RpcError::Status(s)) = &result
            {
                log::debug!(target:"blob_beam::directpath","write {}",s.code() as i32);
            }
            if let Some(backend) = &call.backend
                && let Err(RpcError::Status(s)) = &result
                && (super::transient(s.code()) || s.code() == Code::Unauthenticated)
            {
                backend.failed(s.code())
            }
            match result {
                Ok(()) => {
                    return last.map(Some).ok_or_else(|| {
                        Error::Attempt(AttemptError::transient("missing GCS write reply"))
                    });
                }
                Err(RpcError::Status(_)) if matches!(last, Some(Progress::Complete(_))) => {
                    return Err(AttemptError::transient("lost GCS write trailers").into());
                }
                Err(RpcError::Status(s)) if s.code() == Code::Unauthenticated => {
                    let replacement = if call.backend.is_some() {
                        let replay = Replay::publication(self.guarded && last.is_none());
                        if client.pool.strict || (!self.resumable() && !replay.permits(s.code())) {
                            return Err(classify(RpcError::Status(s), self.guarded));
                        }
                        // retain the generation guard or reconcile the session before changing routes
                        self.client.direct = None;
                        client.direct = None;
                        self.routing = None;
                        client.token().await
                    } else {
                        if refreshed {
                            return Err(classify(RpcError::Status(s), self.guarded));
                        }
                        refreshed = true;
                        // never replay an unguarded single-shot TLS publication onto ALTS
                        if !self.resumable() && !self.guarded {
                            self.client.direct = None;
                            client.direct = None;
                        }
                        client.refresh(token.as_ref()).await
                    };
                    if self.resumable() {
                        replacement?;
                        // bytes may have persisted without a checkpoint reply; query before resending
                        match self.query(window).await {
                            Ok(Progress::Persisted(offset))
                                if window.finish.is_none() && offset == window.end() =>
                            {
                                return Ok(Some(Progress::Persisted(offset)));
                            }
                            Ok(Progress::Persisted(_)) => {
                                // the status request may itself have refreshed the TLS token
                                token = client.token().await?;
                            }
                            Ok(progress) => return Ok(Some(progress)),
                            Err(QueryError::Transient(e)) => return Err(Error::Attempt(e)),
                            Err(QueryError::Refused(e)) => return Err(Error::QueryRefused(e)),
                            Err(QueryError::Protocol(e)) => {
                                return Err(Error::Attempt(AttemptError::Fatal(e)));
                            }
                        }
                    } else {
                        token = replacement.map_err(before_send)?;
                    }
                }
                Err(RpcError::Status(s))
                    if s.code() == Code::Aborted
                        && redirects < 3
                        && (last.is_none() || self.resumable()) =>
                {
                    let Some(r) = detail::<BidiWriteObjectRedirectedError>(
                        &s,
                        "google.storage.v2.BidiWriteObjectRedirectedError",
                    )
                    .filter(|r| {
                        r.write_handle.is_none()
                            && r.generation.is_none()
                            && r.routing_token.as_ref().is_some_and(|t| !t.is_empty())
                    }) else {
                        return Err(failure(Code::Aborted).into());
                    };
                    self.routing = r.routing_token;
                    redirects += 1;
                    if window.finish.is_none() && self.confirmed == window.end() {
                        return Ok(Some(Progress::Persisted(self.confirmed)));
                    }
                }
                Err(RpcError::Status(s))
                    if last.is_some() && s.code() == Code::ResourceExhausted =>
                {
                    return Err(failure(s.code()).into());
                }
                Err(e) => return Err(classify(e, self.guarded)),
            }
        }
    }
}

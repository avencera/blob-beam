//! Storage v2 contracts on a local tonic service

#[path = "gcs_grpc_live.rs"]
pub(super) mod live;
#[path = "../../src/gcs/grpc/wire/status.rs"]
mod status;
#[path = "../../src/gcs/grpc/wire/storage.rs"]
mod storage;

use std::convert::Infallible;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use blob_beam::checksum::Crc32c;
use blob_beam::engine::{BytesSink, SinkJob, SinkVerification};
use blob_beam::gcs::{GcsBucketTarget, GcsSelection, GcsTransportMode, Generation};
use blob_beam::gcs_auth::{BearerAuth, GcsAuth, GcsTokenProvider, MetadataServer};
use blob_beam::upload::{
    self, DeleteTarget, GcsWritePolicy, ObjectMetadata, StreamDigest, StreamPartSize,
    UploadOutcome, UploadTarget, Uploader, WritePrecondition, WriterJob,
};
use blob_beam::{Blake3Hex, Fetcher, SourceResolver, Transport};
use bytes::Bytes;
use futures::future::BoxFuture;
use hyper::body::Incoming;
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tonic::server::{Grpc, StreamingService};
use tonic::{Code, Request, Response, Status, Streaming};
use tonic_prost::ProstCodec;

use crate::{mock_gcp::MockGcp, mock_gcs, support};
use storage::{
    BidiReadObjectRequest, BidiReadObjectResponse, BidiWriteObjectRequest, Bucket, ChecksummedData,
    ComposeObjectRequest, ContentRange, DeleteObjectRequest, FirstMessage, GetBucketRequest,
    GetObjectRequest, Handle, ListObjectsRequest, ListObjectsResponse, Object, ObjectChecksums,
    ObjectRangeData, ReadObjectRequest, ReadObjectResponse, SoftDeletePolicy,
    StartResumableWriteRequest, UploadId, WriteResponse, WriteStatus,
};

type Replies<T> = Vec<Result<T, Status>>;
struct Method<F, R>(Option<F>, PhantomData<R>, bool);

impl<M, R, F> StreamingService<M> for Method<F, R>
where
    M: Message + Default + 'static,
    R: Message + 'static,
    F: FnOnce(Vec<M>) -> Replies<R> + Send + 'static,
{
    type Response = R;
    type ResponseStream = tokio_stream::Iter<std::vec::IntoIter<Result<R, Status>>>;
    type Future = BoxFuture<'static, Result<Response<Self::ResponseStream>, Status>>;
    fn call(&mut self, request: Request<Streaming<M>>) -> Self::Future {
        let serve = self.0.take().unwrap();
        let paced = self.2;
        Box::pin(async move {
            let mut input = request.into_inner();
            let mut messages = Vec::new();
            while let Some(item) = input.message().await? {
                if paced && messages.len() < 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(750)).await;
                }
                messages.push(item);
            }
            Ok(Response::new(tokio_stream::iter(serve(messages))))
        })
    }
}

async fn rpc<M: Message + Default + 'static, R: Message + 'static>(
    req: http::Request<Incoming>,
    f: impl FnOnce(Vec<M>) -> Replies<R> + Send + 'static,
) -> http::Response<tonic::body::Body> {
    let paced = req.extensions().get::<Paced>().is_some();
    Grpc::new(ProstCodec::<R, M>::default())
        .streaming(Method(Some(f), PhantomData, paced), req)
        .await
}

fn rich(code: Code, name: &str, details: impl Message) -> Status {
    let status = status::Status {
        code: code as i32,
        details: vec![prost_types::Any {
            type_url: format!("type.googleapis.com/{name}"),
            value: details.encode_to_vec(),
        }],
    };
    Status::with_details(code, "SECRET", status.encode_to_vec().into())
}

#[derive(Default)]
struct State {
    calls: Vec<String>,
    composed: Option<Object>,
    compose_attempts: usize,
    cancel_attempts: usize,
    spec: Option<storage::WriteObjectSpec>,
    offsets: Vec<i64>,
    persisted: Vec<u8>,
    auth: Vec<String>,
}

const BUCKET: &str = "projects/_/buckets/bucket";
const SIZE: usize = 150_123;
fn body() -> Bytes {
    support::data(SIZE, 42).into()
}
fn checksums(data: &[u8]) -> ObjectChecksums {
    ObjectChecksums {
        crc32c: Some(Crc32c::of(data).value()),
    }
}
fn data(content: Bytes) -> ChecksummedData {
    ChecksummedData {
        crc32c: checksums(&content).crc32c,
        content,
    }
}
fn object(name: &str) -> Object {
    Object {
        name: name.into(),
        bucket: BUCKET.into(),
        generation: 17,
        size: SIZE as i64,
        checksums: Some(checksums(&body())),
        ..Default::default()
    }
}
fn offset(n: i64) -> WriteResponse {
    WriteResponse {
        write_status: Some(WriteStatus::PersistedSize(n)),
    }
}

#[derive(Clone)]
struct Paced;

async fn serve(
    mut req: http::Request<Incoming>,
    state: Arc<Mutex<State>>,
) -> Result<http::Response<tonic::body::Body>, Infallible> {
    let method = req
        .uri()
        .path()
        .strip_prefix("/google.storage.v2.Storage/")
        .unwrap()
        .to_owned();
    let route = req.headers()["x-goog-request-params"]
        .to_str()
        .unwrap()
        .to_owned();
    let base = if method.starts_with("Bidi") {
        "bucket=projects/_/buckets/bucket"
    } else {
        "bucket=projects%2F_%2Fbuckets%2Fbucket"
    };
    assert!(
        route == base || route.starts_with(&format!("{base}&routing_token=")),
        "unexpected routing header: {route}"
    );
    {
        let mut state = state.lock().unwrap();
        state.calls.push(method.clone());
        if let Some(auth) = req.headers().get("authorization") {
            state.auth.push(auth.to_str().unwrap().to_owned());
        }
    }
    Ok(match method.as_str() {
        "GetObject" => {
            rpc(req, move |v: Vec<GetObjectRequest>| {
                let r = &v[0];
                assert_eq!(r.bucket, BUCKET);
                let mut obj = object(&r.object);
                match r.object.as_str() {
                    "empty" => {
                        obj.size = 0;
                        obj.checksums = Some(checksums(&[]));
                    }
                    "pinned" => assert_eq!((r.generation, r.if_generation_match), (17, None)),
                    "source" if r.generation == 17 => {
                        assert_eq!(r.if_generation_match, None);
                        if state.lock().unwrap().composed.as_ref().is_some_and(|d| {
                            matches!(
                                d.name.as_str(),
                                "missing-source" | "conflict-missing-source"
                            )
                        }) {
                            return vec![Err(Status::not_found("gone"))];
                        }
                    }
                    "source" => assert_eq!((r.generation, r.if_generation_match), (0, Some(17))),
                    "committed" | "query-denied-published" => {
                        obj = state.lock().unwrap().composed.clone().unwrap()
                    }
                    "query-denied-unknown" => {
                        return vec![Err(Status::permission_denied("SECRET"))];
                    }
                    "query-unauth" => {
                        return vec![Err(Status::unauthenticated("SECRET"))];
                    }
                    _ => {}
                }
                if r.object == "whole-crc" {
                    obj.checksums = Some(checksums(b"bad"));
                }
                vec![Ok(obj)]
            })
            .await
        }
        "ReadObject" => {
            rpc(req, move |v: Vec<ReadObjectRequest>| {
                let r = &v[0];
                if r.object == "pinned" {
                    assert_eq!((r.generation, r.if_generation_match), (17, None));
                } else {
                    assert_eq!((r.generation, r.if_generation_match), (0, Some(17)));
                }
                if r.object == "refresh-read" && state.lock().unwrap().calls.len() == 2 {
                    return vec![Err(Status::unauthenticated("SECRET"))];
                }
                let start = r.read_offset;
                if start > 0 && r.object == "denied" {
                    return vec![Err(Status::permission_denied("SECRET"))];
                }
                if start > 0 && r.object == "stale" {
                    return vec![Err(Status::failed_precondition("changed"))];
                }
                let end = start + r.read_limit;
                let mut metadata = object(&r.object);
                if r.object == "generation" {
                    metadata.generation = 18;
                }
                if r.object == "whole-crc" {
                    metadata.checksums = Some(checksums(b"bad"));
                }
                let mut chunk = data(body().slice(start as usize..end as usize));
                if r.object == "bad-crc" {
                    chunk.crc32c = Some(0);
                }
                let mut replies = vec![Ok(ReadObjectResponse {
                    metadata: Some(metadata),
                    content_range: Some(ContentRange {
                        start,
                        end,
                        complete_length: SIZE as i64,
                    }),
                    checksummed_data: Some(chunk),
                    ..Default::default()
                })];
                if r.object == "trailers" {
                    replies.push(Err(Status::permission_denied("SECRET")));
                }
                replies
            })
            .await
        }
        "BidiReadObject" => {
            rpc(req, move |mut v: Vec<BidiReadObjectRequest>| {
                let r = v.pop().unwrap();
                let spec = r.read_object_spec.unwrap();
                assert_eq!(spec.if_generation_match, Some(17));
                let key = spec.object.as_str();
                if key == "refresh-read" && state.lock().unwrap().calls.len() == 2 {
                    return vec![Err(Status::unauthenticated("SECRET"))];
                }
                let resumed = r.read_ranges[0].read_offset > 0;
                let errors = match key {
                    "mixed" => Some([Code::Unavailable, Code::OutOfRange]),
                    "stale-denied" if resumed => Some([Code::OutOfRange, Code::PermissionDenied]),
                    "stale-auth" if resumed => Some([Code::OutOfRange, Code::Unauthenticated]),
                    "aborted" if resumed => return vec![Err(Status::aborted("SECRET"))],
                    _ => None,
                };
                if let Some(errors) = errors {
                    let read_range_errors = errors
                        .into_iter()
                        .enumerate()
                        .map(|(i, c)| status::ReadRangeError {
                            read_id: i as i64 + 1,
                            status: Some(status::Status {
                                code: c as i32,
                                details: vec![],
                            }),
                        })
                        .collect();
                    return vec![Err(rich(
                        Code::InvalidArgument,
                        "google.storage.v2.BidiReadObjectError",
                        status::BidiReadObjectError { read_range_errors },
                    ))];
                }
                if key == "error-id" {
                    return vec![Err(rich(
                        Code::InvalidArgument,
                        "google.storage.v2.BidiReadObjectError",
                        status::BidiReadObjectError {
                            read_range_errors: vec![status::ReadRangeError {
                                read_id: 99,
                                status: None,
                            }],
                        },
                    ))];
                }
                if matches!(key, "redirect" | "partial") {
                    if spec.routing_token.is_none() {
                        let mut prefix = Vec::new();
                        if key == "partial" {
                            let first = r.read_ranges[0];
                            let bytes = body().slice(..first.read_length as usize);
                            prefix.push(Ok(BidiReadObjectResponse {
                                metadata: Some(object(key)),
                                object_data_ranges: vec![ObjectRangeData {
                                    read_range: Some(first),
                                    checksummed_data: Some(data(bytes)),
                                    range_end: true,
                                }],
                                ..Default::default()
                            }));
                        }
                        prefix.push(Err(rich(
                            Code::Aborted,
                            "google.storage.v2.BidiReadObjectRedirectedError",
                            status::BidiReadObjectRedirectedError {
                                routing_token: Some("SECRET+/".into()),
                                read_handle: Some(Handle {
                                    handle: Bytes::from_static(b"handle"),
                                }),
                            },
                        )));
                        return prefix;
                    }
                    if key == "partial" {
                        assert_eq!(r.read_ranges[0].read_id, 2);
                        assert_eq!(r.read_ranges.len(), 7);
                    }
                    assert_eq!(spec.read_handle.unwrap().handle.as_ref(), b"handle");
                    assert!(route.ends_with("&routing_token=SECRET%2B%2F"));
                }
                let mut replies = vec![Ok(BidiReadObjectResponse {
                    metadata: Some(object(key)),
                    ..Default::default()
                })];
                let blob = body();
                for pass in 0..2 {
                    for range in r.read_ranges.iter().rev() {
                        let mut range = *range;
                        let split = range.read_length / 2;
                        if pass == 0 {
                            range.read_length = split;
                        } else {
                            range.read_offset += split;
                            range.read_length -= split;
                        }
                        let start = range.read_offset as usize;
                        let bytes = blob.slice(start..start + range.read_length as usize);
                        if key == "bad-id" {
                            range.read_id = 0;
                        }
                        if key == "gap" {
                            range.read_offset += 1;
                        }
                        let entry = ObjectRangeData {
                            read_range: Some(range),
                            checksummed_data: Some(data(bytes)),
                            range_end: pass == 1,
                        };
                        replies.push(Ok(BidiReadObjectResponse {
                            object_data_ranges: vec![entry],
                            ..Default::default()
                        }));
                    }
                }
                replies
            })
            .await
        }
        "GetBucket" => {
            rpc(req, move |v: Vec<GetBucketRequest>| {
                let enabled = state.lock().unwrap().calls.len() > 1;
                let retention = Bucket::decode(&[0x8a, 2, 2, 8, u8::from(enabled)][..]).unwrap();
                vec![Ok(Bucket {
                    name: v[0].name.clone(),
                    storage_class: "STANDARD".into(),
                    soft_delete_policy: Some(SoftDeletePolicy {
                        retention_duration: Some(Default::default()),
                    }),
                    ..retention
                })]
            })
            .await
        }
        "ListObjects" => {
            rpc(req, |v: Vec<ListObjectsRequest>| {
                assert_eq!(v[0].parent, BUCKET);
                if v[0].page_token.is_empty() {
                    vec![Ok(ListObjectsResponse {
                        objects: vec![],
                        next_page_token: "+/=".into(),
                    })]
                } else {
                    assert_eq!(v[0].page_token, "+/=");
                    vec![Ok(ListObjectsResponse {
                        objects: vec![object("source")],
                        ..Default::default()
                    })]
                }
            })
            .await
        }
        "ComposeObject" => {
            rpc(req, move |mut v: Vec<ComposeObjectRequest>| {
                let r = v.pop().unwrap();
                assert_eq!(r.if_generation_match, Some(0));
                assert_eq!(
                    r.source_objects[0]
                        .object_preconditions
                        .unwrap()
                        .if_generation_match,
                    Some(17)
                );
                assert_eq!(r.source_objects[0].generation, 17);
                let mut dest = r.destination.unwrap();
                dest.generation = 18;
                dest.size = SIZE as i64;
                dest.checksums = r.object_checksums;
                let mut s = state.lock().unwrap();
                s.compose_attempts += 1;
                if dest.name == "throttled" && s.compose_attempts == 1 {
                    return vec![Err(Status::resource_exhausted("SECRET"))];
                }
                if r.if_generation_match == Some(0) && s.composed.is_some() {
                    return vec![Err(Status::already_exists("conflict"))];
                }
                s.composed = Some(dest.clone());
                match dest.name.as_str() {
                    "conflict" | "missing-source" => vec![Err(Status::failed_precondition(
                        "At least one of the pre-conditions you specified did not hold.",
                    ))],
                    "conflict-missing-source" => vec![Err(Status::already_exists("conflict"))],
                    "committed" | "lost" => vec![Err(Status::unavailable("reset"))],
                    _ => vec![Ok(dest)],
                }
            })
            .await
        }
        "DeleteObject" => {
            rpc(req, |v: Vec<DeleteObjectRequest>| {
                assert_eq!(v[0].generation, 18);
                if v[0].if_generation_match.is_some() {
                    return vec![Err(Status::failed_precondition("newer live generation"))];
                }
                vec![Ok(())]
            })
            .await
        }
        "StartResumableWrite" => {
            rpc(req, move |mut v: Vec<StartResumableWriteRequest>| {
                let mut s = state.lock().unwrap();
                s.spec = v.pop().unwrap().write_object_spec;
                vec![Ok(UploadId {
                    upload_id: "SECRET".into(),
                })]
            })
            .await
        }
        "QueryWriteStatus" => {
            rpc(req, move |v: Vec<UploadId>| {
                assert!(v[0].upload_id == "SECRET");
                let s = state.lock().unwrap();
                let name = s
                    .spec
                    .as_ref()
                    .unwrap()
                    .resource
                    .as_ref()
                    .unwrap()
                    .name
                    .as_str();
                if name == "gone" {
                    return vec![Err(Status::not_found("expired"))];
                }
                if matches!(
                    name,
                    "query-denied-published"
                        | "query-denied-unknown"
                        | "nonfinal-query-denied"
                        | "retry-cancel"
                ) {
                    return vec![Err(Status::permission_denied("SECRET"))];
                }
                if name == "query-unauth" {
                    return vec![Err(Status::unauthenticated("SECRET"))];
                }
                if name == "query-missing-status" {
                    return vec![Ok(WriteResponse::default())];
                }
                let n = if matches!(name, "regress" | "final-regress") {
                    0
                } else {
                    s.persisted.len() as i64
                };
                vec![Ok(offset(n))]
            })
            .await
        }
        "CancelResumableWrite" => {
            rpc(req, move |v: Vec<UploadId>| {
                assert!(v[0].upload_id == "SECRET");
                let mut s = state.lock().unwrap();
                s.cancel_attempts += 1;
                let name = s
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.resource.as_ref())
                    .map(|o| o.name.as_str());
                if name == Some("retry-cancel") && s.cancel_attempts == 1 {
                    return vec![Err(Status::unavailable("transient cancel failure"))];
                }
                vec![Ok(())]
            })
            .await
        }
        "BidiWriteObject" => {
            let stall = {
                let s = state.lock().unwrap();
                let key = s
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.resource.as_ref())
                    .map(|o| o.name.as_str());
                if key == Some("paced") {
                    req.extensions_mut().insert(Paced);
                }
                key == Some("stall") && !s.calls.iter().any(|c| c == "QueryWriteStatus")
            };
            if stall {
                std::future::pending::<()>().await;
            }
            rpc(req, move |v: Vec<BidiWriteObjectRequest>| {
                let mut s = state.lock().unwrap();
                match v[0].first_message.as_ref().unwrap() {
                    FirstMessage::Spec(spec) => s.spec = Some(*spec.clone()),
                    FirstMessage::UploadId(id) => assert!(id == "SECRET"),
                }
                let spec = s.spec.clone().unwrap();
                let mut obj = spec.resource.unwrap();
                match obj.name.as_str() {
                    "throttled" if s.calls.len() == 1 => {
                        return vec![Err(Status::resource_exhausted("SECRET"))];
                    }
                    "retry-conflict" if !s.calls.iter().any(|c| c == "QueryWriteStatus") => {
                        return vec![Err(Status::unavailable("reset"))];
                    }
                    "retry-conflict" => {
                        return vec![Err(Status::failed_precondition(
                            "At least one of the pre-conditions you specified did not hold.",
                        ))];
                    }
                    "checkpoint-redirect" if !s.offsets.is_empty() => {
                        assert!(route.ends_with("&routing_token=SECRET%2B%2F"))
                    }
                    "refresh" if s.auth.len() == 1 => {
                        return vec![Err(Status::unauthenticated("SECRET"))];
                    }
                    "conflict" => {
                        return vec![Err(rich(
                            Code::FailedPrecondition,
                            "google.rpc.ErrorInfo",
                            status::ErrorInfo {
                                reason: "conditionNotMet".into(),
                            },
                        ))];
                    }
                    "native-conflict" => {
                        return vec![Err(Status::failed_precondition(
                            "At least one of the pre-conditions you specified did not hold.",
                        ))];
                    }
                    "unrelated" => return vec![Err(Status::failed_precondition("SECRET"))],
                    "appendable" => {
                        return vec![Err(rich(
                            Code::Aborted,
                            "google.storage.v2.BidiWriteObjectRedirectedError",
                            status::BidiWriteObjectRedirectedError {
                                routing_token: Some("SECRET".into()),
                                generation: Some(17),
                                ..Default::default()
                            },
                        ))];
                    }
                    "redirect" if !route.contains("routing_token") => {
                        return vec![Err(rich(
                            Code::Aborted,
                            "google.storage.v2.BidiWriteObjectRedirectedError",
                            status::BidiWriteObjectRedirectedError {
                                routing_token: Some("SECRET+/".into()),
                                ..Default::default()
                            },
                        ))];
                    }
                    "redirect" => assert!(route.ends_with("&routing_token=SECRET%2B%2F")),
                    _ => {}
                }
                for (i, msg) in v.iter().enumerate() {
                    assert_eq!(msg.first_message.is_some(), i == 0);
                    assert_eq!(msg.write_offset as usize, s.persisted.len());
                    s.offsets.push(msg.write_offset);
                    let chunk = msg.checksummed_data.as_ref().unwrap();
                    assert!(chunk.content.len() <= 2 << 20);
                    assert_eq!(chunk.crc32c, checksums(&chunk.content).crc32c);
                    s.persisted.extend_from_slice(&chunk.content);
                    if obj.name == "checkpoint-redirect" && s.offsets.len() == 1 {
                        return vec![
                            Ok(offset(s.persisted.len() as i64)),
                            Err(rich(
                                Code::Aborted,
                                "google.storage.v2.BidiWriteObjectRedirectedError",
                                status::BidiWriteObjectRedirectedError {
                                    routing_token: Some("SECRET+/".into()),
                                    ..Default::default()
                                },
                            )),
                        ];
                    }
                    if msg.finish_write && obj.name == "query-denied-published" {
                        obj.size = s.persisted.len() as i64;
                        obj.generation = 19;
                        obj.checksums = msg.object_checksums;
                        s.composed = Some(obj);
                        return vec![Err(Status::unavailable("reset"))];
                    }
                    if msg.finish_write
                        && matches!(
                            obj.name.as_str(),
                            "final-regress"
                                | "gone"
                                | "query-denied-unknown"
                                | "query-unauth"
                                | "query-missing-status"
                        )
                    {
                        return vec![Err(Status::unavailable("reset"))];
                    }
                    if matches!(obj.name.as_str(), "nonfinal-query-denied" | "retry-cancel")
                        && s.offsets.len() == 1
                    {
                        return vec![Err(Status::unavailable("reset"))];
                    }
                    if obj.name == "silent-unauth" && s.offsets.len() == 1 {
                        return vec![Err(Status::unauthenticated("SECRET"))];
                    }
                    if obj.name == "expired" && s.offsets.len() == 1 {
                        return vec![
                            Ok(offset(s.persisted.len() as i64)),
                            Err(Status::unauthenticated("SECRET")),
                        ];
                    }
                    if matches!(obj.name.as_str(), "reset" | "regress") && s.offsets.len() == 1 {
                        return vec![
                            Ok(offset(s.persisted.len() as i64)),
                            Err(Status::unavailable("SECRET")),
                        ];
                    }
                    if msg.finish_write {
                        assert_eq!(i + 1, v.len());
                        assert_eq!(
                            msg.object_checksums.unwrap().crc32c,
                            checksums(&s.persisted).crc32c
                        );
                        obj.size = s.persisted.len() as i64;
                        obj.generation = 19;
                        obj.checksums = msg.object_checksums;
                        assert!(obj.metadata.contains_key("blob-beam-write"));
                        let extra = obj.name == "extra";
                        let lost = obj.name == "lost";
                        let mut result = vec![Ok(WriteResponse {
                            write_status: Some(WriteStatus::Resource(Box::new(obj))),
                        })];
                        if extra {
                            result.push(Ok(offset(0)));
                        }
                        if lost {
                            result.push(Err(Status::unavailable("SECRET")));
                        }
                        return result;
                    }
                }
                assert!(v.last().unwrap().flush && v.last().unwrap().state_lookup);
                vec![Ok(offset(s.persisted.len() as i64))]
            })
            .await
        }
        _ => panic!("unexpected method {method}"),
    })
}

async fn server() -> (SocketAddr, Arc<Mutex<State>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(State::default()));
    let shared = state.clone();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            socket.set_nodelay(true).unwrap();
            let state = shared.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req| serve(req, state.clone()));
                let _ = http2::Builder::new(TokioExecutor::new())
                    .initial_stream_window_size(256 << 10)
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
    });
    (addr, state)
}

#[tokio::test]
async fn interleaved_ranges_match_http_and_reject_corruption() {
    let (addr, state) = server().await;
    let dir = tempfile::tempdir().unwrap();
    let http =
        mock_gcs::server(|req| Some(mock_gcs::object(req, &body(), 17, Crc32c::of(&body())))).await;
    let reference = mock_gcs::job("file", &dir.path().join("http"), None);
    mock_gcs::reader(&http).download(&reference).await.unwrap();
    let expected = std::fs::read(reference.dest).unwrap();
    assert_eq!(expected, body());
    for (mode, good, bad) in [
        (
            GcsTransportMode::GrpcTls,
            "file",
            &["generation", "bad-crc", "whole-crc", "trailers"][..],
        ),
        (
            GcsTransportMode::GrpcBidi,
            "redirect",
            &["bad-id", "error-id", "gap"][..],
        ),
    ] {
        let mut cfg = support::transport_config();
        cfg.gcs_transport = mode;
        let transport = Transport::with_gcs_emulator(cfg, addr).unwrap();
        let fetch =
            Fetcher::with_transport(transport, support::config(), blob_beam::engine::silent());
        let job = mock_gcs::job(good, &dir.path().join(good), Some(SIZE as u64));
        fetch.download(&job).await.unwrap();
        assert_eq!(std::fs::read(job.dest).unwrap(), expected);
        assert_eq!(
            fetch
                .fetch_bytes(&job.object, SIZE)
                .await
                .unwrap()
                .into_found()
                .unwrap(),
            expected
        );
        for name in bad {
            let job = mock_gcs::job(name, &dir.path().join(name), None);
            let err = fetch.download(&job).await.unwrap_err();
            assert!(!format!("{err:?}").contains("SECRET"));
            assert!(!job.dest.exists(), "{name}");
        }
    }
    let state = state.lock().unwrap();
    for name in ["ReadObject", "BidiReadObject"] {
        assert!(state.calls.iter().filter(|v| *v == name).count() >= 3);
    }
}

#[tokio::test]
async fn sink_reads_over_grpc_verify_and_reject_corruption() {
    let (addr, _) = server().await;
    for (mode, good, bad) in [
        (
            GcsTransportMode::GrpcTls,
            "file",
            &["generation", "bad-crc", "whole-crc", "trailers"][..],
        ),
        (
            GcsTransportMode::GrpcBidi,
            "redirect",
            &["bad-id", "error-id", "gap"][..],
        ),
    ] {
        let mut cfg = support::transport_config();
        cfg.gcs_transport = mode;
        let transport = Transport::with_gcs_emulator(cfg, addr).unwrap();
        let fetch =
            Fetcher::with_transport(transport, support::config(), blob_beam::engine::silent());
        let job = |key: &str| SinkJob {
            object: mock_gcs::job(key, std::path::Path::new("unused"), None).object,
            verification: SinkVerification::Blake3(Blake3Hex::digest(&body())),
            size: None,
        };
        let sink = Arc::new(BytesSink::new(1 << 30));
        let report = fetch
            .download_to_sink(&job(good), sink.clone())
            .await
            .unwrap();
        assert_eq!(sink.take(), body(), "{mode:?}");
        assert_eq!(report.chunks_total, 3, "{mode:?}");
        assert_eq!(report.verified, Some(Blake3Hex::digest(&body())));
        assert_eq!(report.gcs.unwrap().crc32c(), Crc32c::of(&body()));
        for name in bad {
            let sink = Arc::new(BytesSink::new(1 << 30));
            let err = fetch.download_to_sink(&job(name), sink).await.unwrap_err();
            assert!(!format!("{err:?}").contains("SECRET"), "{name}");
        }
    }
}

struct Fixture {
    uploader: Uploader,
    bucket: GcsBucketTarget,
    state: Arc<Mutex<State>>,
    auth: MockGcp,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_timeout(support::transport_config().stall_timeout).await
    }
    async fn with_timeout(stall: std::time::Duration) -> Self {
        Self::with_mode(stall, GcsTransportMode::Grpc).await
    }
    async fn with_mode(stall: std::time::Duration, mode: GcsTransportMode) -> Self {
        let (addr, state) = server().await;
        let auth = MockGcp::start(vec![]).await;
        let provider =
            GcsTokenProvider::metadata(MetadataServer::new(&auth.base()).unwrap()).unwrap();
        let mut cfg = support::transport_config();
        cfg.gcs_transport = mode;
        cfg.connections = 1.try_into().unwrap();
        cfg.stall_timeout = stall;
        let transport = Transport::with_gcs_write_emulator(cfg, addr, &provider).unwrap();
        let bucket = GcsBucketTarget::new(
            "bucket".parse().unwrap(),
            GcsAuth::Bearer(BearerAuth::Provider(provider)),
        );
        let uploader = Uploader::with_transport(
            transport,
            crate::upload::config(8 << 20, 1 << 20),
            upload::silent(),
        );
        Self {
            uploader,
            bucket,
            state,
            auth,
        }
    }
    async fn put(
        &self,
        key: &str,
        bytes: &[u8],
        guard: WritePrecondition,
    ) -> eyre::Result<UploadOutcome> {
        let mut writer = self.uploader.writer(WriterJob {
            target: UploadTarget::gcs(
                self.bucket.object(key.parse()?),
                GcsWritePolicy::Write(guard),
            ),
            metadata: ObjectMetadata::new(),
            digest: StreamDigest::Report,
            part_size: StreamPartSize::Default,
        })?;
        writer.write_all(bytes).await?;
        Ok(writer.finish().await?.outcome)
    }
}

#[tokio::test]
async fn status_after_reset_replays_only_the_unconfirmed_suffix() {
    let f = Fixture::new().await;
    let bytes = vec![3; (8 << 20) + 1];
    let result = f
        .put(
            "reset",
            &bytes,
            WritePrecondition::IfGenerationMatch(Generation::try_from(17).unwrap()),
        )
        .await
        .unwrap();
    let UploadOutcome::GcsUploaded { receipt, .. } = result else {
        panic!()
    };
    assert_eq!(receipt.crc32c(), Crc32c::of(&bytes));
    let s = f.state.lock().unwrap();
    assert_eq!(s.spec.as_ref().unwrap().if_generation_match, Some(17));
    assert_eq!(s.offsets, [0, 2 << 20, 4 << 20, 6 << 20, 8 << 20]);
    assert_eq!(s.persisted, bytes);
    assert_eq!(
        s.calls.iter().filter(|v| *v == "QueryWriteStatus").count(),
        1
    );
}

#[tokio::test]
async fn regressing_status_cancels_without_replay() {
    let f = Fixture::new().await;
    let err = f
        .put(
            "regress",
            &vec![2; (8 << 20) + 1],
            WritePrecondition::IfAbsent,
        )
        .await
        .unwrap_err();
    assert!(!format!("{err:?}").contains("SECRET"));
    let s = f.state.lock().unwrap();
    assert_eq!(s.offsets, [0]);
    assert_eq!(s.calls.last().unwrap(), "CancelResumableWrite");
}

#[tokio::test]
async fn refresh_redirect_and_guarded_failures() {
    for key in [
        "refresh",
        "redirect",
        "conflict",
        "native-conflict",
        "appendable",
        "unrelated",
    ] {
        let f = Fixture::new().await;
        let result = f.put(key, b"", WritePrecondition::IfAbsent).await;
        let s = f.state.lock().unwrap();
        assert_eq!(s.spec.as_ref().unwrap().if_generation_match, Some(0));
        match key {
            "conflict" | "native-conflict" => {
                assert!(matches!(result.unwrap(), UploadOutcome::Conflict))
            }
            "appendable" => {
                assert!(result.unwrap_err().to_string().contains("Aborted"));
                assert_eq!(s.calls, ["BidiWriteObject"]);
            }
            "unrelated" => assert!(!format!("{:?}", result.unwrap_err()).contains("SECRET")),
            _ => {
                assert!(matches!(result.unwrap(), UploadOutcome::GcsUploaded { .. }));
                assert_eq!(s.calls, ["BidiWriteObject", "BidiWriteObject"]);
                if key == "refresh" {
                    assert_eq!(f.auth.issued().len(), 2);
                    assert!(s.auth[0] != s.auth[1]);
                }
            }
        }
    }
}

#[tokio::test]
async fn internal_redirect_and_refresh_retries_are_counted_in_report() -> eyre::Result<()> {
    for key in ["redirect", "refresh"] {
        let f = Fixture::new().await;
        let file = tempfile::NamedTempFile::new()?;
        std::fs::write(file.path(), b"abc")?;
        let job = f.uploader.prepare(upload::UploadJob {
            source: upload::UploadSource::open(file.path())?,
            target: UploadTarget::gcs(
                f.bucket.object(key.parse()?),
                GcsWritePolicy::Write(WritePrecondition::IfAbsent),
            ),
            metadata: ObjectMetadata::new(),
            digest: upload::ContentDigest::None,
        })?;
        let report = f.uploader.upload(&job).await?;
        assert!(matches!(report.outcome, UploadOutcome::GcsUploaded { .. }));
        assert_eq!(report.retries, 1, "{key}");
    }
    Ok(())
}

#[tokio::test]
async fn resumable_unauth_without_checkpoint_queries_offset_before_resending() -> eyre::Result<()> {
    let f = Fixture::new().await;
    let bytes = vec![5; (8 << 20) + 3];
    let outcome = f
        .put("silent-unauth", &bytes, WritePrecondition::IfAbsent)
        .await?;
    assert!(matches!(outcome, UploadOutcome::GcsUploaded { .. }));
    let s = f.state.lock().unwrap();
    assert_eq!(s.persisted, bytes);
    assert_eq!(f.auth.issued().len(), 2);
    assert_eq!(s.calls[2], "QueryWriteStatus");
    assert_eq!(s.offsets[0], 0);
    assert_eq!(s.offsets[1], 2 << 20);
    Ok(())
}

#[tokio::test]
async fn transient_grpc_cancel_is_retried_and_preserves_original_error() -> eyre::Result<()> {
    let f = Fixture::new().await;
    let err = f.file("retry-cancel").await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("PermissionDenied"), "{msg}");
    assert!(!msg.contains("cancellation failed"), "{msg}");
    let s = f.state.lock().unwrap();
    assert_eq!(s.cancel_attempts, 2);
    assert_eq!(
        &s.calls[s.calls.len() - 2..],
        ["CancelResumableWrite", "CancelResumableWrite"]
    );
    Ok(())
}

#[tokio::test]
async fn with_lookup_rejects_grpc_gcs_transports() {
    struct NoopLookup;
    impl blob_beam::dns::HostLookup for NoopLookup {
        fn lookup(
            &self,
            _host: &str,
        ) -> futures::future::BoxFuture<'static, std::io::Result<blob_beam::dns::Answer>> {
            Box::pin(async { Err(std::io::Error::other("unused")) })
        }
    }
    for mode in [
        GcsTransportMode::Grpc,
        GcsTransportMode::GrpcTls,
        GcsTransportMode::GrpcBidi,
    ] {
        let mut cfg = support::transport_config();
        cfg.gcs_transport = mode;
        let err = Transport::with_lookup(cfg, Arc::new(NoopLookup)).unwrap_err();
        assert!(err.to_string().contains("with_lookup"), "{err}");
    }
}

#[tokio::test]
async fn policy_listing_compose_and_pinned_delete() {
    let f = Fixture::new().await;
    assert!(f.uploader.gcs_staging_compatible(&f.bucket).await.unwrap());
    let entries = f.uploader.list_objects(&f.bucket, "", None).await.unwrap();
    assert_eq!(entries.len(), 1);
    let dest = f.bucket.object("dest".parse().unwrap());
    let result = f
        .uploader
        .compose_gcs(
            &dest,
            &entries,
            WritePrecondition::IfAbsent,
            ObjectMetadata::new(),
        )
        .await
        .unwrap();
    let UploadOutcome::GcsUploaded { receipt, .. } = result else {
        panic!()
    };
    assert_eq!(receipt.crc32c(), Crc32c::of(&body()));
    f.uploader
        .delete_object(DeleteTarget::Gcs(&dest, receipt.generation()))
        .await
        .unwrap();
    assert_eq!(
        f.state.lock().unwrap().calls,
        [
            "GetBucket",
            "ListObjects",
            "ListObjects",
            "ComposeObject",
            "DeleteObject"
        ]
    );
}

#[tokio::test]
async fn refused_after_checkpoint_refreshes_and_probes_before_resending() {
    let f = Fixture::new().await;
    let bytes = vec![9; (8 << 20) + 3];
    let outcome = f
        .put("expired", &bytes, WritePrecondition::IfAbsent)
        .await
        .unwrap();
    assert!(matches!(outcome, UploadOutcome::GcsUploaded { .. }));
    let s = f.state.lock().unwrap();
    assert_eq!(s.persisted, bytes);
    assert_eq!(f.auth.issued().len(), 2);
    assert_eq!(s.calls[2], "QueryWriteStatus");
}

#[tokio::test]
async fn resource_before_failed_trailers_does_not_prove_publication() {
    let f = Fixture::new().await;
    let outcome = f
        .put("lost", b"body", WritePrecondition::Unconditional)
        .await
        .unwrap();
    assert!(matches!(outcome, UploadOutcome::Unknown { .. }));
    let s = f.state.lock().unwrap();
    assert_eq!(s.calls, ["BidiWriteObject", "GetObject"]);
    assert_eq!(s.spec.as_ref().unwrap().if_generation_match, None);
}

#[tokio::test]
async fn http_multipart_plan_cannot_bypass_forced_grpc() {
    let f = Fixture::new().await;
    let http = Uploader::new(crate::upload::config(8 << 20, 1 << 20), upload::silent()).unwrap();
    let file = tempfile::NamedTempFile::new().unwrap();
    file.as_file().set_len(9 << 20).unwrap();
    let prepared = http
        .prepare(upload::UploadJob {
            source: upload::UploadSource::open(file.path()).unwrap(),
            target: UploadTarget::gcs(
                f.bucket.object("data".parse().unwrap()),
                GcsWritePolicy::Write(WritePrecondition::Unconditional),
            ),
            metadata: ObjectMetadata::new(),
            digest: upload::ContentDigest::None,
        })
        .unwrap();
    let error = f.uploader.upload(&prepared).await.unwrap_err();
    assert!(error.to_string().contains("transport changed"));
    assert!(f.state.lock().unwrap().calls.is_empty());
}

impl Fixture {
    async fn file(&self, name: &str) -> eyre::Result<UploadOutcome> {
        let file = tempfile::NamedTempFile::new()?;
        file.as_file().set_len((8 << 20) + 1)?;
        let job = self.uploader.prepare(upload::UploadJob {
            source: upload::UploadSource::open(file.path())?,
            target: UploadTarget::gcs(
                self.bucket.object(name.parse()?),
                GcsWritePolicy::Write(WritePrecondition::IfAbsent),
            ),
            metadata: ObjectMetadata::new(),
            digest: upload::ContentDigest::None,
        })?;
        Ok(self.uploader.upload(&job).await?.outcome)
    }
}

#[tokio::test]
async fn checkpoint_redirect_reuses_id_and_skips_persisted_bytes() {
    let f = Fixture::new().await;
    assert!(matches!(
        f.file("checkpoint-redirect").await.unwrap(),
        UploadOutcome::GcsUploaded { .. }
    ));
    let s = f.state.lock().unwrap();
    assert_eq!(s.offsets, [0, 2 << 20, 4 << 20, 6 << 20, 8 << 20]);
    assert_eq!(s.spec.as_ref().unwrap().object_size, Some((8 << 20) + 1));
}

#[tokio::test]
async fn pre_finish_retry_cannot_mask_a_generation_conflict() {
    let f = Fixture::new().await;
    assert!(matches!(
        f.file("retry-conflict").await.unwrap(),
        UploadOutcome::Conflict
    ));
    assert_eq!(
        f.state.lock().unwrap().calls.last().unwrap(),
        "CancelResumableWrite"
    );
}

#[tokio::test]
async fn invalid_final_offset_fails_but_expired_session_settles() {
    let f = Fixture::new().await;
    assert!(
        f.file("final-regress")
            .await
            .unwrap_err()
            .to_string()
            .contains("offset")
    );
    assert_eq!(
        f.state.lock().unwrap().calls.last().unwrap(),
        "CancelResumableWrite"
    );
    let f = Fixture::new().await;
    assert!(matches!(
        f.file("gone").await.unwrap(),
        UploadOutcome::Unknown { .. }
    ));
    assert_eq!(f.state.lock().unwrap().calls.last().unwrap(), "GetObject");
}

#[tokio::test]
async fn extra_reply_is_a_protocol_error() {
    let f = Fixture::new().await;
    let error = f
        .put("extra", b"body", WritePrecondition::Unconditional)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("extra write reply"));
    assert_eq!(f.state.lock().unwrap().calls, ["BidiWriteObject"]);
}

#[tokio::test]
async fn access_denial_preserves_completed_ranges_but_generation_failure_invalidates() {
    let (addr, _) = server().await;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = support::transport_config();
    cfg.gcs_transport = GcsTransportMode::Grpc;
    let mut config = support::config();
    config.concurrency = 1.try_into().unwrap();
    let fetch = Fetcher::with_transport(
        Transport::with_gcs_emulator(cfg, addr).unwrap(),
        config,
        blob_beam::engine::silent(),
    );
    for (key, count) in [("denied", 1), ("stale", 0)] {
        let job = mock_gcs::job(key, &dir.path().join(key), None);
        assert!(fetch.download(&job).await.is_err());
        let state = blob_beam::state::ResumeState::load(&support::part_paths(&job.dest).1).unwrap();
        assert_eq!(state.chunk_crc32c.len(), count);
    }
}

#[tokio::test]
async fn steady_progress_can_take_longer_than_one_stall_timeout() {
    let f = Fixture::with_timeout(std::time::Duration::from_millis(1200)).await;
    let outcome = f.file("paced").await.unwrap();
    assert!(matches!(outcome, UploadOutcome::GcsUploaded { .. }));
    assert!(
        !f.state
            .lock()
            .unwrap()
            .calls
            .iter()
            .any(|c| c == "QueryWriteStatus")
    );
}

#[tokio::test]
async fn permanent_range_error_wins_over_transient() {
    let (addr, state) = server().await;
    let mut cfg = support::transport_config();
    cfg.gcs_transport = GcsTransportMode::GrpcBidi;
    let f = Fetcher::with_transport(
        Transport::with_gcs_emulator(cfg, addr).unwrap(),
        support::config(),
        blob_beam::engine::silent(),
    );
    let obj = mock_gcs::job("mixed", std::path::Path::new("unused"), None).object;
    let err = f.fetch_bytes(&obj, SIZE).await.unwrap_err();
    assert!(err.to_string().contains("OutOfRange"));
    assert_eq!(state.lock().unwrap().calls, ["GetObject", "BidiReadObject"]);
}

#[tokio::test]
async fn staging_policy_distinguishes_disabled_and_enabled_retention() {
    let f = Fixture::new().await;
    assert!(f.uploader.gcs_staging_compatible(&f.bucket).await.unwrap());
    assert!(!f.uploader.gcs_staging_compatible(&f.bucket).await.unwrap());
}

impl Fixture {
    async fn read(&self, key: &str, selection: GcsSelection) -> eyre::Result<Bytes> {
        let resolver = SourceResolver {
            gcs_auth: self.bucket.auth().clone(),
            ..Default::default()
        };
        let target = self.bucket.object(key.parse()?);
        let obj = resolver.resolve_gcs(target.identity(), selection)?;
        let fetch = Fetcher::with_transport(
            self.uploader.transport().clone(),
            support::config(),
            blob_beam::engine::silent(),
        );
        fetch.fetch_bytes(&obj, SIZE).await?.into_found()
    }
}

#[tokio::test]
async fn reads_refresh_once_on_each_stream_type() -> eyre::Result<()> {
    for mode in [GcsTransportMode::Grpc, GcsTransportMode::GrpcBidi] {
        let f = Fixture::with_mode(support::transport_config().stall_timeout, mode).await;
        assert_eq!(f.read("refresh-read", GcsSelection::Current).await?, body());
        assert_eq!(f.auth.issued().len(), 2);
        let s = f.state.lock().unwrap();
        assert_eq!(s.calls.len(), 3);
        assert!(s.auth[0] == s.auth[1] && s.auth[1] != s.auth[2]);
    }
    Ok(())
}

#[tokio::test]
async fn empty_pinned_and_listed_reads_use_the_requested_generation() -> eyre::Result<()> {
    let f = Fixture::new().await;
    assert!(f.read("empty", GcsSelection::Current).await?.is_empty());
    assert_eq!(f.state.lock().unwrap().calls, ["GetObject"]);
    assert_eq!(
        f.read("pinned", GcsSelection::Pinned(17.try_into()?))
            .await?,
        body()
    );
    let listed = f
        .uploader
        .list_objects(&f.bucket, "", None)
        .await?
        .pop()
        .unwrap();
    assert_eq!(
        f.read("source", GcsSelection::Listed(Arc::new(listed)))
            .await?,
        body()
    );
    Ok(())
}

#[tokio::test]
async fn invalid_compose_and_xml_admin_do_not_issue_requests() -> eyre::Result<()> {
    let f = Fixture::new().await;
    let dest = f.bucket.object("dest".parse()?);
    let other =
        GcsBucketTarget::new("different".parse()?, f.bucket.auth().clone()).object("dest".parse()?);
    let listed = f
        .uploader
        .list_objects(&f.bucket, "", None)
        .await?
        .pop()
        .unwrap();
    for (target, n) in [(&dest, 0), (&dest, 33), (&other, 1)] {
        let err = f
            .uploader
            .compose_gcs(
                target,
                &vec![listed.clone(); n],
                WritePrecondition::IfAbsent,
                ObjectMetadata::new(),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("GCS compose requires"));
    }
    let err = f
        .uploader
        .list_gcs_uploads(&f.bucket, "", 1)
        .await
        .unwrap_err();
    assert!(err.is::<blob_beam::gcs::HttpOnlyAdministration>());
    assert!(err.to_string().contains("requires --gcs-transport http"));
    assert_eq!(
        f.state.lock().unwrap().calls,
        ["ListObjects", "ListObjects"]
    );
    Ok(())
}

#[tokio::test]
async fn matching_file_skips_and_sealed_growing_file_publishes() -> eyre::Result<()> {
    use blob_beam::upload::{GrowingFile, GrowingJob, GrowingLen};
    let f = Fixture::new().await;
    let input = tempfile::NamedTempFile::new()?;
    std::fs::write(input.path(), body())?;
    let dest = f.bucket.object("existing".parse()?);
    let job = f.uploader.prepare(upload::UploadJob {
        source: upload::UploadSource::open(input.path())?,
        target: UploadTarget::gcs(dest.clone(), GcsWritePolicy::SkipIfChecksumMatches),
        metadata: ObjectMetadata::new(),
        digest: upload::ContentDigest::None,
    })?;
    assert!(matches!(
        f.uploader.upload(&job).await?.outcome,
        UploadOutcome::GcsSkipped { .. }
    ));
    assert_eq!(f.state.lock().unwrap().calls, ["GetObject"]);
    let (_tx, rx) = tokio::sync::watch::channel(GrowingLen::Final(SIZE as u64));
    let growing = f.uploader.prepare_growing(GrowingJob {
        source: GrowingFile::open(input.path(), rx)?,
        expected_len: SIZE as u64,
        target: UploadTarget::gcs(
            dest,
            GcsWritePolicy::Write(WritePrecondition::Unconditional),
        ),
        metadata: ObjectMetadata::new(),
        digest: StreamDigest::Report,
    })?;
    let report = f.uploader.upload_growing(&growing).await?;
    assert_eq!(report.confirmed_bytes, SIZE as u64);
    assert_eq!(f.state.lock().unwrap().persisted, body());
    Ok(())
}

#[tokio::test]
async fn stalled_upload_releases_data_slot_and_queries_status() -> eyre::Result<()> {
    let f = Fixture::with_timeout(std::time::Duration::from_secs(1)).await;
    let result = tokio::time::timeout(std::time::Duration::from_secs(8), f.file("stall")).await??;
    assert!(matches!(result, UploadOutcome::GcsUploaded { .. }));
    assert_eq!(
        f.state.lock().unwrap().calls,
        [
            "StartResumableWrite",
            "BidiWriteObject",
            "QueryWriteStatus",
            "BidiWriteObject",
            "BidiWriteObject",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn stale_bidi_ranges_override_access_and_auth_errors() -> eyre::Result<()> {
    for key in ["stale-denied", "stale-auth"] {
        let f = Fixture::with_mode(
            support::transport_config().stall_timeout,
            GcsTransportMode::GrpcBidi,
        )
        .await;
        let mut cfg = support::config();
        cfg.concurrency = 1.try_into()?;
        let fetch = Fetcher::with_transport(
            f.uploader.transport().clone(),
            cfg,
            blob_beam::engine::silent(),
        );
        let dir = tempfile::tempdir()?;
        let mut job = mock_gcs::job(key, &dir.path().join(key), None);
        job.object = SourceResolver {
            gcs_auth: f.bucket.auth().clone(),
            ..Default::default()
        }
        .resolve_gcs(
            f.bucket.object(key.parse()?).identity(),
            GcsSelection::Current,
        )?;
        let err = fetch.download(&job).await.unwrap_err();
        let state = blob_beam::state::ResumeState::load(&support::part_paths(&job.dest).1).unwrap();
        assert!(state.chunk_crc32c.is_empty(), "{key}");
        assert!(format!("{err:#}").contains("OutOfRange"));
        assert_eq!(f.auth.issued().len(), 1);
        assert_eq!(
            f.state.lock().unwrap().calls,
            ["GetObject", "BidiReadObject", "BidiReadObject"]
        );
    }
    Ok(())
}

#[tokio::test]
async fn plain_abort_keeps_verified_bidi_ranges() -> eyre::Result<()> {
    let (addr, _) = server().await;
    let mut cfg = support::transport_config();
    cfg.gcs_transport = GcsTransportMode::GrpcBidi;
    let mut config = support::config();
    config.concurrency = 1.try_into()?;
    let fetch = Fetcher::with_transport(
        Transport::with_gcs_emulator(cfg, addr)?,
        config,
        blob_beam::engine::silent(),
    );
    let dir = tempfile::tempdir()?;
    let job = mock_gcs::job("aborted", &dir.path().join("file"), None);
    let err = fetch.download(&job).await.unwrap_err();
    let state = blob_beam::state::ResumeState::load(&support::part_paths(&job.dest).1).unwrap();
    assert_eq!(state.chunk_crc32c.len(), 1);
    assert!(format!("{err:#}").contains("Aborted"));
    Ok(())
}

#[tokio::test]
async fn token_outage_before_send_is_retryable_and_never_ambiguous() -> eyre::Result<()> {
    let f = Fixture::new().await;
    f.auth
        .set(|g| g.token_failures.push((503, "SECRET".into())));
    assert!(matches!(
        f.put("small", b"abc", WritePrecondition::IfAbsent).await?,
        UploadOutcome::GcsUploaded { .. }
    ));
    assert_eq!(f.state.lock().unwrap().calls, ["BidiWriteObject"]);
    let f = Fixture::new().await;
    f.auth.set(|g| g.metadata_status = 503);
    let err = f
        .put("small", b"abc", WritePrecondition::IfAbsent)
        .await
        .unwrap_err();
    assert!(!format!("{err:?}").contains("SECRET"));
    assert!(f.state.lock().unwrap().calls.is_empty());
    assert_eq!(f.auth.state.lock().unwrap().requests.len(), 5);
    Ok(())
}

#[tokio::test]
async fn throttled_single_write_retries_without_a_lookup() -> eyre::Result<()> {
    let f = Fixture::new().await;
    assert!(matches!(
        f.put("throttled", b"abc", WritePrecondition::IfAbsent)
            .await?,
        UploadOutcome::GcsUploaded { .. }
    ));
    assert_eq!(
        f.state.lock().unwrap().calls,
        ["BidiWriteObject", "BidiWriteObject"]
    );
    Ok(())
}

#[tokio::test]
async fn throttled_compose_retries_without_a_lookup() -> eyre::Result<()> {
    let f = Fixture::new().await;
    let entries = f.uploader.list_objects(&f.bucket, "", None).await?;
    let dest = f.bucket.object("throttled".parse()?);
    let outcome = f
        .uploader
        .compose_gcs(
            &dest,
            &entries,
            WritePrecondition::IfAbsent,
            ObjectMetadata::new(),
        )
        .await?;
    assert!(matches!(outcome, UploadOutcome::GcsUploaded { .. }));
    assert_eq!(
        f.state.lock().unwrap().calls,
        [
            "ListObjects",
            "ListObjects",
            "ComposeObject",
            "ComposeObject"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn redirect_only_reissues_unfinished_ranges() -> eyre::Result<()> {
    let f = Fixture::with_mode(
        support::transport_config().stall_timeout,
        GcsTransportMode::GrpcBidi,
    )
    .await;
    assert_eq!(f.read("partial", GcsSelection::Current).await?, body());
    assert_eq!(
        f.state.lock().unwrap().calls,
        ["GetObject", "BidiReadObject", "BidiReadObject"]
    );
    Ok(())
}

#[tokio::test]
async fn compose_checks_pinned_sources_on_conflict_and_settles_lost_replies() -> eyre::Result<()> {
    let source = Fixture::new().await;
    let entries = source
        .uploader
        .list_objects(&source.bucket, "", None)
        .await?;
    for key in ["conflict", "missing-source", "committed", "lost"] {
        let f = Fixture::new().await;
        f.auth
            .set(|g| g.token_failures.push((503, "SECRET".into())));
        let dest = f.bucket.object(key.parse()?);
        let result = f
            .uploader
            .compose_gcs(
                &dest,
                &entries,
                WritePrecondition::IfAbsent,
                ObjectMetadata::new(),
            )
            .await;
        match key {
            "conflict" => assert_eq!(result?, UploadOutcome::Conflict),
            "missing-source" => assert!(result.is_err()),
            "committed" => assert!(matches!(
                result?,
                UploadOutcome::GcsUploaded {
                    confirmed_by: upload::Confirmation::Head,
                    ..
                }
            )),
            _ => assert!(matches!(result?, UploadOutcome::Unknown { .. })),
        }
        assert_eq!(
            f.state.lock().unwrap().calls,
            ["ComposeObject", "GetObject"]
        );
    }
    let f = Fixture::new().await;
    let dest = f.bucket.object("conflict-missing-source".parse()?);
    let outcome = f
        .uploader
        .compose_gcs(
            &dest,
            &entries,
            WritePrecondition::IfAbsent,
            ObjectMetadata::new(),
        )
        .await?;
    assert_eq!(outcome, UploadOutcome::Conflict);
    assert_eq!(f.state.lock().unwrap().calls, ["ComposeObject"]);
    Ok(())
}

#[tokio::test]
async fn refused_final_status_check_settles_while_protocol_and_nonfinal_fail() -> eyre::Result<()> {
    let f = Fixture::new().await;
    assert!(matches!(
        f.file("query-denied-published").await?,
        UploadOutcome::GcsUploaded {
            confirmed_by: upload::Confirmation::Head,
            ..
        }
    ));
    let calls = f.state.lock().unwrap().calls.clone();
    assert_eq!(&calls[calls.len() - 2..], ["QueryWriteStatus", "GetObject"]);

    for key in ["query-denied-unknown", "query-unauth"] {
        let f = Fixture::new().await;
        assert!(matches!(f.file(key).await?, UploadOutcome::Unknown { .. }));
        let calls = f.state.lock().unwrap().calls.clone();
        assert_eq!(calls.last().unwrap(), "GetObject");
    }

    let f = Fixture::new().await;
    let err = f.file("query-missing-status").await.unwrap_err();
    assert!(err.to_string().contains("missing GCS write status"));
    assert_eq!(
        f.state.lock().unwrap().calls.last().unwrap(),
        "CancelResumableWrite"
    );

    let f = Fixture::new().await;
    let err = f.file("nonfinal-query-denied").await.unwrap_err();
    assert!(err.to_string().contains("PermissionDenied"));
    assert_eq!(
        f.state.lock().unwrap().calls.last().unwrap(),
        "CancelResumableWrite"
    );
    Ok(())
}

#[path = "gcs_shards.rs"]
mod shards;

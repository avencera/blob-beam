//! Storage v2 contracts on a local tonic service

#[path = "gcs_grpc_live.rs"]
mod live;
#[path = "../../src/gcs/grpc/wire/status.rs"]
mod status;
#[path = "../../src/gcs/grpc/wire/storage.rs"]
mod storage;

use std::convert::Infallible;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use blob_beam::checksum::Crc32c;
use blob_beam::gcs::{GcsBucketTarget, GcsTransportMode, Generation};
use blob_beam::gcs_auth::{BearerAuth, GcsAuth, GcsTokenProvider, MetadataServer};
use blob_beam::upload::{
    self, DeleteTarget, GcsWritePolicy, ObjectMetadata, StreamDigest, StreamPartSize,
    UploadOutcome, UploadTarget, Uploader, WritePrecondition, WriterJob,
};
use blob_beam::{Fetcher, Transport};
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
struct Method<F, R>(Option<F>, PhantomData<R>);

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
        Box::pin(async move {
            let mut input = request.into_inner();
            let mut messages = Vec::new();
            while let Some(item) = input.message().await? {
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
    Grpc::new(ProstCodec::<R, M>::default())
        .streaming(Method(Some(f), PhantomData), req)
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

async fn serve(
    req: http::Request<Incoming>,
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
    assert!(route.starts_with(base));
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
                assert_eq!(r.if_generation_match, Some(17));
                let start = r.read_offset;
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
                if key == "redirect" {
                    if spec.routing_token.is_none() {
                        return vec![Err(rich(
                            Code::Aborted,
                            "google.storage.v2.BidiReadObjectRedirectedError",
                            status::BidiReadObjectRedirectedError {
                                routing_token: Some("SECRET+/".into()),
                                read_handle: Some(Handle {
                                    handle: Bytes::from_static(b"handle"),
                                }),
                            },
                        ))];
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
            rpc(req, |v: Vec<GetBucketRequest>| {
                vec![Ok(Bucket {
                    name: v[0].name.clone(),
                    storage_class: "STANDARD".into(),
                    soft_delete_policy: Some(SoftDeletePolicy {
                        retention_duration: Some(Default::default()),
                    }),
                    ..Default::default()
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
            rpc(req, |mut v: Vec<ComposeObjectRequest>| {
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
                vec![Ok(dest)]
            })
            .await
        }
        "DeleteObject" => {
            rpc(req, |v: Vec<DeleteObjectRequest>| {
                assert_eq!((v[0].generation, v[0].if_generation_match), (18, Some(18)));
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
                let n = if s.spec.as_ref().unwrap().resource.as_ref().unwrap().name == "regress" {
                    0
                } else {
                    s.persisted.len() as i64
                };
                vec![Ok(offset(n))]
            })
            .await
        }
        "CancelResumableWrite" => {
            rpc(req, |v: Vec<UploadId>| {
                assert!(v[0].upload_id == "SECRET");
                vec![Ok(())]
            })
            .await
        }
        "BidiWriteObject" => {
            rpc(req, move |v: Vec<BidiWriteObjectRequest>| {
                let mut s = state.lock().unwrap();
                match v[0].first_message.as_ref().unwrap() {
                    FirstMessage::Spec(spec) => s.spec = Some(*spec.clone()),
                    FirstMessage::UploadId(id) => assert!(id == "SECRET"),
                }
                let spec = s.spec.clone().unwrap();
                let mut obj = spec.resource.unwrap();
                match obj.name.as_str() {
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
                        let lost = obj.name == "lost";
                        let mut result = vec![Ok(WriteResponse {
                            write_status: Some(WriteStatus::Resource(Box::new(obj))),
                        })];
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
            let state = shared.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req| serve(req, state.clone()));
                let _ = http2::Builder::new(TokioExecutor::new())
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

struct Fixture {
    uploader: Uploader,
    bucket: GcsBucketTarget,
    state: Arc<Mutex<State>>,
    auth: MockGcp,
}

impl Fixture {
    async fn new() -> Self {
        let (addr, state) = server().await;
        let auth = MockGcp::start(vec![]).await;
        let provider =
            GcsTokenProvider::metadata(MetadataServer::new(&auth.base()).unwrap()).unwrap();
        let mut cfg = support::transport_config();
        cfg.gcs_transport = GcsTransportMode::Grpc;
        cfg.connections = 1.try_into().unwrap();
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

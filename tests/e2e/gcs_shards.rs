//! Concurrent Storage sessions on the real gRPC client and a loopback service

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use blob_beam::gcs::{GcsBucketTarget, GcsTransportMode};
use blob_beam::gcs_auth::{BearerAuth, GcsAuth, GcsTokenProvider};
use blob_beam::source::BearerToken;
use blob_beam::upload::{
    self, Confirmation, ContentDigest, GcsWritePolicy, ObjectMetadata, PartSize, PreparedUpload,
    StateDir, UploadJob, UploadMethod, UploadOutcome, UploadSource, UploadTarget, Uploader,
    WritePrecondition,
};
use blob_beam::{Blake3Hex, Transport, checksum::Crc32c};
use eyre::Result;
use hyper::body::Incoming;
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tonic::server::{Grpc, StreamingService};
use tonic::{Request, Response, Status, Streaming};
use tonic_prost::ProstCodec;

use super::storage::{
    BidiWriteObjectRequest, Bucket, ComposeObjectRequest, DeleteObjectRequest, FirstMessage,
    GetBucketRequest, GetObjectRequest, Object, SoftDeletePolicy, StartResumableWriteRequest,
    TestIamPermissionsRequest, TestIamPermissionsResponse, UploadId, WriteResponse, WriteStatus,
};
use super::{BUCKET, checksums, offset, rpc};
use crate::support;

const LEN: usize = (16 << 20) + 13;

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Mode {
    #[default]
    Normal,
    Lost,
    Unknown,
    Conflict,
    Hold,
    Unsafe,
    Offline,
    Denied,
    IamDenied,
    Throttle,
    Busy,
    Cleanup,
    MidShardFault,
}
#[derive(Default)]
struct State {
    mode: Mode,
    sessions: BTreeMap<String, (Object, Vec<u8>)>,
    objects: BTreeMap<String, Object>,
    starts: Vec<String>,
    bidi_writes: usize,
    queries: usize,
    gets: usize,
    deletes: usize,
    cancels: usize,
    compose: usize,
    probes: usize,
    peak: usize,
    faulted: bool,
    early_drops: usize,
    resume: Arc<Notify>,
}

/// Live-streaming `BidiWriteObject` handler that aborts shard `/1` after 2 frames (4 MiB)
/// with response headers already sent and without draining the rest of the client request stream
struct LiveMidShardDrop(Arc<Mutex<State>>);

impl StreamingService<BidiWriteObjectRequest> for LiveMidShardDrop {
    type Response = WriteResponse;
    type ResponseStream = ReceiverStream<Result<WriteResponse, Status>>;
    type Future =
        futures::future::BoxFuture<'static, Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: Request<Streaming<BidiWriteObjectRequest>>) -> Self::Future {
        let state = self.0.clone();
        Box::pin(async move {
            let mut input = request.into_inner();
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                let first = match input.message().await {
                    Ok(Some(msg)) => msg,
                    Ok(None) => return,
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                        return;
                    }
                };
                let (mut obj, mut data, id) = {
                    let mut s = state.lock().unwrap();
                    s.bidi_writes += 1;
                    let Some(FirstMessage::UploadId(id)) = &first.first_message else {
                        panic!("expected resumable upload id");
                    };
                    let (obj, data) = s.sessions.remove(id).unwrap();
                    (obj, data, id.clone())
                };
                let should_drop = {
                    let mut s = state.lock().unwrap();
                    if obj.name.ends_with("/1") && !s.faulted {
                        s.faulted = true;
                        true
                    } else {
                        false
                    }
                };
                let mut frames = 0usize;
                let mut current = Some(first);
                while let Some(m) = current.take() {
                    assert_eq!(m.write_offset, data.len() as i64);
                    let d = m.checksummed_data.as_ref().unwrap();
                    assert_eq!(d.crc32c, checksums(&d.content).crc32c);
                    data.extend_from_slice(&d.content);
                    frames += 1;
                    if should_drop && frames == 1 {
                        // send a progress reply first so HTTP/2 response headers are committed live
                        let _ = tx.send(Ok(offset(data.len() as i64))).await;
                    }
                    if should_drop && frames == 2 {
                        assert!(
                            !m.finish_write,
                            "live drop must trigger before client sends finish_write"
                        );
                        {
                            let mut s = state.lock().unwrap();
                            s.early_drops += 1;
                            s.sessions.insert(id, (obj, data));
                        }
                        let _ = tx
                            .send(Err(Status::unavailable("mid-shard live drop")))
                            .await;
                        return;
                    }
                    if m.finish_write {
                        {
                            let mut s = state.lock().unwrap();
                            let pos = s.starts.iter().position(|n| *n == obj.name).unwrap();
                            obj.generation = 101 + pos as i64;
                            obj.size = data.len() as i64;
                            obj.checksums = Some(checksums(&data));
                            assert_eq!(
                                obj.checksums.unwrap().crc32c,
                                m.object_checksums.unwrap().crc32c
                            );
                            s.objects.insert(obj.name.clone(), obj.clone());
                        }
                        let _ = tx
                            .send(Ok(WriteResponse {
                                write_status: Some(WriteStatus::Resource(Box::new(obj))),
                            }))
                            .await;
                        return;
                    }
                    current = match input.message().await {
                        Ok(msg) => msg,
                        Err(status) => {
                            let _ = tx.send(Err(status)).await;
                            return;
                        }
                    };
                }
                let end = data.len();
                state.lock().unwrap().sessions.insert(id, (obj, data));
                let _ = tx.send(Ok(offset(end as i64))).await;
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        })
    }
}

async fn serve(
    req: http::Request<Incoming>,
    state: Arc<Mutex<State>>,
) -> Result<http::Response<tonic::body::Body>, Infallible> {
    let method = req.uri().path().rsplit('/').next().unwrap().to_owned();
    let mut pause = None;
    let response = match method.as_str() {
        "GetBucket" => {
            rpc(req, move |v: Vec<GetBucketRequest>| {
                let mut s = state.lock().unwrap();
                s.probes += 1;
                if s.mode == Mode::Offline {
                    return vec![Err(Status::unavailable("offline"))];
                }
                if s.mode == Mode::Denied {
                    return vec![Err(Status::permission_denied("bucket"))];
                }
                vec![Ok(Bucket {
                    name: v[0].name.clone(),
                    storage_class: "STANDARD".into(),
                    soft_delete_policy: Some(SoftDeletePolicy {
                        retention_duration: Some(prost_types::Duration {
                            seconds: if s.mode == Mode::Unsafe { 604800 } else { 0 },
                            nanos: 0,
                        }),
                    }),
                    ..Default::default()
                })]
            })
            .await
        }
        "TestIamPermissions" => {
            rpc(req, move |v: Vec<TestIamPermissionsRequest>| {
                if state.lock().unwrap().mode == Mode::IamDenied {
                    return vec![Err(Status::permission_denied("permissions"))];
                }
                assert_eq!(v[0].resource, BUCKET);
                assert_eq!(v[0].permissions.len(), 3);
                vec![Ok(TestIamPermissionsResponse {
                    permissions: v[0].permissions.clone(),
                })]
            })
            .await
        }
        "StartResumableWrite" => {
            rpc(req, move |mut v: Vec<StartResumableWriteRequest>| {
                let mut s = state.lock().unwrap();
                let spec = v.pop().unwrap().write_object_spec.unwrap();
                let obj = spec.resource.unwrap();
                assert!(obj.metadata.contains_key("blob-beam-write"));
                assert_eq!(spec.if_generation_match, Some(0));
                if matches!(s.mode, Mode::Unsafe | Mode::Denied | Mode::IamDenied) {
                    assert_eq!(obj.name, "dest");
                } else {
                    assert!(obj.name.starts_with(".blob-beam-tmp/"));
                }
                s.starts.push(obj.name.clone());
                let id = format!("session-{}", s.starts.len());
                s.sessions.insert(id.clone(), (obj, Vec::new()));
                s.peak = s.peak.max(s.sessions.len());
                vec![Ok(UploadId { upload_id: id })]
            })
            .await
        }
        "BidiWriteObject" if state.lock().unwrap().mode == Mode::MidShardFault => {
            Grpc::new(ProstCodec::<WriteResponse, BidiWriteObjectRequest>::default())
                .streaming(LiveMidShardDrop(state.clone()), req)
                .await
        }
        "BidiWriteObject" => {
            let hold = Arc::new(Mutex::new(None));
            let gate = hold.clone();
            let response = rpc(req, move |v: Vec<BidiWriteObjectRequest>| {
                let mut s = state.lock().unwrap();
                s.bidi_writes += 1;
                let (mut obj, mut data, id) = match &v[0].first_message {
                    Some(FirstMessage::UploadId(id)) => {
                        let (obj, data) = s.sessions.remove(id).unwrap();
                        (obj, data, Some(id.clone()))
                    }
                    Some(FirstMessage::Spec(spec)) => {
                        (spec.resource.clone().unwrap(), Vec::new(), None)
                    }
                    None => panic!("missing first_message"),
                };
                for m in &v {
                    assert_eq!(m.write_offset, data.len() as i64);
                    let d = m.checksummed_data.as_ref().unwrap();
                    assert_eq!(d.crc32c, checksums(&d.content).crc32c);
                    data.extend_from_slice(&d.content);
                }
                let last = v.last().unwrap();
                if matches!(s.mode, Mode::Hold | Mode::Throttle) && obj.name.ends_with("/1") {
                    *gate.lock().unwrap() = Some(s.resume.clone());
                    s.sessions.insert(id.unwrap(), (obj, data));
                    if s.mode == Mode::Throttle {
                        return vec![Err(Status::resource_exhausted("busy"))];
                    }
                    return vec![Err(Status::unavailable("held"))];
                }
                if !last.finish_write {
                    let end = data.len();
                    s.sessions.insert(id.unwrap(), (obj, data));
                    return vec![Ok(offset(end as i64))];
                }
                let pos = match s.starts.iter().position(|n| *n == obj.name) {
                    Some(pos) => pos,
                    None => {
                        s.starts.push(obj.name.clone());
                        s.starts.len() - 1
                    }
                };
                obj.generation = 101 + pos as i64;
                obj.size = data.len() as i64;
                obj.checksums = Some(checksums(&data));
                assert_eq!(
                    obj.checksums.unwrap().crc32c,
                    last.object_checksums.unwrap().crc32c
                );
                s.objects.insert(obj.name.clone(), obj.clone());
                vec![Ok(WriteResponse {
                    write_status: Some(WriteStatus::Resource(Box::new(obj))),
                })]
            })
            .await;
            pause = hold.lock().unwrap().take();
            response
        }
        "QueryWriteStatus" => {
            rpc(req, move |v: Vec<UploadId>| {
                let mut s = state.lock().unwrap();
                s.queries += 1;
                let id = &v[0].upload_id;
                let Some((_, data)) = s.sessions.get(id) else {
                    return vec![Err(Status::not_found("expired"))];
                };
                vec![Ok(offset(data.len() as i64))]
            })
            .await
        }
        "GetObject" => {
            rpc(req, move |v: Vec<GetObjectRequest>| {
                let mut s = state.lock().unwrap();
                s.gets += 1;
                let r = &v[0];
                let obj = s
                    .objects
                    .get(&r.object)
                    .filter(|obj| r.generation == 0 || r.generation == obj.generation);
                vec![obj.cloned().ok_or_else(|| Status::not_found("missing"))]
            })
            .await
        }
        "CancelResumableWrite" => {
            rpc(req, move |v: Vec<UploadId>| {
                let mut s = state.lock().unwrap();
                s.sessions.remove(&v[0].upload_id);
                s.cancels += 1;
                vec![Ok(())]
            })
            .await
        }
        "DeleteObject" => {
            rpc(req, move |v: Vec<DeleteObjectRequest>| {
                let mut s = state.lock().unwrap();
                let r = &v[0];
                assert!(r.object.starts_with(".blob-beam-tmp/"));
                assert_eq!(r.generation, s.objects[&r.object].generation);
                assert_eq!(r.if_generation_match, Some(r.generation));
                if s.mode == Mode::Cleanup {
                    return vec![Err(Status::permission_denied("permission"))];
                }
                s.objects.remove(&r.object);
                s.deletes += 1;
                vec![Ok(())]
            })
            .await
        }
        "ComposeObject" => {
            rpc(req, move |mut v: Vec<ComposeObjectRequest>| {
                let mut s = state.lock().unwrap();
                s.compose += 1;
                let r = v.pop().unwrap();
                assert_eq!(r.delete_source_objects, Some(true));
                assert_eq!(r.source_objects.len(), 2);
                let mut obj = r.destination.unwrap();
                assert_eq!(obj.metadata["tag"], "yes");
                let marker = &obj.metadata["blob-beam-write"];
                let mut crc = Crc32c::default();
                for (i, source) in r.source_objects.iter().enumerate() {
                    assert_eq!(source.name, format!(".blob-beam-tmp/{marker}/{i}"));
                    let stage = &s.objects[&source.name];
                    assert_ne!(&stage.metadata["blob-beam-write"], marker);
                    assert_eq!(source.generation, stage.generation);
                    assert_eq!(
                        source.object_preconditions.unwrap().if_generation_match,
                        Some(stage.generation)
                    );
                    crc = crc.combine(
                        Crc32c::from_u32(stage.checksums.unwrap().crc32c.unwrap()),
                        stage.size as u64,
                    );
                    obj.size += stage.size;
                }
                assert_eq!(r.object_checksums.unwrap().crc32c, Some(crc.value()));
                if s.mode == Mode::Busy {
                    return vec![Err(Status::resource_exhausted("busy"))];
                }
                if s.mode == Mode::Conflict {
                    assert_eq!(r.if_generation_match, Some(23));
                    return vec![Err(Status::failed_precondition(
                        "At least one of the pre-conditions you specified did not hold.",
                    ))];
                }
                assert_eq!(
                    r.if_generation_match,
                    if s.mode == Mode::Normal {
                        None
                    } else {
                        Some(0)
                    }
                );
                obj.generation = 88;
                obj.checksums = r.object_checksums;
                s.objects.insert(obj.name.clone(), obj.clone());
                if s.mode == Mode::Unknown {
                    s.objects.remove(&obj.name);
                }
                if matches!(s.mode, Mode::Lost | Mode::Unknown) {
                    return vec![Err(Status::unavailable("lost"))];
                }
                vec![Ok(obj)]
            })
            .await
        }
        _ => panic!("unexpected {method}"),
    };
    if let Some(gate) = pause {
        gate.notified().await;
    }
    Ok(response)
}

async fn server(mode: Mode) -> (SocketAddr, Arc<Mutex<State>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(State {
        mode,
        ..Default::default()
    }));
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

fn setup(addr: SocketAddr, dir: &Path, mode: Mode) -> Result<(Uploader, PreparedUpload)> {
    let mut cfg = support::transport_config();
    cfg.connections = 6.try_into()?;
    cfg.gcs_transport = GcsTransportMode::GrpcTls;
    let provider = GcsTokenProvider::static_token(BearerToken::parse("test")?);
    let transport = Transport::with_gcs_write_emulator(cfg, addr, &provider)?;
    let bucket = GcsBucketTarget::new(
        "bucket".parse()?,
        GcsAuth::Bearer(BearerAuth::Provider(provider)),
    );
    let mut config = crate::upload::config_in(StateDir::new(dir.join("state"))?, 16 << 20, 1 << 20);
    if matches!(mode, Mode::Throttle | Mode::Busy) {
        config.retry.max_retries = 0;
    }
    config.gcs_shard_size = PartSize::new(5 << 20)?;
    config.gcs_sidecars = Some(dir.join("receipts"));
    let u = Uploader::with_transport(transport, config, upload::silent());
    let mut metadata = ObjectMetadata::new();
    metadata.insert("tag", "yes")?;
    let condition = match mode {
        Mode::Conflict => WritePrecondition::IfGenerationMatch("23".parse()?),
        Mode::Normal => WritePrecondition::Unconditional,
        _ => WritePrecondition::IfAbsent,
    };
    let j = u.prepare(UploadJob {
        source: UploadSource::open(dir.join("file"))?,
        target: UploadTarget::gcs(
            bucket.object("dest".parse()?),
            GcsWritePolicy::Write(condition),
        ),
        metadata,
        digest: ContentDigest::Report,
    })?;
    assert!(matches!(j.method(),UploadMethod::Sharded{plan} if plan.count()==2));
    Ok((u, j))
}

#[tokio::test]
async fn publish_settle_conflict_and_policy_fallback() -> Result<()> {
    let bytes = support::data(LEN, 42);
    for mode in [
        Mode::Normal,
        Mode::Lost,
        Mode::Conflict,
        Mode::Unsafe,
        Mode::Unknown,
    ] {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("file"), &bytes)?;
        let (addr, state) = server(mode).await;
        let (u, j) = setup(addr, dir.path(), mode)?;
        let report = u.upload(&j).await?;
        assert_eq!(report.sent_bytes, LEN as u64);
        assert_eq!(u.counters().bytes_confirmed, LEN as u64);
        assert!(u.counters().peak_buffered_bytes <= 16 << 20);
        assert_eq!(u.counters().buffered_bytes, 0);
        if mode == Mode::Unknown {
            assert!(matches!(report.outcome, UploadOutcome::Unknown { .. }));
            assert!(matches!(
                u.upload(&j).await?.outcome,
                UploadOutcome::Unknown { .. }
            ));
            assert_eq!(state.lock().unwrap().compose, 1);
            continue;
        }
        let s = state.lock().unwrap();
        assert_eq!(s.probes, 1);
        assert!(report.cleanup_pending.is_none());
        if mode == Mode::Unsafe {
            assert_eq!(s.starts, ["dest"]);
            assert!(matches!(report.method, UploadMethod::Resumable { .. }));
            assert_eq!(s.compose, 0);
        } else {
            assert_eq!((s.peak, s.deletes, s.compose), (2, 2, 1));
            // each shard streams over one persistent BidiWriteObject RPC and skips HEAD during proven cleanup
            assert_eq!(s.bidi_writes, 2);
            if mode == Mode::Normal {
                assert_eq!(s.gets, 0);
            }
            assert!(!s.objects.keys().any(|k| k.starts_with(".blob-beam-tmp/")));
        }
        if mode == Mode::Conflict {
            assert!(matches!(report.outcome, UploadOutcome::Conflict));
            assert!(!s.objects.contains_key("dest"));
        } else {
            let UploadOutcome::GcsUploaded {
                receipt,
                confirmed_by,
            } = report.outcome
            else {
                panic!()
            };
            assert_eq!(receipt.crc32c(), Crc32c::of(&bytes));
            assert_eq!(report.blake3, Some(Blake3Hex::digest(&bytes)));
            assert_eq!(
                confirmed_by,
                if mode == Mode::Lost {
                    Confirmation::Head
                } else {
                    Confirmation::Reply
                }
            );
            let sidecar = fs::read_dir(dir.path().join("receipts"))?.next().unwrap()?;
            let json: serde_json::Value = serde_json::from_slice(&fs::read(sidecar.path())?)?;
            assert_eq!(json["blake3"], report.blake3.unwrap().to_string());
        }
    }
    Ok(())
}

async fn checkpoint(dir: &Path) {
    timeout(Duration::from_secs(15), async {
        loop {
            for value in support::gcs_checkpoints(&dir.join("state")) {
                if value["shards"][0]["proof"].is_object() {
                    assert!(!value.to_string().contains("session-"));
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn restart_at_verified_shard() -> Result<()> {
    if let Ok(addr) = std::env::var("BB_SHARD_CHILD") {
        let (u, j) = setup(
            addr.parse()?,
            Path::new(&std::env::var("BB_SHARD_DIR")?),
            Mode::Hold,
        )?;
        panic!("interruption expected, got {:?}", u.upload(&j).await);
    }
    let dir = tempfile::tempdir()?;
    let bytes = support::data(LEN, 42);
    fs::write(dir.path().join("file"), &bytes)?;
    let (addr, state) = server(Mode::Hold).await;
    let mut child = Command::new(std::env::current_exe()?)
        .args(["--exact", "gcs_grpc::shards::restart_at_verified_shard"])
        .env("BB_SHARD_CHILD", addr.to_string())
        .env("BB_SHARD_DIR", dir.path())
        .spawn()?;
    checkpoint(dir.path()).await;
    child.kill()?;
    child.wait()?;
    {
        let mut s = state.lock().unwrap();
        s.mode = Mode::Offline;
        s.resume.notify_one();
    }
    let (u, j) = setup(addr, dir.path(), Mode::Lost)?;
    assert!(u.upload(&j).await.is_err());
    {
        let mut s = state.lock().unwrap();
        assert_eq!((s.deletes, s.objects.len()), (0, 1));
        s.mode = Mode::Lost;
    }
    let report = u.upload(&j).await?;
    assert_eq!(report.parts_resumed, 1);
    assert_eq!(report.sent_bytes, (LEN - (8 << 20)) as u64);
    assert_eq!(report.blake3, Some(Blake3Hex::digest(&bytes)));
    let s = state.lock().unwrap();
    assert_eq!((s.starts.len(), s.compose, s.deletes), (3, 1, 2));
    Ok(())
}

#[tokio::test]
async fn deferred_shard_or_compose_keeps_verified_progress() -> Result<()> {
    for mode in [Mode::Throttle, Mode::Busy] {
        let dir = tempfile::tempdir()?;
        let bytes = support::data(LEN, 77);
        fs::write(dir.path().join("file"), &bytes)?;
        let (addr, state) = server(mode).await;
        let (u, j) = setup(addr, dir.path(), mode)?;
        let release = async {
            if mode == Mode::Throttle {
                checkpoint(dir.path()).await;
                state.lock().unwrap().resume.notify_one();
            }
        };
        let (result, ()) = tokio::join!(u.upload(&j), release);
        let error = result.unwrap_err();
        let journal = fs::read_dir(dir.path().join("state"))?
            .flatten()
            .map(|e| e.path())
            .find(|path| path.extension().is_some_and(|e| e == "json"))
            .unwrap();
        assert!(
            error
                .to_string()
                .contains(journal.file_stem().unwrap().to_str().unwrap())
        );
        let saved = if mode == Mode::Throttle { 1 } else { 2 };
        {
            let mut s = state.lock().unwrap();
            assert_eq!((s.deletes, s.objects.len()), (0, saved));
            assert!(s.sessions.is_empty());
            s.mode = Mode::Lost;
        }
        let r = u.upload(&j).await?;
        assert_eq!(r.parts_resumed, saved as u32);
        assert_eq!(
            r.sent_bytes,
            if saved == 1 {
                (LEN - (8 << 20)) as u64
            } else {
                0
            }
        );
        assert_eq!(r.blake3, Some(Blake3Hex::digest(&bytes)));
        assert_eq!(state.lock().unwrap().deletes, 2);
    }
    Ok(())
}

#[tokio::test]
async fn denied_restart_cleans_up_before_single_stream_fallback() -> Result<()> {
    for mode in [Mode::Denied, Mode::IamDenied] {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("file"), support::data(LEN, 11))?;
        let (addr, state) = server(Mode::Busy).await;
        let (first, job) = setup(addr, dir.path(), Mode::Busy)?;
        assert!(first.upload(&job).await.is_err());
        state.lock().unwrap().mode = mode;
        let (u, j) = setup(addr, dir.path(), mode)?;
        assert!(u.upload(&j).await.is_err());
        assert_eq!(state.lock().unwrap().deletes, 2);
        let report = u.upload(&j).await?;
        assert!(matches!(report.method, UploadMethod::Resumable { .. }));
        let s = state.lock().unwrap();
        assert_eq!(s.probes, 2);
        assert_eq!(s.objects.keys().collect::<Vec<_>>(), ["dest"]);
    }
    Ok(())
}

#[tokio::test]
async fn vanished_compose_source_requires_settlement() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("file"), support::data(LEN, 31))?;
    let (addr, state) = server(Mode::Busy).await;
    let (u, j) = setup(addr, dir.path(), Mode::Busy)?;
    assert!(u.upload(&j).await.is_err());
    {
        let mut s = state.lock().unwrap();
        assert_eq!(s.objects.len(), 2);
        s.objects.clear();
        s.mode = Mode::Lost;
    }
    let report = u.upload(&j).await?;
    assert!(matches!(report.outcome, UploadOutcome::Unknown { .. }));
    assert!(report.cleanup_pending.is_some());
    let s = state.lock().unwrap();
    assert_eq!((s.compose, s.starts.len()), (1, 2));
    Ok(())
}

#[tokio::test]
async fn retry_cleanup_preserves_original_confirmation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("file"), support::data(LEN, 13))?;
    let (addr, state) = server(Mode::Cleanup).await;
    let (u, j) = setup(addr, dir.path(), Mode::Cleanup)?;
    let original = u.upload(&j).await?;
    assert!(original.cleanup_pending.is_some());
    state.lock().unwrap().mode = Mode::Lost;
    let recovered = u.upload(&j).await?;
    assert!(recovered.cleanup_pending.is_none());
    assert!(matches!(
        recovered.outcome,
        UploadOutcome::GcsUploaded {
            confirmed_by: Confirmation::Reply,
            ..
        }
    ));
    assert_eq!(recovered.sent_bytes, 0);
    let s = state.lock().unwrap();
    assert_eq!((s.compose, s.deletes), (1, 2));
    Ok(())
}

#[tokio::test]
async fn large_file_hash_grid_is_bounded_independently_of_replay_memory() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::File::create(dir.path().join("file"))?.set_len(5 << 40)?;
    let (addr, _) = server(Mode::Normal).await;
    let (_, j) = setup(addr, dir.path(), Mode::Normal)?;
    let UploadMethod::Sharded { plan } = j.method() else {
        panic!()
    };
    let geometry = serde_json::to_value(plan)?;
    assert_eq!(geometry["alignment"], 1u64 << 30);
    Ok(())
}

#[tokio::test]
async fn cancellation_drains_sessions_and_removes_shards() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("file"), support::data(LEN, 13))?;
    let (addr, state) = server(Mode::Hold).await;
    let (u, j) = setup(addr, dir.path(), Mode::Hold)?;
    let task = tokio::spawn(async move { u.upload(&j).await });
    checkpoint(dir.path()).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    state.lock().unwrap().resume.notify_one();
    timeout(Duration::from_secs(10), async {
        while state.lock().unwrap().deletes == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let s = state.lock().unwrap();
    assert_eq!((s.cancels, s.deletes, s.compose), (1, 1, 0));
    assert!(s.objects.is_empty() && s.sessions.is_empty());
    Ok(())
}

#[tokio::test]
async fn split_ranges_preserve_object_and_file_relative_hashes() -> Result<()> {
    use blob_beam::upload::{
        BulkUploadOptions, LocalRange, UploadPlan, WholeFileDigest, WholeFileDigestMode,
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("file");
    let first = 16 << 20;
    let bytes = support::data(first + LEN, 77);
    fs::write(&path, &bytes)?;
    let (addr, state) = server(Mode::Normal).await;
    let (u, j) = setup(addr, dir.path(), Mode::Normal)?;
    let UploadTarget::Gcs(target, policy) = &j.job().target else {
        unreachable!()
    };
    let bucket = GcsBucketTarget::new(target.identity().bucket.clone(), target.auth().clone());
    let mut jobs = Vec::new();
    for (key, start, end) in [("a", 0, first), ("b", first, bytes.len())] {
        let source = UploadSource::open_range(
            &path,
            LocalRange {
                offset: start as u64,
                len: (end - start) as u64,
            },
        )?;
        jobs.push(UploadJob {
            source,
            target: UploadTarget::gcs(bucket.object(key.parse()?), *policy),
            ..j.job().clone()
        });
    }
    let plan = UploadPlan {
        jobs,
        whole_files: vec![WholeFileDigest {
            jobs: vec![0, 1],
            mode: WholeFileDigestMode::Report,
        }],
        ..Default::default()
    };
    let r = u.upload_plan(&plan, BulkUploadOptions::default()).await?;
    assert_eq!(r.whole_files[0].blake3, Some(Blake3Hex::digest(&bytes)));
    assert_eq!(
        r.objects[1].blake3,
        Some(Blake3Hex::digest(&bytes[first..]))
    );
    assert_eq!(r.confirmed_bytes(), bytes.len() as u64);
    assert!(u.counters().peak_buffered_bytes <= 16 << 20);
    assert_eq!(state.lock().unwrap().probes, 1);
    Ok(())
}

#[tokio::test]
async fn streaming_shard_resumes_from_query_write_status_after_mid_stream_drop() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let bytes = support::data(LEN, 91);
    fs::write(dir.path().join("file"), &bytes)?;
    let (addr, state) = server(Mode::MidShardFault).await;
    let (u, j) = setup(addr, dir.path(), Mode::MidShardFault)?;
    let report = timeout(Duration::from_secs(15), u.upload(&j)).await??;
    let UploadOutcome::GcsUploaded { receipt, .. } = report.outcome else {
        panic!("expected uploaded receipt, got {:?}", report.outcome);
    };
    assert_eq!(receipt.crc32c(), Crc32c::of(&bytes));
    assert_eq!(report.blake3, Some(Blake3Hex::digest(&bytes)));
    assert_eq!(report.retries, 1);
    assert!(report.cleanup_pending.is_none());
    let s = state.lock().unwrap();
    assert_eq!(s.early_drops, 1);
    assert_eq!(s.bidi_writes, 3);
    assert_eq!(s.queries, 1);
    assert_eq!(s.deletes, 2);
    assert_eq!(s.gets, 0);
    Ok(())
}

#[tokio::test]
async fn mixed_small_and_sharded_plan_falls_back_when_lane_cap_is_tight() -> Result<()> {
    use blob_beam::upload::{BulkUploadOptions, UploadPlan};

    let dir = tempfile::tempdir()?;
    let large_bytes = support::data(LEN, 103);
    let large_path = dir.path().join("file");
    fs::write(&large_path, &large_bytes)?;
    let (addr, state) = server(Mode::Normal).await;
    let (u, j) = setup(addr, dir.path(), Mode::Normal)?;
    let UploadTarget::Gcs(target, policy) = &j.job().target else {
        unreachable!()
    };
    let bucket = GcsBucketTarget::new(target.identity().bucket.clone(), target.auth().clone());
    // 16 MiB pool with four 1 MiB single-PUT files reserves 4 MiB for the small lane, leaving a
    // 12 MiB large-lane cap (< 16 MiB stream budget), so the sharded upload must fall back to
    // zero-copy 8 MiB windows instead of deadlocking
    let mut jobs = vec![j.job().clone()];
    for i in 0..4u64 {
        let small_path = dir.path().join(format!("small-{i}"));
        fs::write(&small_path, support::data(1 << 20, 104 + i))?;
        jobs.push(UploadJob {
            source: UploadSource::open(&small_path)?,
            target: UploadTarget::gcs(bucket.object(format!("small-{i}").parse()?), *policy),
            ..j.job().clone()
        });
    }
    let plan = UploadPlan {
        jobs,
        ..Default::default()
    };
    let report = tokio::time::timeout(
        Duration::from_secs(15),
        u.upload_plan(&plan, BulkUploadOptions::default()),
    )
    .await??;
    assert_eq!(report.objects.len(), 5);
    assert!(
        report
            .objects
            .iter()
            .all(|o| matches!(o.outcome, UploadOutcome::GcsUploaded { .. }))
    );
    assert!(u.counters().peak_buffered_bytes <= 16 << 20);
    // shard 0 (8 MiB = 1 window) + shard 1 (>8 MiB = 2 windows on fallback) + 4 small writes = 7
    assert_eq!(state.lock().unwrap().bidi_writes, 7);
    Ok(())
}

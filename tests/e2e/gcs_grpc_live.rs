//! Live Storage v2 tests. The caller provisions and deletes the temporary bucket

use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use blob_beam::checksum::Crc32c;
use blob_beam::gcs::{GcsBucketTarget, GcsSelection, GcsTransportMode};
use blob_beam::gcs_auth::GcsAuth;
use blob_beam::source::BearerToken;
use blob_beam::upload::{
    self, ContentDigest, DeleteTarget, GcsWritePolicy, ObjectMetadata, UploadJob, UploadOutcome,
    UploadSource, UploadTarget, Uploader, WritePrecondition,
};
use blob_beam::{FetchConfig, Fetcher, SourceResolver, Transport, TransportConfig};
use bytes::Bytes;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::client::Grpc;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status};
use tonic_prost::ProstCodec;

use super::storage::{
    BidiReadObjectRequest, BidiReadObjectResponse, BidiReadObjectSpec, BidiWriteObjectRequest,
    FirstMessage, Object, ReadRange, StartResumableWriteRequest, UploadId, WriteObjectSpec,
    WriteResponse, WriteStatus,
};
use super::{checksums, data};

struct Live {
    bucket: String,
    token: BearerToken,
    channel: Channel,
}

pub(crate) async fn cloud(args: &[&str]) -> Vec<u8> {
    let args: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
    tokio::task::spawn_blocking(move || {
        let mut child = Command::new("gcloud")
            .args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let mut stderr = child.stderr.take().unwrap();
        let read_out = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stdout.read_to_end(&mut buf);
            buf
        });
        let read_err = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stderr.read_to_end(&mut buf);
            buf
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                let _ = read_out.join();
                let _ = read_err.join();
                panic!("gcloud timed out after 30s");
            }
            std::thread::sleep(Duration::from_millis(25));
        };
        let out = read_out.join().unwrap();
        let _ = read_err.join();
        assert!(status.success(), "gcloud failed");
        out
    })
    .await
    .unwrap()
}

impl Live {
    async fn new() -> Self {
        assert!(std::env::var("CLOUDSDK_CORE_PROJECT").is_ok_and(|v| !v.trim().is_empty()));
        let bucket = std::env::var("BB_GCS_GRPC_BUCKET").unwrap();
        let id = bucket
            .strip_prefix("bbgcs-")
            .unwrap()
            .strip_suffix("-pr5")
            .unwrap();
        assert!(id.len() == 12 && id.bytes().all(|b| b.is_ascii_hexdigit()));
        let token = BearerToken::parse(
            std::str::from_utf8(&cloud(&["auth", "print-access-token"]).await)
                .unwrap()
                .trim(),
        )
        .unwrap();
        let channel = Endpoint::from_static("https://storage.googleapis.com:443")
            .tls_config(ClientTlsConfig::new().with_webpki_roots())
            .unwrap()
            .connect()
            .await
            .unwrap();
        Self {
            bucket,
            token,
            channel,
        }
    }
    fn resource(&self) -> String {
        format!("projects/_/buckets/{}", self.bucket)
    }
    fn request<T>(&self, input: T, bidi: bool) -> Request<T> {
        let mut r = Request::new(input);
        let mut token =
            tonic::metadata::MetadataValue::try_from(self.token.header_value().as_bytes()).unwrap();
        token.set_sensitive(true);
        r.metadata_mut().insert("authorization", token);
        let name = if bidi {
            self.resource()
        } else {
            self.resource().replace('/', "%2F")
        };
        r.metadata_mut().insert(
            "x-goog-request-params",
            format!("bucket={name}").parse().unwrap(),
        );
        r.set_timeout(Duration::from_secs(30));
        r
    }
    async fn rpc(&self) -> Grpc<Channel> {
        let mut grpc = Grpc::new(self.channel.clone());
        grpc.ready().await.unwrap();
        grpc
    }
    async fn start(&self, spec: WriteObjectSpec) -> UploadId {
        let req = self.request(
            StartResumableWriteRequest {
                write_object_spec: Some(spec),
            },
            false,
        );
        self.rpc()
            .await
            .unary(
                req,
                "/google.storage.v2.Storage/StartResumableWrite"
                    .parse()
                    .unwrap(),
                ProstCodec::default(),
            )
            .await
            .map_err(|e| e.code())
            .unwrap()
            .into_inner()
    }
    async fn cp(&self, key: &str, bytes: &[u8]) {
        let f = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(f.path(), bytes).unwrap();
        cloud(&["storage", "cp", f.path().to_str().unwrap(), key]).await;
    }
    async fn generation(&self, key: &str) -> i64 {
        std::str::from_utf8(
            &cloud(&[
                "storage",
                "objects",
                "describe",
                key,
                "--format=value(generation)",
            ])
            .await,
        )
        .unwrap()
        .trim()
        .parse()
        .unwrap()
    }
    async fn bidi_probe(&self, name: &str, generation: i64) -> Result<Bytes, Status> {
        let req = BidiReadObjectRequest {
            read_object_spec: Some(BidiReadObjectSpec {
                bucket: self.resource(),
                object: name.into(),
                if_generation_match: Some(generation),
                ..Default::default()
            }),
            read_ranges: vec![ReadRange {
                read_offset: 0,
                read_length: 9,
                read_id: 1,
            }],
        };
        let mut stream = self
            .rpc()
            .await
            .streaming(
                self.request(tokio_stream::once(req), true),
                "/google.storage.v2.Storage/BidiReadObject".parse().unwrap(),
                ProstCodec::<_, BidiReadObjectResponse>::default(),
            )
            .await?
            .into_inner();
        let mut bytes = Vec::new();
        while let Some(reply) = stream.message().await? {
            for entry in reply.object_data_ranges {
                bytes.extend(entry.checksummed_data.unwrap().content);
            }
        }
        Ok(bytes.into())
    }
}

fn transport(mode: GcsTransportMode) -> Transport {
    Transport::new(TransportConfig {
        gcs_transport: mode,
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
#[ignore = "requires BB_GCS_GRPC_BUCKET, CLOUDSDK_CORE_PROJECT and gcloud"]
async fn tls_objects() {
    let live = Live::new().await;
    let auth = GcsAuth::static_token(live.token.clone());
    let bucket = GcsBucketTarget::new(live.bucket.parse().unwrap(), auth.clone());
    let resolver = SourceResolver {
        gcs_auth: auth,
        ..Default::default()
    };
    let transport = transport(GcsTransportMode::GrpcTls);
    let uploader = Uploader::with_transport(
        transport.clone(),
        crate::upload::config(8 << 20, 1 << 20),
        upload::silent(),
    );
    let fetch = Fetcher::with_transport(
        transport,
        FetchConfig::default(),
        blob_beam::engine::silent(),
    );
    let run = rand::random::<u64>();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input");
    let small = b"123456789".to_vec();
    let large = vec![42; (8 << 20) + 1];
    let mut sources = Vec::new();
    assert!(uploader.gcs_staging_compatible(&bucket).await.unwrap());
    println!("GetBucket verified compatible staging policy");
    for (name, bytes) in [("single", &small), ("multi", &large)] {
        let name = format!("{run}-{name}");
        let url = format!("gs://{}/{name}", live.bucket);
        std::fs::write(&path, bytes).unwrap();
        let target = bucket.object(name.parse().unwrap());
        let job = uploader
            .prepare(UploadJob {
                target: UploadTarget::gcs(
                    target.clone(),
                    GcsWritePolicy::Write(WritePrecondition::IfAbsent),
                ),
                source: UploadSource::open(&path).unwrap(),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            })
            .unwrap();
        let UploadOutcome::GcsUploaded { receipt, .. } =
            uploader.upload(&job).await.unwrap().outcome
        else {
            panic!("missing GCS receipt")
        };
        assert_eq!(receipt.crc32c(), Crc32c::of(bytes));
        assert!(cloud(&["storage", "cat", &url]).await == *bytes);
        let crc = cloud(&[
            "storage",
            "objects",
            "describe",
            &url,
            "--format=value(crc32c_hash)",
        ])
        .await;
        assert_eq!(
            std::str::from_utf8(&crc).unwrap().trim(),
            receipt.crc32c().to_string()
        );
        println!(
            "BidiWriteObject {} bytes, CRC32C {}, HTTP bytes match",
            bytes.len(),
            receipt.crc32c()
        );
        let entries = uploader.list_objects(&bucket, &name, None).await.unwrap();
        assert_eq!(entries.len(), 1);
        let snapshot = entries.into_iter().next().unwrap();
        assert_eq!(snapshot.generation(), receipt.generation());
        let obj = resolver
            .resolve_gcs(target.identity(), GcsSelection::Current)
            .unwrap();
        let download = blob_beam::DownloadJob {
            object: obj,
            dest: dir.path().join(&name),
            size: Some(bytes.len() as u64),
            force: false,
            verification: blob_beam::Verification::None,
        };
        let report = fetch.download(&download).await.unwrap();
        if bytes.len() > 1 << 20 {
            assert!(report.chunks_total > 1);
        }
        assert!(std::fs::read(&download.dest).unwrap() == *bytes);
        println!(
            "GetObject, ListObjects and ReadObject verified {} bytes",
            bytes.len()
        );
        if bytes.len() == 9 {
            match live
                .bidi_probe(&name, receipt.generation().get() as i64)
                .await
            {
                Ok(body) => {
                    assert_eq!(body.as_ref(), bytes);
                    println!("BidiReadObject OK");
                }
                Err(s) => {
                    assert_eq!(s.code(), Code::PermissionDenied);
                    let expected = format!(
                        "The BidiReadObject RPC is not yet available for general use, or for bucket ({}) or its project.",
                        live.bucket
                    );
                    assert!(s.message() == expected, "unrecognized denial");
                    println!("BidiReadObject PermissionDenied: {expected}");
                }
            }
        }
        sources.push(snapshot);
    }
    let dest = bucket.object(format!("{run}-composed").parse().unwrap());
    let UploadOutcome::GcsUploaded { receipt, .. } = uploader
        .compose_gcs(
            &dest,
            &sources,
            WritePrecondition::IfAbsent,
            ObjectMetadata::new(),
        )
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        receipt.crc32c(),
        Crc32c::of(&small).combine(Crc32c::of(&large), large.len() as u64)
    );
    uploader
        .delete_object(DeleteTarget::Gcs(&dest, receipt.generation()))
        .await
        .unwrap();
    assert!(
        uploader
            .list_objects(&bucket, dest.identity().object.as_str(), None)
            .await
            .unwrap()
            .is_empty()
    );
    println!("ComposeObject and generation-specific DeleteObject verified");
}

#[tokio::test]
#[ignore = "requires BB_GCS_GRPC_BUCKET, CLOUDSDK_CORE_PROJECT and gcloud"]
async fn tls_write_barriers_and_recovery() {
    let live = Live::new().await;
    for (resumable, replace, recover) in [
        (true, false, true),
        (false, false, false),
        (false, true, false),
        (true, false, false),
        (true, true, false),
    ] {
        let name = format!("race-{}", rand::random::<u64>());
        let key = format!("gs://{}/{name}", live.bucket);
        let guard = if replace {
            live.cp(&key, b"original").await;
            live.generation(&key).await
        } else {
            0
        };
        let spec = WriteObjectSpec {
            resource: Some(Object {
                bucket: live.resource(),
                name,
                ..Default::default()
            }),
            if_generation_match: Some(guard),
            appendable: (!resumable).then_some(false),
            object_size: None,
        };
        let first = if resumable {
            FirstMessage::UploadId(live.start(spec).await.upload_id)
        } else {
            FirstMessage::Spec(Box::new(spec))
        };
        let chunk = Bytes::from(vec![1; 256 << 10]);
        let (tx, rx) = mpsc::channel(1);
        tx.send(BidiWriteObjectRequest {
            first_message: Some(first.clone()),
            checksummed_data: Some(data(chunk.clone())),
            flush: true,
            state_lookup: true,
            ..Default::default()
        })
        .await
        .ok()
        .unwrap();
        let stream = |rx| async {
            live.rpc()
                .await
                .streaming(
                    live.request(ReceiverStream::new(rx), true),
                    "/google.storage.v2.Storage/BidiWriteObject"
                        .parse()
                        .unwrap(),
                    ProstCodec::<BidiWriteObjectRequest, WriteResponse>::default(),
                )
                .await
                .map_err(|e| e.code())
                .unwrap()
                .into_inner()
        };
        let mut replies = stream(rx).await;
        let reply = replies
            .message()
            .await
            .map_err(|e| e.code())
            .unwrap()
            .unwrap();
        let Some(WriteStatus::PersistedSize(n)) = reply.write_status else {
            panic!("missing write progress")
        };
        println!("initial write acknowledged, persisted {n}");
        assert!(n == chunk.len() as i64 || (!resumable && n == 0));
        let mut complete = chunk.to_vec();
        complete.push(7);
        let mut finish = BidiWriteObjectRequest {
            write_offset: chunk.len() as i64,
            checksummed_data: Some(data(Bytes::from_static(&[7]))),
            object_checksums: Some(checksums(&complete)),
            finish_write: true,
            ..Default::default()
        };
        if recover {
            drop(replies);
            drop(tx);
            let FirstMessage::UploadId(id) = first else {
                unreachable!()
            };
            let req = live.request(
                UploadId {
                    upload_id: id.clone(),
                },
                false,
            );
            let status = live
                .rpc()
                .await
                .unary(
                    req,
                    "/google.storage.v2.Storage/QueryWriteStatus"
                        .parse()
                        .unwrap(),
                    ProstCodec::<_, WriteResponse>::default(),
                )
                .await
                .map_err(|e| e.code())
                .unwrap()
                .into_inner();
            assert!(
                matches!(status.write_status,Some(WriteStatus::PersistedSize(n)) if n==finish.write_offset)
            );
            finish.first_message = Some(FirstMessage::UploadId(id));
            let (tx, rx) = mpsc::channel(1);
            tx.send(finish).await.ok().unwrap();
            drop(tx);
            let mut replies = stream(rx).await;
            let result = replies
                .message()
                .await
                .map_err(|e| e.code())
                .unwrap()
                .unwrap();
            assert!(matches!(
                result.write_status,
                Some(WriteStatus::Resource(_))
            ));
            assert!(
                replies
                    .message()
                    .await
                    .map_err(|e| e.code())
                    .unwrap()
                    .is_none()
            );
            assert_eq!(cloud(&["storage", "cat", &key]).await, complete);
            println!("Interrupted after status, QueryWriteStatus and resume confirmed at 262144");
            continue;
        }
        live.cp(&key, b"competitor").await;
        let before = live.generation(&key).await;
        tx.send(finish).await.ok().unwrap();
        drop(tx);
        let code = loop {
            match replies.message().await {
                Ok(Some(_)) => continue,
                Ok(None) => break Code::Ok,
                Err(e) => {
                    assert!(
                        e.message()
                            == "At least one of the pre-conditions you specified did not hold."
                    );
                    break e.code();
                }
            }
        };
        let survived = live.generation(&key).await == before
            && cloud(&["storage", "cat", &key]).await == b"competitor";
        println!(
            "resumable={resumable}, replace={replace}, final {code:?}, competitor survived={survived}"
        );
        assert!(survived && matches!(code, Code::FailedPrecondition | Code::AlreadyExists));
    }
}

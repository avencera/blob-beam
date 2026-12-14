//! Cloud Storage publication and recovery contracts

use blob_beam::checksum::Crc32c;
use blob_beam::gcs::{GcsBucketName, Generation};
use std::process::Command;

/// Runs only in an explicitly provisioned, temporary bucket
#[tokio::test]
#[ignore = "requires an authorized temporary Cloud Storage bucket and gcloud"]
async fn live_resumable_finalization_barriers() {
    let project = std::env::var("CLOUDSDK_CORE_PROJECT").unwrap();
    assert!(!project.trim().is_empty());
    let bucket = std::env::var("BB_GCS_RACE_BUCKET")
        .unwrap()
        .parse::<GcsBucketName>()
        .unwrap();
    let id = bucket
        .as_str()
        .strip_prefix("bbgcs-")
        .unwrap()
        .strip_suffix("-data")
        .unwrap()
        .rsplit('-')
        .next()
        .unwrap();
    assert!(id.len() == 12 && id.bytes().all(|b| b.is_ascii_hexdigit()));
    let token = std::env::var("GOOGLE_OAUTH_ACCESS_TOKEN").unwrap();
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let storage = |args: &[&str]| {
        let result = Command::new("gcloud")
            .args(["--project", &project, "storage"])
            .args(args)
            .output()
            .unwrap();
        assert!(result.status.success(), "gcloud storage failed");
        String::from_utf8(result.stdout).unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("payload");
    let write = |key: &str, bytes: &[u8]| {
        std::fs::write(&path, bytes).unwrap();
        storage(&["cp", path.to_str().unwrap(), key]);
    };
    let mut results = Vec::new();
    let run = rand::random::<u64>();
    for name in ["absent", "replace"] {
        let object = format!("race-{run}-{name}");
        let key = format!("gs://{bucket}/{object}");
        let condition = if name == "absent" {
            "0".to_string()
        } else {
            write(&key, b"original");
            storage(&["objects", "describe", &key, "--format=value(generation)"])
                .trim()
                .parse::<Generation>()
                .unwrap()
                .to_string()
        };
        let reply = http
            .post(format!(
                "https://storage.googleapis.com/upload/storage/v1/b/{bucket}/o"
            ))
            .query(&[
                ("uploadType", "resumable"),
                ("name", &object),
                ("ifGenerationMatch", &condition),
            ])
            .bearer_auth(&token)
            .header("Content-Type", "application/json")
            .body("{}")
            .send()
            .await
            .expect("initiation");
        assert_eq!(reply.status(), 200);
        let location = url::Url::parse(reply.headers()["location"].to_str().unwrap()).unwrap();
        assert_eq!(
            location.origin().ascii_serialization(),
            "https://storage.googleapis.com"
        );
        let bytes = vec![7; 8 << 20];
        let crc = Crc32c::of(&bytes).combine(Crc32c::of(b"x"), 1);
        let first = http
            .put(location.clone())
            .bearer_auth(&token)
            .header("Content-Range", "bytes 0-8388607/*")
            .body(bytes)
            .send()
            .await
            .map_err(|_| "first PUT failed")
            .unwrap();
        assert_eq!(first.status(), 308);
        assert_eq!(first.headers()["range"], "bytes=0-8388607");
        write(&key, b"competitor");
        let generation = || {
            storage(&["objects", "describe", &key, "--format=value(generation)"])
                .trim()
                .parse::<Generation>()
                .unwrap()
        };
        let before = generation();
        let reply = http
            .put(location)
            .bearer_auth(&token)
            .header("Content-Range", "bytes 8388608-8388608/8388609")
            .header("X-Goog-Hash", format!("crc32c={crc}"))
            .body("x")
            .send()
            .await
            .map_err(|_| "final PUT failed")
            .unwrap();
        let after = generation();
        let survived = before == after && storage(&["cat", &key]) == "competitor";
        println!(
            "race {name}, condition {condition}, first 308, competitor {before}, final {}, stored {after}, survived {survived}",
            reply.status()
        );
        results.push((reply.status().as_u16(), survived));
    }
    assert_eq!(results, [(412, true), (412, true)]);
}

use crate::mock_gcp::MockGcp;
use crate::support::transport_config;
use blob_beam::Transport;
use blob_beam::gcs::GcsBucketTarget;
use blob_beam::gcs_auth::{BearerAuth, GcsAuth, GcsTokenProvider, MetadataServer};
use blob_beam::upload::{
    self, BulkUploadOptions, Confirmation, ContentDigest, ContentHeader, GcsWritePolicy,
    GrowingFile, GrowingJob, GrowingLen, ObjectMetadata, StreamDigest, StreamPartSize, UploadJob,
    UploadMethod, UploadOutcome, UploadPlan, UploadSource, UploadTarget, Uploader,
    WritePrecondition, WriterJob,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const CHUNK: usize = 8 << 20;
const WAIT: Duration = Duration::from_secs(10);
const WRITE: GcsWritePolicy = GcsWritePolicy::Write(WritePrecondition::Unconditional);

struct Mock {
    listener: TcpListener,
    auth: MockGcp,
    bucket: GcsBucketTarget,
    uploader: Uploader,
}
struct Request {
    socket: TcpStream,
    path: String,
    headers: HashMap<String, String>,
    bytes: Vec<u8>,
}
impl Request {
    async fn respond(mut self, status: u16, headers: &str, body: &str) {
        self.socket.write_all(format!("HTTP/1.1 {status} Test\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n{body}",body.len()).as_bytes()).await.unwrap();
    }
    async fn stored(self) {
        let crc = Crc32c::of(&self.bytes);
        let size = self.bytes.len();
        assert_eq!(self.headers["x-goog-hash"], format!("crc32c={crc}"));
        self.respond(200,&format!("x-goog-generation: 17\r\nx-goog-stored-content-length: {size}\r\nx-goog-hash: crc32c={crc}\r\n"),"").await;
    }
}
impl Mock {
    async fn new(single: usize) -> Self {
        Self::with_connections(single, transport_config().connections.get()).await
    }
    async fn with_connections(single: usize, connections: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let auth = MockGcp::start(Vec::new()).await;
        let provider =
            GcsTokenProvider::metadata(MetadataServer::new(&auth.base()).unwrap()).unwrap();
        let mut transport_cfg = transport_config();
        transport_cfg.connections = std::num::NonZeroUsize::new(connections).unwrap();
        let transport = Transport::with_gcs_write_emulator(
            transport_cfg,
            listener.local_addr().unwrap(),
            &provider,
        )
        .unwrap();
        let bucket = GcsBucketTarget::new(
            "bucket".parse().unwrap(),
            GcsAuth::Bearer(BearerAuth::Provider(provider)),
        );
        let uploader = Uploader::with_transport(
            transport,
            crate::upload::config(CHUNK as u64, single as u64),
            upload::silent(),
        );
        Self {
            listener,
            auth,
            bucket,
            uploader,
        }
    }
    async fn next(&self, method: &str) -> Request {
        timeout(WAIT, async {
            let (socket, _) = self.listener.accept().await.unwrap();
            let mut stream = BufReader::new(socket);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            let mut words = line.split_whitespace();
            let actual = words.next().unwrap().to_owned();
            assert_eq!(actual, method);
            let path = words.next().unwrap().to_owned();
            let mut headers = HashMap::new();
            loop {
                line.clear();
                stream.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
            }
            assert!(headers["authorization"].starts_with("Bearer "));
            let mut bytes = vec![
                0;
                headers
                    .get("content-length")
                    .map_or(0, |n| n.parse().unwrap())
            ];
            stream.read_exact(&mut bytes).await.unwrap();
            Request {
                socket: stream.into_inner(),
                path,
                headers,
                bytes,
            }
        })
        .await
        .expect("missing GCS request")
    }
    fn target(&self, key: &str, policy: GcsWritePolicy) -> UploadTarget {
        UploadTarget::gcs(self.bucket.object(key.parse().unwrap()), policy)
    }
    fn writer(&self, policy: GcsWritePolicy) -> upload::UploadWriter {
        self.uploader
            .writer(WriterJob {
                target: self.target("dir/key", policy),
                metadata: ObjectMetadata::new(),
                digest: StreamDigest::Report,
                part_size: StreamPartSize::Default,
            })
            .unwrap()
    }
    async fn start(&self, query: &str) -> String {
        let post = self.next("POST").await;
        assert_eq!(
            post.path,
            format!("/upload/storage/v1/b/bucket/o?uploadType=resumable&name=dir%2Fkey{query}")
        );
        let value: Value = serde_json::from_slice(&post.bytes).unwrap();
        let marker = value["metadata"]["blob-beam-write"]
            .as_str()
            .unwrap()
            .to_owned();
        let location = format!(
            "Location: http://{}/private-capability?upload_id={}\r\n",
            self.listener.local_addr().unwrap(),
            rand::random::<u64>()
        );
        post.respond(200, &location, "").await;
        marker
    }
}
fn resource(bytes: &[u8], marker: &str) -> Value {
    json!({"bucket":"bucket","name":"dir/key","generation":"17","size":bytes.len().to_string(),"crc32c":Crc32c::of(bytes),"metadata":{"blob-beam-write":marker}})
}

#[tokio::test]
async fn xml_put_lookahead_condition_refresh_and_pinned_readback() {
    let mock = Mock::new(CHUNK).await;
    for data in [&[][..], b"abc", &vec![42; CHUNK]] {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfAbsent));
        writer.write_all(data).await.unwrap();
        let run = async {
            let first = mock.next("PUT").await;
            assert_eq!(first.path, "/bucket/dir/key");
            assert_eq!(first.bytes, data);
            assert_eq!(first.headers["x-goog-if-generation-match"], "0");
            assert!(!first.headers.contains_key("if-none-match"));
            let marker = first.headers["x-goog-meta-blob-beam-write"].clone();
            assert_eq!(marker.as_bytes()[14], b'4');
            let old = first.headers["authorization"].clone();
            first.respond(401, "", "").await;
            let retry = mock.next("PUT").await;
            assert!(old != retry.headers["authorization"]);
            assert_eq!(retry.bytes, data);
            assert_eq!(retry.headers["x-goog-meta-blob-beam-write"], marker);
            retry.respond(200, "x-goog-generation: 17\r\n", "").await;
            let get = mock.next("GET").await;
            assert_eq!(get.path, "/storage/v1/b/bucket/o/dir%2Fkey?generation=17");
            get.respond(200, "", &resource(data, &marker).to_string())
                .await;
        };
        let (report, ()) = tokio::join!(writer.finish(), run);
        let report = report.unwrap();
        assert_eq!(report.method, UploadMethod::Single);
        assert_eq!(
            report.blake3.unwrap().to_string(),
            blake3::hash(data).to_hex().as_str()
        );
        assert_eq!(report.confirmed_bytes, data.len() as u64);
        assert!(matches!(
            report.outcome,
            UploadOutcome::GcsUploaded {
                confirmed_by: Confirmation::Reply,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn transient_settlement_reads_retry_without_replaying_put() {
    let mock = Mock::with_connections(CHUNK, 96).await;
    let mut writer = mock.writer(WRITE);
    writer.write_all(b"abc").await.unwrap();
    let server = async {
        let put = mock.next("PUT").await;
        let marker = put.headers["x-goog-meta-blob-beam-write"].clone();
        put.respond(503, "", "").await;
        mock.next("GET").await.respond(503, "", "").await;
        let readback = mock.next("GET").await;
        assert_eq!(readback.path, "/storage/v1/b/bucket/o/dir%2Fkey");
        readback
            .respond(200, "", &resource(b"abc", &marker).to_string())
            .await;
    };
    let (report, ()) = tokio::join!(writer.finish(), server);
    let report = report.unwrap();
    assert_eq!(report.confirmed_bytes, 3);
    assert!(matches!(
        report.outcome,
        UploadOutcome::GcsUploaded {
            confirmed_by: Confirmation::Head,
            ..
        }
    ));
    assert_eq!(mock.uploader.transport().gcs_routes().http.write_rpcs, 1);
}

#[tokio::test]
async fn lost_put_requires_our_marker_and_complete_integrity() {
    let mock = Mock::new(CHUNK).await;
    for case in ["ours", "other", "corrupt", "conflict"] {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfGenerationMatch(
            9.try_into().unwrap(),
        )));
        writer.write_all(b"abc").await.unwrap();
        let server = async {
            let put = mock.next("PUT").await;
            assert_eq!(put.headers["x-goog-if-generation-match"], "9");
            if case == "conflict" {
                put.respond(412, "", "").await;
                return;
            }
            let marker = put.headers["x-goog-meta-blob-beam-write"].clone();
            drop(put);
            let get = mock.next("GET").await;
            let value = resource(
                if case == "corrupt" { b"bad" } else { b"abc" },
                if case == "other" { "other" } else { &marker },
            );
            get.respond(200, "", &value.to_string()).await;
        };
        let (result, ()) = tokio::join!(writer.finish(), server);
        match case {
            "ours" => assert!(matches!(
                result.unwrap().outcome,
                UploadOutcome::GcsUploaded {
                    confirmed_by: Confirmation::Head,
                    ..
                }
            )),
            "other" => assert!(matches!(
                result.unwrap().outcome,
                UploadOutcome::Unknown { .. }
            )),
            "conflict" => assert_eq!(result.unwrap().outcome, UploadOutcome::Conflict),
            _ => assert!(result.unwrap_err().to_string().contains("CRC32C")),
        }
    }
}

#[tokio::test]
async fn status_recovery_retains_stdin_until_acknowledged() {
    let mut mock = Mock::new(CHUNK).await;
    let mut cfg = mock.uploader.config().clone();
    cfg.retry.max_retries = 1;
    mock.uploader =
        Uploader::with_transport(mock.uploader.transport().clone(), cfg, upload::silent());
    let bytes = vec![19; CHUNK + 7];
    let producer = async {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfAbsent));
        writer.write_all(&bytes).await.unwrap();
        writer.finish().await.unwrap()
    };
    let server = async {
        let marker = mock.start("&ifGenerationMatch=0").await;
        let first = mock.next("PUT").await;
        let old = first.headers["authorization"].clone();
        assert_eq!(first.headers["content-range"], "bytes 0-8388607/*");
        first.respond(401, "", "").await;
        let retried = mock.next("PUT").await;
        assert!(old != retried.headers["authorization"]);
        assert_eq!(retried.bytes.len(), CHUNK);
        drop(retried);
        let status = mock.next("PUT").await;
        assert_eq!(status.headers["content-range"], "bytes */*");
        assert!(status.bytes.is_empty());
        status.respond(308, "", "").await;
        let full = mock.next("PUT").await;
        assert_eq!(full.bytes, &bytes[..CHUNK]);
        full.respond(308, "Range: bytes=0-262143\r\n", "").await;
        let rest = mock.next("PUT").await;
        assert_eq!(rest.headers["content-range"], "bytes 262144-8388607/*");
        assert_eq!(rest.bytes, &bytes[262144..CHUNK]);
        rest.respond(308, "Range: bytes=0-8388607\r\n", "").await;
        let last = mock.next("PUT").await;
        assert_eq!(
            last.headers["content-range"],
            "bytes 8388608-8388614/8388615"
        );
        assert_eq!(
            last.headers["x-goog-hash"],
            format!("crc32c={}", Crc32c::of(&bytes))
        );
        assert_eq!(last.bytes, &bytes[CHUNK..]);
        drop(last);
        let status = mock.next("PUT").await;
        assert_eq!(status.headers["content-range"], "bytes */8388615");
        status
            .respond(201, "", &resource(&bytes, &marker).to_string())
            .await;
    };
    let (report, ()) = tokio::join!(producer, server);
    assert_eq!(report.retries, 2);
    assert_eq!(
        report.method,
        UploadMethod::Resumable {
            chunk_size: CHUNK as u64
        }
    );
    assert_eq!(report.confirmed_bytes, bytes.len() as u64);
    assert_eq!(
        report.blake3.unwrap().to_string(),
        blake3::hash(&bytes).to_hex().as_str()
    );
    assert!(mock.uploader.counters().peak_buffered_bytes <= CHUNK as u64);
}

#[tokio::test]
async fn expired_sessions_settle_and_errors_hide_credentials() {
    let mock = Mock::new(1).await;
    for status in [404, 410, 412, 400] {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfGenerationMatch(
            9.try_into().unwrap(),
        )));
        writer.write_all(b"abc").await.unwrap();
        let server = async {
            let marker = mock.start("&ifGenerationMatch=9").await;
            let put = mock.next("PUT").await;
            if status == 400 {
                let body = format!("{} {}", put.path, put.headers["authorization"]);
                put.respond(400, "", &body).await;
                mock.next("DELETE").await.respond(499, "", "").await;
            } else if status == 412 {
                put.respond(412, "", "").await;
            } else {
                drop(put);
                let query = mock.next("PUT").await;
                assert_eq!(query.headers["content-range"], "bytes */3");
                query.respond(status, "", "").await;
                let get = mock.next("GET").await;
                get.respond(
                    200,
                    "",
                    &resource(b"abc", if status == 404 { &marker } else { "other" }).to_string(),
                )
                .await;
            }
        };
        let (result, ()) = tokio::join!(writer.finish(), server);
        match status {
            404 => assert!(matches!(
                result.unwrap().outcome,
                UploadOutcome::GcsUploaded {
                    confirmed_by: Confirmation::Head,
                    ..
                }
            )),
            410 => assert!(matches!(
                result.unwrap().outcome,
                UploadOutcome::Unknown { .. }
            )),
            412 => assert_eq!(result.unwrap().outcome, UploadOutcome::Conflict),
            _ => {
                let err = result.unwrap_err();
                let msg = format!("{err:?} {err:#} {:?}", mock.uploader);
                assert!(msg.contains("400"));
                for secret in [
                    "private-capability",
                    "upload_id",
                    mock.auth.issued()[0].as_str(),
                ] {
                    assert!(!msg.contains(secret));
                }
            }
        }
    }
}

#[tokio::test]
async fn abort_holds_the_window_until_the_server_acknowledges() {
    let mock = Mock::new(CHUNK).await;
    let mut writer = mock.writer(WRITE);
    writer.write_all(&vec![1; CHUNK + 1]).await.unwrap();
    mock.start("").await;
    let put = mock.next("PUT").await;
    assert!(
        timeout(Duration::from_millis(50), writer.write_all(b"x"))
            .await
            .is_err()
    );
    assert_eq!(mock.uploader.counters().buffered_bytes, CHUNK as u64);
    put.respond(308, "Range: bytes=0-8388607\r\n", "").await;
    let (result, ()) = tokio::join!(writer.abort(), async {
        mock.next("DELETE").await.respond(499, "", "").await;
    });
    result.unwrap();
    assert_eq!(mock.uploader.counters().buffered_bytes, 0);
}

#[tokio::test]
async fn growing_files_publish_only_sealed_bytes_and_cancel_on_producer_failure() {
    let mock = Mock::new(CHUNK).await;
    let dir = tempfile::tempdir().unwrap();
    for case in ["closed", "short", "replaced", "final"] {
        let file = dir.path().join("growing");
        let bytes = vec![3; CHUNK + 5];
        std::fs::write(&file, &bytes).unwrap();
        let (tx, rx) = tokio::sync::watch::channel(GrowingLen::Committed((CHUNK + 1) as u64));
        let prepared = mock
            .uploader
            .prepare_growing(GrowingJob {
                source: GrowingFile::open(&file, rx).unwrap(),
                expected_len: bytes.len() as u64,
                target: mock.target("dir/key", WRITE),
                metadata: ObjectMetadata::new(),
                digest: StreamDigest::Report,
            })
            .unwrap();
        let server = async {
            let marker = mock.start("").await;
            let put = mock.next("PUT").await;
            assert_eq!(put.bytes.len(), CHUNK);
            put.respond(308, "Range: bytes=0-8388607\r\n", "").await;
            match case {
                "closed" => drop(tx),
                "short" => {
                    std::fs::write(&file, "a").unwrap();
                    tx.send(GrowingLen::Final(1)).unwrap();
                }
                "replaced" => {
                    std::fs::remove_file(&file).unwrap();
                    std::fs::write(&file, &bytes).unwrap();
                    tx.send(GrowingLen::Final(bytes.len() as u64)).unwrap();
                }
                _ => {
                    tx.send(GrowingLen::Final(bytes.len() as u64)).unwrap();
                    let last = mock.next("PUT").await;
                    assert_eq!(last.bytes, &bytes[CHUNK..]);
                    last.respond(200, "", &resource(&bytes, &marker).to_string())
                        .await;
                    return;
                }
            }
            mock.next("DELETE").await.respond(499, "", "").await;
        };
        let (result, ()) = tokio::join!(mock.uploader.upload_growing(&prepared), server);
        if case == "final" {
            assert_eq!(result.unwrap().confirmed_bytes, bytes.len() as u64)
        } else {
            let err = result.unwrap_err().to_string();
            assert!(
                err.contains(match case {
                    "closed" => "went away",
                    "short" => "shorter",
                    _ => "replaced",
                }),
                "{err}"
            );
        }
    }
}

#[tokio::test]
async fn tree_compares_complete_evidence_and_saves_versioned_receipts() {
    let mock = Mock::new(CHUNK).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input");
    std::fs::write(&file, b"abc").unwrap();
    let hash = blake3::hash(b"abc").to_hex().to_string();
    for (case_idx, case) in [
        "match",
        "change",
        "meta",
        "missing",
        "permission",
        "content",
    ]
    .into_iter()
    .enumerate()
    {
        let receipt_dir = dir.path().join(format!("receipts-{case_idx}"));
        let mut cfg = mock.uploader.config().clone();
        cfg.gcs_sidecars = Some(receipt_dir.clone());
        let uploader =
            Uploader::with_transport(mock.uploader.transport().clone(), cfg, upload::silent());
        let mut metadata = ObjectMetadata::new();
        metadata.insert("run", "test").unwrap();
        metadata
            .set_content_header(ContentHeader::Type, "text/plain")
            .unwrap();
        let job = UploadJob {
            source: UploadSource::deferred(&file).unwrap(),
            target: mock.target("dir/key", GcsWritePolicy::SkipIfChecksumMatches),
            metadata,
            digest: ContentDigest::metadata("blake3").unwrap(),
        };
        let plan = UploadPlan {
            jobs: vec![job],
            ..UploadPlan::default()
        };
        let server = async {
            let get = mock.next("GET").await;
            let mut value = resource(if case == "change" { b"abd" } else { b"abc" }, "old-marker");
            value["metadata"]["run"] = json!(if case == "meta" { "other" } else { "test" });
            value["metadata"]["blake3"] = json!(hash);
            value["contentType"] = json!(if case == "content" {
                "application/json"
            } else {
                "text/plain"
            });
            if case == "missing" {
                value.as_object_mut().unwrap().remove("crc32c");
            }
            get.respond(
                if case == "permission" { 403 } else { 200 },
                "",
                &value.to_string(),
            )
            .await;
            if case != "match" {
                let put = mock.next("PUT").await;
                assert!(!put.headers.contains_key("x-goog-if-generation-match"));
                assert_eq!(put.headers["content-type"], "text/plain");
                assert_eq!(put.headers["x-goog-meta-blake3"], hash);
                assert_eq!(put.bytes, b"abc");
                put.stored().await;
            }
        };
        let (report, ()) = tokio::join!(
            uploader.upload_plan(&plan, BulkUploadOptions::default()),
            server
        );
        let report = report.unwrap();
        assert_eq!(report.already_stored(), usize::from(case == "match"));
        assert_eq!(
            report.confirmed_bytes(),
            if case == "match" { 0 } else { 3 }
        );
        assert!(!report.has_unsettled());
        let receipt = std::fs::read_dir(&receipt_dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert!(receipt.file_name().to_str().unwrap().ends_with("-17.json"));
        let sidecar: Value =
            serde_json::from_slice(&std::fs::read(receipt.path()).unwrap()).unwrap();
        assert_eq!(sidecar["blake3"], hash);
        assert_eq!(sidecar["receipt"]["generation"], 17);
    }
}

#[tokio::test]
async fn initiation_rejection_is_a_conflict_without_a_session() {
    let mock = Mock::new(1).await;
    let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfAbsent));
    writer.write_all(b"abc").await.unwrap();
    let (report, ()) = tokio::join!(writer.finish(), async {
        mock.next("POST").await.respond(412, "", "").await;
    });
    let report = report.unwrap();
    assert_eq!(report.outcome, UploadOutcome::Conflict);
    assert_eq!(
        report.method,
        UploadMethod::Resumable {
            chunk_size: CHUNK as u64
        }
    );
    assert_eq!(report.confirmed_bytes, 0);
}

#[tokio::test]
async fn seekable_resumable_ranges_keep_the_whole_file_digest() {
    use blob_beam::upload::{LocalRange, WholeFileDigest, WholeFileDigestMode};
    let mock = Mock::new(1).await;
    let dir = tempfile::tempdir().unwrap();
    let bytes = vec![77; CHUNK + 37];
    let path = dir.path().join("source");
    std::fs::write(&path, &bytes).unwrap();
    let mut plan = UploadPlan::default();
    for (key, offset, len) in [("one", 0, CHUNK), ("two", CHUNK, 37)] {
        let source = UploadSource::deferred_range(
            &path,
            LocalRange {
                offset: offset as u64,
                len: len as u64,
            },
        )
        .unwrap();
        plan.jobs.push(UploadJob {
            source,
            target: mock.target(key, WRITE),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::Report,
        });
    }
    plan.whole_files.push(WholeFileDigest {
        jobs: vec![0, 1],
        mode: WholeFileDigestMode::Report,
    });
    let server = async {
        for _ in 0..2 {
            let post = mock.next("POST").await;
            let name = post.path.split("name=").nth(1).unwrap().to_owned();
            let location = format!(
                "Location: http://{}/private?upload_id={}\r\n",
                mock.listener.local_addr().unwrap(),
                rand::random::<u64>()
            );
            post.respond(200, &location, "").await;
            let put = mock.next("PUT").await;
            let body = if name == "one" {
                &bytes[..CHUNK]
            } else {
                &bytes[CHUNK..]
            };
            assert_eq!(put.bytes, body);
            assert_eq!(
                put.headers["x-goog-hash"],
                format!("crc32c={}", Crc32c::of(body))
            );
            let mut value = resource(body, "ignored");
            value["name"] = json!(name);
            put.respond(200, "", &value.to_string()).await;
        }
    };
    let (report, ()) = tokio::join!(
        mock.uploader
            .upload_plan(&plan, BulkUploadOptions::default()),
        server
    );
    let report = report.unwrap();
    assert_eq!(report.confirmed_bytes(), bytes.len() as u64);
    assert_eq!(
        report.whole_files[0].blake3.unwrap().to_string(),
        blake3::hash(&bytes).to_hex().as_str()
    );
}

#[tokio::test]
async fn source_change_during_initiation_cancels_before_publication() {
    let mock = Mock::new(1).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input");
    std::fs::write(&file, b"abc").unwrap();
    let job = mock
        .uploader
        .prepare(UploadJob {
            source: UploadSource::open(&file).unwrap(),
            target: mock.target("dir/key", WRITE),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::Report,
        })
        .unwrap();
    let server = async {
        let post = mock.next("POST").await;
        std::fs::write(&file, b"changed").unwrap();
        let location = format!(
            "Location: http://{}/session?upload_id={}\r\n",
            mock.listener.local_addr().unwrap(),
            rand::random::<u64>()
        );
        post.respond(200, &location, "").await;
        mock.next("DELETE").await.respond(499, "", "").await;
    };
    let (report, ()) = tokio::join!(mock.uploader.upload(&job), server);
    assert!(report.unwrap_err().to_string().contains("changed"));
}

#[tokio::test]
async fn local_receipt_error_keeps_the_verified_generation() {
    let mock = Mock::new(CHUNK).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input");
    std::fs::write(&file, b"abc").unwrap();
    let mut cfg = mock.uploader.config().clone();
    cfg.gcs_sidecars = Some(file.clone());
    let uploader =
        Uploader::with_transport(mock.uploader.transport().clone(), cfg, upload::silent());
    let job = UploadJob {
        source: UploadSource::open(&file).unwrap(),
        target: mock.target("dir/key", WRITE),
        metadata: ObjectMetadata::new(),
        digest: ContentDigest::None,
    };
    let plan = UploadPlan {
        jobs: vec![job],
        ..UploadPlan::default()
    };
    let (report, ()) = tokio::join!(
        uploader.upload_plan(&plan, BulkUploadOptions::default()),
        async {
            mock.next("PUT").await.stored().await;
        }
    );
    let report = report.unwrap();
    assert!(report.has_unsettled());
    assert_eq!(report.confirmed_bytes(), 3);
    let UploadOutcome::GcsUploaded { receipt, .. } = report.objects[0].outcome else {
        panic!("missing receipt")
    };
    assert_eq!(receipt.generation().get(), 17);
    assert!(report.objects[0].cleanup_pending.is_some());
}

#[tokio::test]
async fn partial_acknowledgment_needs_no_retries() {
    let mut mock = Mock::new(1).await;
    let mut cfg = mock.uploader.config().clone();
    cfg.retry.max_retries = 0;
    mock.uploader =
        Uploader::with_transport(mock.uploader.transport().clone(), cfg, upload::silent());
    let mut writer = mock.writer(WRITE);
    let bytes = vec![3; 262145];
    writer.write_all(&bytes).await.unwrap();
    let server = async {
        let marker = mock.start("").await;
        mock.next("PUT")
            .await
            .respond(308, "Range: bytes=0-262143\r\n", "")
            .await;
        let tail = mock.next("PUT").await;
        assert_eq!(tail.headers["content-range"], "bytes 262144-262144/262145");
        assert_eq!(tail.bytes, [3]);
        tail.respond(200, "", &resource(&bytes, &marker).to_string())
            .await;
    };
    let (report, ()) = tokio::join!(writer.finish(), server);
    let report = report.unwrap();
    assert_eq!(report.retries, 0);
    assert_eq!(report.confirmed_bytes, 262145);
}

#[tokio::test]
async fn early_rejection_never_reports_completion_or_a_partial_size() {
    let mock = Mock::new(CHUNK).await;
    for abort in [true, false] {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfAbsent));
        writer.write_all(&vec![7; CHUNK + 1]).await.unwrap();
        mock.next("POST").await.respond(412, "", "").await;
        timeout(WAIT, writer.stopped()).await.unwrap();
        if abort {
            let error = writer.abort().await.unwrap_err();
            assert!(error.to_string().contains("condition failed"), "{error}");
        } else {
            let report = writer.finish().await.unwrap();
            assert_eq!(report.outcome, UploadOutcome::Conflict);
            assert_eq!(report.size, 0);
            assert_eq!(report.confirmed_bytes, 0);
            assert_eq!(report.sent_bytes, 0);
            assert_eq!(report.blake3, None);
        }
    }
}

#[tokio::test]
async fn exact_chunk_size_caps_the_lookahead_window() {
    let mock = Mock::new(2 * CHUNK).await;
    let uploader = Uploader::with_transport(
        mock.uploader.transport().clone(),
        crate::upload::config(2 * CHUNK as u64, 2 * CHUNK as u64),
        upload::silent(),
    );
    let writer = uploader
        .writer(WriterJob {
            target: mock.target("dir/key", WRITE),
            metadata: ObjectMetadata::new(),
            digest: StreamDigest::Report,
            part_size: StreamPartSize::Exact(upload::PartSize::new(CHUNK as u64).unwrap()),
        })
        .unwrap();
    assert_eq!(writer.layout().part_size(), CHUNK as u64);
    writer.abort().await.unwrap();
}

#[tokio::test]
async fn growing_conflict_reports_only_a_declared_final_size() {
    let mock = Mock::new(CHUNK).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input");
    let size = CHUNK as u64 + 1;
    std::fs::File::create(&path).unwrap().set_len(size).unwrap();
    for (progress, expected) in [
        (GrowingLen::Committed(size), 0),
        (GrowingLen::Final(size), size),
    ] {
        let (_tx, rx) = tokio::sync::watch::channel(progress);
        let prepared = mock
            .uploader
            .prepare_growing(GrowingJob {
                source: GrowingFile::open(&path, rx).unwrap(),
                expected_len: size,
                target: mock.target(
                    "dir/key",
                    GcsWritePolicy::Write(WritePrecondition::IfAbsent),
                ),
                metadata: ObjectMetadata::new(),
                digest: StreamDigest::Report,
            })
            .unwrap();
        let (report, ()) = tokio::join!(mock.uploader.upload_growing(&prepared), async {
            mock.next("POST").await.respond(412, "", "").await;
        });
        let report = report.unwrap();
        assert_eq!(report.outcome, UploadOutcome::Conflict);
        assert_eq!(report.size, expected);
        assert_eq!(report.confirmed_bytes, 0);
        assert_eq!(report.blake3, None);
    }
}

#[tokio::test]
async fn transient_token_refresh_errors_retry_across_gcs_write_paths() {
    let mut mock = Mock::new(CHUNK).await;
    let mut cfg = mock.uploader.config().clone();
    cfg.retry.max_retries = 2;
    cfg.retry.base_delay = std::time::Duration::from_millis(1);
    mock.uploader =
        Uploader::with_transport(mock.uploader.transport().clone(), cfg, upload::silent());

    // 1. XML PUT retries after 401 + transient 503 token refresh outage
    {
        let mut writer = mock.writer(WRITE);
        writer.write_all(b"put-retry").await.unwrap();
        let server = async {
            let first = mock.next("PUT").await;
            mock.auth
                .state
                .lock()
                .unwrap()
                .token_failures
                .push((503, "busy".into()));
            first.respond(401, "", "").await;
            let retry = mock.next("PUT").await;
            assert_eq!(retry.bytes, b"put-retry");
            retry.stored().await;
        };
        let (report, ()) = tokio::join!(writer.finish(), server);
        assert!(matches!(
            report.unwrap().outcome,
            UploadOutcome::GcsUploaded { .. }
        ));
    }

    // 2. Resumable initiation (POST) and chunk (PUT) both retry after 401 + 503 token outage
    {
        let bytes = vec![11; CHUNK + 3];
        let producer = async {
            let mut writer = mock.writer(WRITE);
            writer.write_all(&bytes).await.unwrap();
            writer.finish().await.unwrap()
        };
        let server = async {
            let post1 = mock.next("POST").await;
            mock.auth
                .state
                .lock()
                .unwrap()
                .token_failures
                .push((503, "busy".into()));
            post1.respond(401, "", "").await;
            let marker = mock.start("").await;

            let put1 = mock.next("PUT").await;
            mock.auth
                .state
                .lock()
                .unwrap()
                .token_failures
                .push((503, "busy".into()));
            put1.respond(401, "", "").await;
            let put1_retry = mock.next("PUT").await;
            assert_eq!(put1_retry.bytes.len(), CHUNK);
            put1_retry
                .respond(308, "Range: bytes=0-8388607\r\n", "")
                .await;

            let last = mock.next("PUT").await;
            assert_eq!(last.bytes, &bytes[CHUNK..]);
            last.respond(200, "", &resource(&bytes, &marker).to_string())
                .await;
        };
        let (report, ()) = tokio::join!(producer, server);
        assert!(matches!(report.outcome, UploadOutcome::GcsUploaded { .. }));
    }

    // 3. Resumable session cancellation (DELETE) retries after 401 + 503 token outage
    {
        let producer = async {
            let mut writer = mock.writer(WRITE);
            writer.write_all(&vec![5; CHUNK + 1]).await.unwrap();
            writer.abort().await
        };
        let server = async {
            let _marker = mock.start("").await;
            let put = mock.next("PUT").await;
            put.respond(308, "Range: bytes=0-8388607\r\n", "").await;
            let del1 = mock.next("DELETE").await;
            mock.auth
                .state
                .lock()
                .unwrap()
                .token_failures
                .push((503, "busy".into()));
            del1.respond(401, "", "").await;
            mock.next("DELETE").await.respond(499, "", "").await;
        };
        let (result, ()) = tokio::join!(producer, server);
        result.unwrap();
    }
}

#[tokio::test]
async fn connections_1_recovery_settle_does_not_deadlock() {
    // 1. XML PUT returning 500 must release its RequestSlot before settle() sends GET
    {
        let mock = Mock::with_connections(CHUNK, 1).await;
        let data = b"hello-settle";
        let producer = async {
            let mut writer = mock.writer(WRITE);
            writer.write_all(data).await.unwrap();
            writer.finish().await.unwrap()
        };
        let server = async {
            let put = mock.next("PUT").await;
            let marker = put.headers["x-goog-meta-blob-beam-write"].clone();
            put.respond(500, "", "").await;
            let get = mock.next("GET").await;
            get.respond(200, "", &resource(data, &marker).to_string())
                .await;
        };
        let (report, ()) = timeout(WAIT, async { tokio::join!(producer, server) })
            .await
            .expect("XML PUT settle deadlocked with connections=1");
        assert!(matches!(
            report.outcome,
            UploadOutcome::GcsUploaded {
                confirmed_by: Confirmation::Head,
                ..
            }
        ));
    }

    // 2. Resumable final-chunk 404/410 must release its RequestSlot before settle() sends GET
    {
        let mock = Mock::with_connections(0, 1).await;
        let data = b"resumable-settle";
        let producer = async {
            let mut writer = mock.writer(WRITE);
            writer.write_all(data).await.unwrap();
            writer.finish().await.unwrap()
        };
        let server = async {
            let marker = mock.start("").await;
            let put = mock.next("PUT").await;
            put.respond(404, "", "").await;
            let get = mock.next("GET").await;
            get.respond(200, "", &resource(data, &marker).to_string())
                .await;
        };
        let (report, ()) = timeout(WAIT, async { tokio::join!(producer, server) })
            .await
            .expect("resumable final-chunk settle deadlocked with connections=1");
        assert!(matches!(
            report.outcome,
            UploadOutcome::GcsUploaded {
                confirmed_by: Confirmation::Head,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn resumable_308_updates_bytes_confirmed_before_publication() {
    let mock = Mock::new(CHUNK).await;
    let bytes = vec![11u8; CHUNK + 7];
    let producer = async {
        let mut writer = mock.writer(WRITE);
        writer.write_all(&bytes).await.unwrap();
        writer.finish().await.unwrap()
    };
    let server = async {
        let marker = mock.start("").await;
        let first = mock.next("PUT").await;
        assert_eq!(first.bytes.len(), CHUNK);
        assert_eq!(mock.uploader.counters().bytes_confirmed, 0);
        first.respond(308, "Range: bytes=0-8388607\r\n", "").await;

        let second = mock.next("PUT").await;
        assert_eq!(second.bytes, &bytes[CHUNK..]);
        // first chunk's 308 acknowledgment must already be counted before publication
        assert_eq!(mock.uploader.counters().bytes_confirmed, CHUNK as u64);
        second
            .respond(200, "", &resource(&bytes, &marker).to_string())
            .await;
    };
    let (report, ()) = tokio::join!(producer, server);
    assert_eq!(report.confirmed_bytes, bytes.len() as u64);
    assert_eq!(mock.uploader.counters().bytes_confirmed, bytes.len() as u64);
}

#[tokio::test]
async fn stopped_plan_cancels_in_flight_resumable_session_without_data_put() {
    let mock = Mock::new(0).await;
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.bin");
    let b = dir.path().join("b.bin");
    std::fs::write(&a, b"fail-me").unwrap();
    std::fs::write(&b, b"cancel-me-body").unwrap();
    let plan = UploadPlan {
        jobs: vec![
            UploadJob {
                source: UploadSource::deferred(&a).unwrap(),
                target: mock.target("dir/a", WRITE),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            },
            UploadJob {
                source: UploadSource::deferred(&b).unwrap(),
                target: mock.target("dir/b", WRITE),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            },
        ],
        ..UploadPlan::default()
    };
    let server = async {
        // accept both initiation POSTs; fail job a first, then return a session URL to job b
        let first = mock.next("POST").await;
        let second = mock.next("POST").await;
        let (fail_req, ok_req) = if first.path.contains("name=dir%2Fa") {
            (first, second)
        } else {
            (second, first)
        };
        fail_req.respond(403, "", "").await;
        // brief pause so job a triggers stop_plan() before job b's POST finishes
        tokio::time::sleep(Duration::from_millis(50)).await;
        ok_req
            .respond(
                200,
                &format!(
                    "Location: http://{}/upload/storage/v1/b/bucket/o?upload_id=cancel-me\r\n",
                    mock.listener.local_addr().unwrap()
                ),
                "",
            )
            .await;
        // job b must cancel its opened session instead of sending any data PUT
        let cancel = mock.next("DELETE").await;
        assert!(
            cancel.path.contains("upload_id=cancel-me"),
            "{}",
            cancel.path
        );
        cancel.respond(499, "", "").await;
    };
    let (result, ()) = tokio::join!(
        mock.uploader
            .upload_plan(&plan, BulkUploadOptions::default()),
        server
    );
    assert!(result.is_err());
}

#[tokio::test]
async fn single_put_503_and_drop_retry_when_precondition_still_holds() {
    use std::sync::{Arc, Mutex};

    let mut mock = Mock::new(CHUNK).await;
    let events: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = events.clone();
    let mut cfg = mock.uploader.config().clone();
    cfg.retry.max_retries = 2;
    cfg.retry.base_delay = Duration::from_millis(1);
    mock.uploader = Uploader::with_transport(
        mock.uploader.transport().clone(),
        cfg,
        Arc::new(move |event| {
            if let upload::UploadEvent::Retrying { reason, .. } = event {
                seen.lock().unwrap().push(reason.clone());
            }
        }),
    );

    // 1. Unconditional PUT 503 + 404 readback retries and succeeds
    {
        let mut writer = mock.writer(WRITE);
        writer.write_all(b"retry-503").await.unwrap();
        let server = async {
            let first = mock.next("PUT").await;
            let marker = first.headers["x-goog-meta-blob-beam-write"].clone();
            first.respond(503, "", "").await;
            mock.next("GET").await.respond(404, "", "").await;
            let second = mock.next("PUT").await;
            assert_eq!(second.headers["x-goog-meta-blob-beam-write"], marker);
            assert_eq!(second.bytes, b"retry-503");
            second.stored().await;
        };
        let (report, ()) = tokio::join!(writer.finish(), server);
        let report = report.unwrap();
        assert_eq!(report.retries, 1);
        assert!(matches!(
            report.outcome,
            UploadOutcome::GcsUploaded {
                confirmed_by: Confirmation::Reply,
                ..
            }
        ));
        assert!(events.lock().unwrap().iter().any(|r| r.contains("503")));
    }

    // 2. IfAbsent PUT drop + 404 readback retries with x-goog-if-generation-match: 0
    {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfAbsent));
        writer.write_all(b"if-absent").await.unwrap();
        let server = async {
            let first = mock.next("PUT").await;
            assert_eq!(first.headers["x-goog-if-generation-match"], "0");
            drop(first);
            mock.next("GET").await.respond(404, "", "").await;
            let second = mock.next("PUT").await;
            assert_eq!(second.headers["x-goog-if-generation-match"], "0");
            assert_eq!(second.bytes, b"if-absent");
            second.stored().await;
        };
        let (report, ()) = tokio::join!(writer.finish(), server);
        let report = report.unwrap();
        assert_eq!(report.retries, 1);
        assert!(matches!(report.outcome, UploadOutcome::GcsUploaded { .. }));
    }

    // 3. IfAbsent PUT 503 + 200 (different marker) stays Unknown without replaying
    {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfAbsent));
        writer.write_all(b"foreign").await.unwrap();
        let server = async {
            mock.next("PUT").await.respond(503, "", "").await;
            mock.next("GET")
                .await
                .respond(200, "", &resource(b"other", "other-marker").to_string())
                .await;
        };
        let (report, ()) = tokio::join!(writer.finish(), server);
        assert!(matches!(
            report.unwrap().outcome,
            UploadOutcome::Unknown { .. }
        ));
    }

    // 4. IfGenerationMatch(17) PUT 503 + 200 with unchanged generation 17 retries and succeeds
    {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfGenerationMatch(
            17.try_into().unwrap(),
        )));
        writer.write_all(b"gen-match").await.unwrap();
        let server = async {
            let first = mock.next("PUT").await;
            assert_eq!(first.headers["x-goog-if-generation-match"], "17");
            first.respond(503, "", "").await;
            mock.next("GET")
                .await
                .respond(200, "", &resource(b"old", "previous-writer").to_string())
                .await;
            let second = mock.next("PUT").await;
            assert_eq!(second.headers["x-goog-if-generation-match"], "17");
            assert_eq!(second.bytes, b"gen-match");
            second.stored().await;
        };
        let (report, ()) = tokio::join!(writer.finish(), server);
        let report = report.unwrap();
        assert_eq!(report.retries, 1);
        assert!(matches!(report.outcome, UploadOutcome::GcsUploaded { .. }));
    }

    // 5. IfAbsent drop + 404 readback + 412 on retry settles to our own committed write via HEAD
    {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfAbsent));
        writer.write_all(b"late-commit").await.unwrap();
        let server = async {
            let first = mock.next("PUT").await;
            let marker = first.headers["x-goog-meta-blob-beam-write"].clone();
            assert_eq!(first.headers["x-goog-if-generation-match"], "0");
            drop(first);
            mock.next("GET").await.respond(404, "", "").await;
            let second = mock.next("PUT").await;
            assert_eq!(second.headers["x-goog-if-generation-match"], "0");
            second.respond(412, "", "").await;
            mock.next("GET")
                .await
                .respond(200, "", &resource(b"late-commit", &marker).to_string())
                .await;
        };
        let (report, ()) = tokio::join!(writer.finish(), server);
        let report = report.unwrap();
        assert_eq!(report.retries, 1);
        assert!(matches!(
            report.outcome,
            UploadOutcome::GcsUploaded {
                confirmed_by: Confirmation::Head,
                ..
            }
        ));
    }

    // 6. IfAbsent drop + 404 readback + 412 on retry with foreign marker returns Conflict
    {
        let mut writer = mock.writer(GcsWritePolicy::Write(WritePrecondition::IfAbsent));
        writer.write_all(b"real-conflict").await.unwrap();
        let server = async {
            let first = mock.next("PUT").await;
            drop(first);
            mock.next("GET").await.respond(404, "", "").await;
            mock.next("PUT").await.respond(412, "", "").await;
            mock.next("GET")
                .await
                .respond(
                    200,
                    "",
                    &resource(b"competitor", "other-marker").to_string(),
                )
                .await;
        };
        let (report, ()) = tokio::join!(writer.finish(), server);
        let report = report.unwrap();
        assert_eq!(report.retries, 1);
        assert_eq!(report.outcome, UploadOutcome::Conflict);
    }

    // 7. Exhausted retries on 503 + 404 returns Unknown without replaying past max_retries
    {
        let mut zero = mock.uploader.config().clone();
        zero.retry.max_retries = 0;
        mock.uploader =
            Uploader::with_transport(mock.uploader.transport().clone(), zero, upload::silent());
        let mut writer = mock.writer(WRITE);
        writer.write_all(b"exhausted").await.unwrap();
        let server = async {
            mock.next("PUT").await.respond(503, "", "").await;
            mock.next("GET").await.respond(404, "", "").await;
        };
        let (report, ()) = tokio::join!(writer.finish(), server);
        assert!(matches!(
            report.unwrap().outcome,
            UploadOutcome::Unknown { .. }
        ));
    }
}

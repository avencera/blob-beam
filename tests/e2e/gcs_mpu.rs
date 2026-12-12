//! XML multipart, guarded compose and durable recovery

use std::collections::HashMap;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use blob_beam::Transport;
use blob_beam::checksum::Crc32c;
use blob_beam::gcs::GcsBucketTarget;
use blob_beam::gcs_auth::{BearerAuth, GcsAuth, GcsTokenProvider};
use blob_beam::source::BearerToken;
use blob_beam::upload::{
    self, Confirmation, ContentDigest, ContentHeader, GcsUploadKind, GcsWritePolicy,
    ObjectMetadata, PreparedUpload, ReadMode, StateDir, UploadJob, UploadMethod, UploadOutcome,
    UploadSource, UploadTarget, Uploader, WritePrecondition,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

use crate::support::{gcs_checkpoints, transport_config};
use crate::upload::{PART, config_in};

const SIZE: u64 = 2 * PART + 17;
const KEY: &str = "data/key";

#[test]
fn restart_waits_for_the_journal_rename() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("gcs-upload.json");
    let pending = dir.path().join(".blob-beam.123.1.tmp");
    fs::write(&journal, br#"{"parts":{}}"#).unwrap();
    let checkpoint = json!({"parts":{"1":{"size":8388608}}});
    fs::write(&pending, checkpoint.to_string()).unwrap();
    assert_eq!(gcs_checkpoints(dir.path()).count(), 0);
    fs::rename(pending, journal).unwrap();
    assert_eq!(
        gcs_checkpoints(dir.path()).collect::<Vec<_>>(),
        [checkpoint]
    );
}

struct Request {
    socket: TcpStream,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}
impl Request {
    async fn reply(mut self, status: u16, headers: &str, body: &str) {
        self.socket.write_all(format!("HTTP/1.1 {status} Test\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n{body}",body.len()).as_bytes()).await.unwrap();
    }
    async fn ok(self, body: &str) {
        self.reply(200, "", body).await;
    }
}

struct Server(TcpListener);
impl Server {
    async fn new() -> Self {
        Self(TcpListener::bind("127.0.0.1:0").await.unwrap())
    }
    fn addr(&self) -> SocketAddr {
        self.0.local_addr().unwrap()
    }
    async fn request(&self, method: &str) -> Request {
        timeout(Duration::from_secs(20), async {
            let mut reader = BufReader::new(self.0.accept().await.unwrap().0);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let mut words = line.split_whitespace();
            assert_eq!(words.next(), Some(method));
            let path = words.next().unwrap().to_owned();
            let mut headers = HashMap::new();
            loop {
                line.clear();
                assert!(reader.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                headers.insert(name.to_lowercase(), value.trim().to_owned());
            }
            assert!(headers["authorization"].starts_with("Bearer "));
            if method != "PUT" || path.contains('?') {
                for h in ["x-goog-if-generation-match", "if-match", "if-none-match"] {
                    assert!(!headers.contains_key(h));
                }
            }
            let mut body = vec![
                0;
                headers
                    .get("content-length")
                    .map_or(0, |s| s.parse().unwrap())
            ];
            reader.read_exact(&mut body).await.unwrap();
            Request {
                socket: reader.into_inner(),
                path,
                headers,
                body,
            }
        })
        .await
        .expect("missing GCS request")
    }
    async fn policy(&self) {
        let get = self.request("GET").await;
        assert_eq!(get.path, "/storage/v1/b/bucket");
        get.ok(r#"{"name":"bucket","storageClass":"STANDARD","softDeletePolicy":{"retentionDurationSeconds":"0"}}"#).await;
        let iam = self.request("GET").await;
        assert!(
            iam.path
                .starts_with("/storage/v1/b/bucket/iam/testPermissions?")
        );
        iam.ok(r#"{"permissions":["storage.objects.get","storage.objects.create","storage.objects.delete"]}"#).await;
    }
    async fn create(&self, id: &str, stage: bool) -> String {
        let req = self.request("POST").await;
        let marker = req.headers["x-goog-meta-blob-beam-write"].clone();
        let key = if stage {
            assert_eq!(req.headers["x-goog-storage-class"], "STANDARD");
            format!(".blob-beam-tmp/{marker}/0")
        } else {
            KEY.to_owned()
        };
        assert_eq!(req.path, format!("/bucket/{key}?uploads"));
        assert_eq!(req.headers["x-goog-meta-label"], "abc");
        req.ok(&format!("<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>")).await;
        marker
    }
    async fn part(&self, n: u16) -> Crc32c {
        let req = self.request("PUT").await;
        assert!(req.path.contains(&format!("?partNumber={n}&uploadId=")));
        let crc = Crc32c::of(&req.body);
        assert_eq!(req.headers["x-goog-hash"], format!("crc32c={crc}"));
        req.reply(
            200,
            &format!("ETag: \"a&amp{n}\"\r\nx-goog-hash: crc32c={crc}\r\n"),
            "",
        )
        .await;
        crc
    }
    async fn parts(&self) -> Request {
        for n in 1..=3 {
            self.part(n).await;
        }
        let req = self.request("POST").await;
        assert!(req.path.contains("?uploadId="));
        let xml = std::str::from_utf8(&req.body).unwrap();
        assert!(xml.contains("&quot;a&amp;amp1&quot;"));
        assert!(xml.find("<PartNumber>1").unwrap() < xml.find("<PartNumber>3").unwrap());
        req
    }
    async fn metadata(&self, key: &str, marker: &str, g: u64) {
        let req = self.request("GET").await;
        assert!(req.path.contains(&key.replace('/', "%2F")));
        req.ok(&object(key, marker, g, SIZE, Crc32c::of(&vec![0; SIZE as usize])).to_string())
            .await;
    }
    async fn listing(&self, id: &str) {
        let req = self.request("GET").await;
        assert!(req.path.starts_with("/bucket?uploads&prefix="));
        req.ok(&listing(id, false)).await;
    }
}

fn object(key: &str, marker: &str, g: u64, size: u64, crc: Crc32c) -> Value {
    json!({"name":key,"bucket":"bucket","generation":g.to_string(),"size":size.to_string(),"crc32c":crc,"metadata":{"blob-beam-write":marker}})
}
fn listing(id: &str, more: bool) -> String {
    let marker = if more {
        format!("<NextKeyMarker>{KEY}</NextKeyMarker><NextUploadIdMarker>{id}</NextUploadIdMarker>")
    } else {
        String::new()
    };
    format!(
        "<ListMultipartUploadsResult><IsTruncated>{more}</IsTruncated>{marker}<Upload><Key>{KEY}</Key><UploadId>{id}</UploadId><Initiated>2026-01-01T00:00:00.000Z</Initiated></Upload></ListMultipartUploadsResult>"
    )
}

fn setup(
    addr: SocketAddr,
    dir: &Path,
    len: u64,
    condition: WritePrecondition,
) -> (Uploader, GcsBucketTarget, PreparedUpload) {
    let provider = GcsTokenProvider::static_token(BearerToken::parse("test-provider").unwrap());
    let mut config = transport_config();
    config.connections = 1.try_into().unwrap();
    let transport = Transport::with_gcs_write_emulator(config, addr, &provider).unwrap();
    let bucket = GcsBucketTarget::new(
        "bucket".parse().unwrap(),
        GcsAuth::Bearer(BearerAuth::Provider(provider)),
    );
    let path = dir.join("source");
    if !path.exists() {
        fs::File::create(&path).unwrap().set_len(len).unwrap();
    }
    let mut cfg = config_in(StateDir::new(dir.join("state")).unwrap(), PART, 1);
    cfg.read_mode = ReadMode::Buffered;
    cfg.retry.max_retries = 0;
    cfg.checkpoint_interval = Duration::from_secs(1);
    let uploader = Uploader::with_transport(transport, cfg, upload::silent());
    let mut metadata = ObjectMetadata::new();
    metadata.insert("label", "abc").unwrap();
    metadata
        .set_content_header(ContentHeader::Type, "text/plain")
        .unwrap();
    let job = uploader
        .prepare(UploadJob {
            source: UploadSource::open(path).unwrap(),
            target: UploadTarget::gcs(
                bucket.object(KEY.parse().unwrap()),
                GcsWritePolicy::Write(condition),
            ),
            metadata,
            digest: ContentDigest::None,
        })
        .unwrap();
    (uploader, bucket, job)
}

fn check_state(dir: &Path, secret: &str) -> usize {
    let mut files = 0;
    for entry in fs::read_dir(dir.join("state")).unwrap() {
        let path = entry.unwrap().path();
        let text = fs::read_to_string(path).unwrap();
        assert!(!text.contains(secret) && !text.contains("test-provider"));
        files += usize::from(!text.is_empty());
    }
    files
}

#[tokio::test]
async fn lost_creation_is_unclaimed_and_locked_writers_survive_abort() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let (u, _, j) = setup(
        server.addr(),
        dir.path(),
        SIZE,
        WritePrecondition::Unconditional,
    );
    let (admin, b, _) = setup(
        server.addr(),
        dir.path(),
        SIZE,
        WritePrecondition::Unconditional,
    );
    let id = rand::random::<u128>().to_string();
    let serve = async {
        let req = server.request("POST").await;
        let (rows, ()) = tokio::join!(admin.list_gcs_uploads(&b, "data/", 2), server.listing(&id));
        let rows = rows.unwrap();
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert!(
                admin
                    .abort_gcs_upload(&b, &row, true)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("locked")
            );
        }
        drop(req);
    };
    let (result, ()) = tokio::join!(u.upload(&j), serve);
    let err = result.unwrap_err().to_string();
    assert!(err.contains("unclaimed") && !err.contains(&id));
    assert_eq!(check_state(dir.path(), &id), 1);
    assert!(
        u.upload(&j)
            .await
            .unwrap_err()
            .to_string()
            .contains("unclaimed")
    );
}

#[tokio::test]
async fn lost_complete_needs_the_attempt_marker_and_never_republishes() {
    for found in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let server = Server::new().await;
        let (u, _, j) = setup(
            server.addr(),
            dir.path(),
            SIZE,
            WritePrecondition::Unconditional,
        );
        let id = rand::random::<u128>().to_string();
        let serve = async {
            let marker = server.create(&id, false).await;
            drop(server.parts().await);
            server
                .metadata(KEY, if found { &marker } else { "other" }, 17)
                .await;
            marker
        };
        let (report, marker) = tokio::join!(u.upload(&j), serve);
        let report = report.unwrap();
        if found {
            assert!(matches!(
                report.outcome,
                UploadOutcome::GcsUploaded {
                    confirmed_by: Confirmation::Head,
                    ..
                }
            ));
        } else {
            assert!(matches!(report.outcome, UploadOutcome::Unknown { .. }));
            assert_eq!(check_state(dir.path(), &id), 1);
            let (retry, ()) = tokio::join!(u.upload(&j), server.metadata(KEY, &marker, 19));
            assert!(
                matches!(retry.unwrap().outcome,UploadOutcome::GcsUploaded{receipt,..} if receipt.generation().get()==19)
            );
        }
        assert_eq!(check_state(dir.path(), &id), 0);
    }
}

#[tokio::test]
async fn guarded_compose_pins_one_source_and_cleans_only_that_generation() {
    for case in ["lost", "unknown", "conflict", "replaced", "pending"] {
        let dir = tempfile::tempdir().unwrap();
        let server = Server::new().await;
        let (u, b, j) = setup(server.addr(), dir.path(), SIZE, WritePrecondition::IfAbsent);
        let id = rand::random::<u128>().to_string();
        let serve = async {
            server.policy().await;
            let marker = server.create(&id, true).await;
            let stage = format!(".blob-beam-tmp/{marker}/0");
            server
                .parts()
                .await
                .ok("<CompleteMultipartUploadResult><ETag>x</ETag></CompleteMultipartUploadResult>")
                .await;
            server.metadata(&stage, &marker, 7).await;
            let compose = server.request("POST").await;
            assert_eq!(
                compose.path,
                "/storage/v1/b/bucket/o/data%2Fkey/compose?ifGenerationMatch=0"
            );
            let body: Value = serde_json::from_slice(&compose.body).unwrap();
            assert_eq!(
                body["sourceObjects"],
                json!([{"name":stage,"generation":"7","objectPreconditions":{"ifGenerationMatch":"7"}}])
            );
            assert_eq!(body["deleteSourceObjects"], true);
            assert_eq!(body["destination"]["metadata"]["blob-beam-write"], marker);
            assert_eq!(body["destination"]["metadata"]["label"], "abc");
            assert_eq!(body["destination"]["contentType"], "text/plain");
            if matches!(case, "lost" | "unknown") {
                drop(compose);
                server
                    .metadata(KEY, if case == "lost" { &marker } else { "winner" }, 9)
                    .await;
                if case == "lost" {
                    server.request("GET").await.reply(404, "", "").await;
                }
            } else {
                compose.reply(412, "", "").await;
                server
                    .metadata(&stage, &marker, if case == "replaced" { 8 } else { 7 })
                    .await;
                if case == "replaced" {
                    server.request("GET").await.reply(404, "", "").await;
                } else {
                    server.metadata(&stage, &marker, 7).await;
                    let del = server.request("DELETE").await;
                    assert!(
                        del.path.contains(".blob-beam-tmp%2F")
                            && del.path.ends_with("?generation=7&ifGenerationMatch=7")
                    );
                    del.reply(if case == "pending" { 403 } else { 204 }, "", "")
                        .await;
                }
            }
            (stage, marker)
        };
        let (result, (stage, marker)) = tokio::join!(u.upload(&j), serve);
        if case == "replaced" {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("source generation")
            );
            continue;
        }
        let report = result.unwrap();
        assert!(matches!(report.method, UploadMethod::Composed { .. }));
        match case {
            "lost" => assert!(matches!(
                report.outcome,
                UploadOutcome::GcsUploaded {
                    confirmed_by: Confirmation::Head,
                    ..
                }
            )),
            "unknown" => assert!(matches!(report.outcome, UploadOutcome::Unknown { .. })),
            _ => assert_eq!(report.outcome, UploadOutcome::Conflict),
        }
        assert_eq!(report.cleanup_pending.is_some(), case == "pending");
        if matches!(case, "pending" | "unknown") {
            let (rows, ()) = tokio::join!(u.list_gcs_uploads(&b, "data/", 2), server.listing(&id));
            let rows = rows.unwrap();
            assert_eq!(rows.len(), 2);
            assert!(!serde_json::to_string(&rows).unwrap().contains(&id));
            let local = rows.iter().find(|r| r.journaled).unwrap();
            assert_eq!(local.key, KEY);
            assert!(!u.abort_gcs_upload(&b, local, false).await.unwrap());
            if case == "unknown" {
                assert!(!u.abort_gcs_upload(&b, local, true).await.unwrap());
            } else {
                let (ok, ()) = tokio::join!(u.abort_gcs_upload(&b, local, true), async {
                    server.metadata(&stage, &marker, 7).await;
                    server.request("DELETE").await.reply(204, "", "").await;
                });
                assert!(ok.unwrap());
                assert_eq!(check_state(dir.path(), &id), 0);
            }
        }
    }
}

#[tokio::test]
async fn restart_reconciles_1001_parts_without_saving_the_upload_id() {
    const LEN: u64 = PART * 1000 + 1;
    if let Ok(addr) = std::env::var("BB_TEST_MPU_CHILD_ADDR") {
        let dir = std::env::var_os("BB_TEST_MPU_CHILD_DIR").unwrap();
        let (u, _, job) = setup(
            addr.parse().unwrap(),
            Path::new(&dir),
            LEN,
            WritePrecondition::Unconditional,
        );
        let result = u.upload(&job).await;
        panic!("expected termination before the second response, got {result:?}");
    }
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "gcs_mpu::restart_reconciles_1001_parts_without_saving_the_upload_id",
            "--nocapture",
        ])
        .env("BB_TEST_MPU_CHILD_ADDR", server.addr().to_string())
        .env("BB_TEST_MPU_CHILD_DIR", dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let id = rand::random::<u128>().to_string();
    let marker = server.create(&id, false).await;
    let first = server.part(1).await;
    let interrupted = server.request("PUT").await;
    child.kill().unwrap();
    let logs = child.wait_with_output().unwrap();
    assert!(!logs.status.success());
    assert!(!String::from_utf8_lossy(&logs.stdout).contains(&id));
    assert!(!String::from_utf8_lossy(&logs.stderr).contains(&id));
    drop(interrupted);
    assert_eq!(check_state(dir.path(), &id), 1);
    // seed parts 2..=1000 in the saved journal so the 1,001-part pagination check stays fast
    let state_file = fs::read_dir(dir.path().join("state"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "json"))
        .unwrap();
    let mut saved: Value = serde_json::from_slice(&fs::read(&state_file).unwrap()).unwrap();
    let part1 = saved["parts"]["1"].clone();
    let parts_map = saved["parts"].as_object_mut().unwrap();
    for n in 2..=1000u16 {
        let mut entry = part1.clone();
        entry["number"] = json!(n);
        entry["etag"] = json!(format!("\"a&amp{n}\""));
        parts_map.insert(n.to_string(), entry);
    }
    fs::write(&state_file, serde_json::to_vec(&saved).unwrap()).unwrap();
    let (u, b, j) = setup(
        server.addr(),
        dir.path(),
        LEN,
        WritePrecondition::Unconditional,
    );
    let (rows, ()) = tokio::join!(u.list_gcs_uploads(&b, "data/", 2), server.listing(&id));
    let rows = rows.unwrap();
    assert_eq!(rows[0].kind, GcsUploadKind::RemoteXml);
    assert!(!format!("{rows:?}").contains(&id));
    let serve = async {
        let other = rand::random::<u128>().to_string();
        server.request("GET").await.ok(&listing(&other, true)).await;
        let req = server.request("GET").await;
        assert!(
            req.path
                .ends_with(&format!("&key-marker=data%2Fkey&upload-id-marker={other}"))
        );
        req.ok(&listing(&id, false)).await;
        for page in 0..2 {
            let req = server.request("GET").await;
            assert!(req.path.contains(&format!("?uploadId={id}")));
            let mut body = format!("<ListPartsResult><UploadId>{id}</UploadId>");
            if page == 0 {
                body.push_str("<IsTruncated>true</IsTruncated><NextPartNumberMarker>1000</NextPartNumberMarker>");
                for n in 1..=1000 {
                    let tag = match n {
                        2 => "different".to_owned(),
                        _ => format!("&quot;a&amp;amp{n}&quot;"),
                    };
                    body.push_str(&format!("<Part><PartNumber>{n}</PartNumber><ETag>{tag}</ETag><Size>{PART}</Size></Part>"));
                }
            } else {
                assert!(req.path.ends_with("&part-number-marker=1000"));
                body.push_str("<IsTruncated>false</IsTruncated><Part><PartNumber>1001</PartNumber><ETag>x</ETag><Size>1</Size></Part>");
            }
            body.push_str("</ListPartsResult>");
            req.ok(&body).await;
        }
        let mut crc = first;
        for _ in 2..=1000 {
            crc = crc.combine(first, PART);
        }
        assert_eq!(server.part(2).await, first);
        let last = server.part(1001).await;
        crc = crc.combine(last, 1);
        let req = server.request("POST").await;
        let xml = std::str::from_utf8(&req.body).unwrap();
        assert_eq!(xml.matches("<Part>").count(), 1001);
        assert!(xml.contains("<PartNumber>1001</PartNumber>"));
        req.ok(
            "<CompleteMultipartUploadResult><ETag>opaque</ETag></CompleteMultipartUploadResult>",
        )
        .await;
        server
            .request("GET")
            .await
            .ok(&object(KEY, &marker, 37, LEN, crc).to_string())
            .await;
    };
    let (result, ()) = tokio::join!(u.upload(&j), serve);
    let report = result.unwrap();
    assert_eq!(report.parts_resumed, 999);
    assert_eq!(report.sent_bytes, PART + 1);
    assert_eq!(report.confirmed_bytes, LEN);
    assert_eq!(check_state(dir.path(), &id), 0);
}

/// Uses an operator-provisioned, empty, temporary bucket with soft delete disabled
#[tokio::test]
#[ignore = "requires a temporary GCS bucket and Google access token"]
async fn live_xml_compose_and_abort() {
    let bucket = std::env::var("BB_GCS_MPU_BUCKET").unwrap();
    let suffix = bucket
        .strip_prefix("bbgcs-pr4-")
        .unwrap()
        .strip_suffix("-data")
        .unwrap();
    assert!(suffix.len() == 12 && suffix.bytes().all(|b| b.is_ascii_hexdigit()));
    let token = std::env::var("GOOGLE_OAUTH_ACCESS_TOKEN").unwrap();
    let http = reqwest::Client::new();
    let root = format!("https://storage.googleapis.com/storage/v1/b/{bucket}/o");
    let get = |path: String| http.get(format!("{root}{path}")).bearer_auth(&token);
    let target = GcsBucketTarget::new(
        bucket.parse().unwrap(),
        GcsAuth::static_token(BearerToken::parse(&token).unwrap()),
    );
    let dir = tempfile::tempdir().unwrap();
    let config = config_in(
        StateDir::new(dir.path().join("state")).unwrap(),
        PART * 4,
        1,
    );
    let u = Uploader::new(config, upload::silent()).unwrap();
    let job = |key: &str, tag: u8, c| {
        let path = dir.path().join(format!("source-{tag}"));
        fs::write(&path, vec![tag; SIZE as usize]).unwrap();
        u.prepare(UploadJob {
            source: UploadSource::open(path).unwrap(),
            target: UploadTarget::gcs(
                target.object(key.parse().unwrap()),
                GcsWritePolicy::Write(c),
            ),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::None,
        })
        .unwrap()
    };
    let direct = u
        .upload(&job("direct", 1, WritePrecondition::Unconditional))
        .await
        .unwrap();
    assert!(matches!(direct.method,UploadMethod::Multipart{plan} if plan.count()==3));
    let UploadOutcome::GcsUploaded { receipt, .. } = direct.outcome else {
        panic!("direct upload failed")
    };
    let crc = Crc32c::of(&vec![1; SIZE as usize]);
    assert_eq!(receipt.crc32c(), crc);
    let info: Value = serde_json::from_slice(
        &get("/direct".into())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(info.get("md5Hash").is_none());
    assert_eq!(info["crc32c"], crc.to_string());
    println!("Direct XML, three parts, CRC32C {crc}, no MD5");
    let a = job("race", 2, WritePrecondition::IfAbsent);
    let b = job("race", 3, WritePrecondition::IfAbsent);
    let (a, b) = tokio::join!(u.upload(&a), u.upload(&b));
    let reports = [a.unwrap(), b.unwrap()];
    assert!(
        reports
            .iter()
            .all(|r| matches!(r.method, UploadMethod::Composed { .. })
                && r.cleanup_pending.is_none()),
        "expected compose, methods {:?} {:?}",
        reports[0].method,
        reports[1].method
    );
    assert_eq!(
        reports
            .iter()
            .filter(|r| matches!(r.outcome, UploadOutcome::Conflict))
            .count(),
        1
    );
    let winner = reports
        .iter()
        .find_map(|r| match r.outcome {
            UploadOutcome::GcsUploaded { receipt, .. } => Some(receipt),
            _ => None,
        })
        .unwrap();
    println!(
        "Concurrent compose, one winner at generation {}, one conflict",
        winner.generation()
    );
    let wrong = job(
        "race",
        4,
        WritePrecondition::IfGenerationMatch("1".parse().unwrap()),
    );
    let report = u.upload(&wrong).await.unwrap();
    assert_eq!(report.outcome, UploadOutcome::Conflict);
    assert!(report.cleanup_pending.is_none());
    let info: Value = serde_json::from_slice(
        &get("/race".into())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(info["generation"], winner.generation().to_string());
    assert_eq!(info["crc32c"], winner.crc32c().to_string());
    assert!(
        u.list_objects(&target, ".blob-beam-tmp/", None)
            .await
            .unwrap()
            .is_empty()
    );
    println!("Wrong generation conflict, winner unchanged, zero temporary objects");
    let start = http
        .post(format!(
            "https://storage.googleapis.com/{bucket}/open?uploads"
        ))
        .bearer_auth(&token)
        .header("Content-Length", "0")
        .send()
        .await
        .unwrap();
    assert!(start.status().is_success());
    let listed = u.list_gcs_uploads(&target, "open", 2).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].kind, GcsUploadKind::Unclaimed);
    assert!(
        u.abort_gcs_upload(&target, &listed[0], false)
            .await
            .unwrap()
    );
    assert!(u.list_gcs_uploads(&target, "", 2).await.unwrap().is_empty());
    println!("One unclaimed upload listed and aborted, zero XML uploads remain");
}

#[tokio::test]
async fn an_unstarted_plan_allows_guarded_fallback_after_restart() {
    let server = Server::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (u, _, j) = setup(server.addr(), dir.path(), SIZE, WritePrecondition::IfAbsent);
    let (result, ()) = tokio::join!(u.upload(&j), async {
        server.policy().await;
        drop(server.request("POST").await);
    });
    assert!(result.unwrap_err().to_string().contains("unclaimed"));
    // reproduce a crash after the first journal write and before initiation
    let path = fs::read_dir(dir.path().join("state"))
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|p| p.extension().unwrap() == "json")
        .unwrap();
    let mut record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    record["phase"] = json!({"state":"planned"});
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    let (retry, _, job) = setup(server.addr(), dir.path(), SIZE, WritePrecondition::IfAbsent);
    let (result, ()) = tokio::join!(retry.upload(&job), async {
        server.request("GET").await.reply(403, "", "").await;
    });
    assert!(
        result
            .unwrap_err()
            .downcast_ref::<upload::ConditionalWriteUnavailable>()
            .is_some()
    );
    assert!(!path.exists());
}

#[tokio::test]
async fn denied_bucket_policy_is_cached_and_falls_back_to_a_guarded_put() {
    let server = Server::new().await;
    let dir = tempfile::tempdir().unwrap();
    let (base, _, job) = setup(
        server.addr(),
        dir.path(),
        17 << 20,
        WritePrecondition::IfAbsent,
    );
    let u = Uploader::with_transport(
        base.transport().clone(),
        config_in(base.config().state_dir.clone(), 20 << 20, 18 << 20),
        upload::silent(),
    );
    let j = u.prepare(job.job().clone()).unwrap();
    let serve = async {
        server.request("GET").await.reply(403, "", "").await;
        for _ in 0..2 {
            let put = server.request("PUT").await;
            assert_eq!(put.headers["x-goog-if-generation-match"], "0");
            assert_eq!(put.body.len(), 17 << 20);
            put.reply(412, "", "").await;
        }
    };
    let ((), ()) = tokio::join!(
        async {
            for _ in 0..2 {
                let report = u.upload(&j).await.unwrap();
                assert_eq!(report.outcome, UploadOutcome::Conflict);
                assert_eq!(report.method, UploadMethod::Single);
            }
        },
        serve
    );
}

#[tokio::test]
async fn success_status_with_xml_error_aborts_only_the_owned_upload() {
    for denied in [false, true] {
        let server = Server::new().await;
        let dir = tempfile::tempdir().unwrap();
        let (u, _, job) = setup(
            server.addr(),
            dir.path(),
            SIZE,
            WritePrecondition::Unconditional,
        );
        let id = rand::random::<u128>().to_string();
        let serve = async {
            server.create(&id, false).await;
            server
                .parts()
                .await
                .ok(&format!(
                    "<Error><Code>InvalidPart</Code><Message>{id}</Message></Error>"
                ))
                .await;
            let req = server.request("DELETE").await;
            assert!(req.path.ends_with(&format!("?uploadId={id}")));
            req.reply(if denied { 403 } else { 204 }, "", "").await;
        };
        let (result, ()) = tokio::join!(u.upload(&job), serve);
        let message = format!("{:#}", result.unwrap_err());
        assert!(message.contains("complete rejected") && !message.contains(&id));
        assert_eq!(message.contains("cleanup pending"), denied);
        assert_eq!(check_state(dir.path(), &id), usize::from(denied));
    }
}
#[tokio::test]
async fn unavailable_staging_uses_only_verified_guarded_methods() {
    for reason in ["denied", "soft delete", "no delete permission"] {
        let dir = tempfile::tempdir().unwrap();
        let server = Server::new().await;
        let (small, _, job) = setup(
            server.addr(),
            dir.path(),
            SIZE,
            WritePrecondition::IfGenerationMatch("17".parse().unwrap()),
        );
        let policy = async {
            let get = server.request("GET").await;
            assert_eq!(get.path, "/storage/v1/b/bucket");
            match reason {
                "denied" => get.reply(403, "", "").await,
                "soft delete" => get.ok(r#"{"name":"bucket","storageClass":"STANDARD","softDeletePolicy":{"retentionDurationSeconds":"604800"}}"#).await,
                _ => {
                    get.ok(r#"{"name":"bucket","storageClass":"STANDARD","softDeletePolicy":{"retentionDurationSeconds":"0"}}"#).await;
                    server.request("GET").await.ok(r#"{"permissions":["storage.objects.create","storage.objects.get"]}"#).await;
                }
            }
        };
        let (result, ()) = tokio::join!(small.upload(&job), policy);
        let error = result.unwrap_err();
        assert!(
            error
                .downcast_ref::<upload::ConditionalWriteUnavailable>()
                .is_some(),
            "{error}"
        );
        assert!(!dir.path().join("state").exists());
        let larger = Uploader::with_transport(
            small.transport().clone(),
            config_in(small.config().state_dir.clone(), 8 << 20, 1),
            upload::silent(),
        );
        let j = larger.prepare(job.job().clone()).unwrap();
        let serve = async {
            let post = server.request("POST").await;
            assert!(
                post.path
                    .starts_with("/upload/storage/v1/b/bucket/o?uploadType=resumable")
            );
            assert!(post.path.ends_with("&ifGenerationMatch=17"));
            post.reply(412, "", "").await;
        };
        let (result, ()) = tokio::join!(larger.upload(&j), serve);
        let report = result.unwrap();
        assert!(matches!(report.method, UploadMethod::Resumable { .. }));
        assert_eq!(report.outcome, UploadOutcome::Conflict);
        assert_eq!(report.sent_bytes, 0);
    }
}

#[tokio::test]
async fn ambiguous_completion_with_wrong_checksum_keeps_an_unknown_commit() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let (u, b, j) = setup(
        server.addr(),
        dir.path(),
        SIZE,
        WritePrecondition::Unconditional,
    );
    let id = rand::random::<u128>().to_string();
    let serve = async {
        let marker = server.create(&id, false).await;
        drop(server.parts().await);
        server
            .request("GET")
            .await
            .ok(&object(KEY, &marker, 17, SIZE, Crc32c::of(b"other")).to_string())
            .await;
    };
    let (result, ()) = tokio::join!(u.upload(&j), serve);
    assert!(matches!(
        result.unwrap().outcome,
        UploadOutcome::Unknown { .. }
    ));
    let (rows, ()) = tokio::join!(u.list_gcs_uploads(&b, "data/", 2), server.listing(&id));
    let rows = rows.unwrap();
    assert_eq!(rows[0].kind, GcsUploadKind::Unknown);
    assert!(!u.abort_gcs_upload(&b, &rows[0], true).await.unwrap());
    assert_eq!(check_state(dir.path(), &id), 1);
}

#[tokio::test]
async fn source_change_after_stage_completion_releases_only_the_verified_stage() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let (u, _, j) = setup(server.addr(), dir.path(), SIZE, WritePrecondition::IfAbsent);
    let id = rand::random::<u128>().to_string();
    let serve = async {
        server.policy().await;
        let marker = server.create(&id, true).await;
        let stage = format!(".blob-beam-tmp/{marker}/0");
        let complete = server.parts().await;
        fs::write(dir.path().join("source"), b"changed").unwrap();
        complete
            .reply(
                200,
                "x-goog-generation: 19\r\n",
                "<CompleteMultipartUploadResult><ETag>x</ETag></CompleteMultipartUploadResult>",
            )
            .await;
        server.metadata(&stage, &marker, 19).await;
        server.metadata(&stage, &marker, 19).await;
        let del = server.request("DELETE").await;
        assert!(
            del.path.contains(".blob-beam-tmp%2F")
                && del.path.ends_with("?generation=19&ifGenerationMatch=19")
        );
        del.reply(204, "", "").await;
    };
    let (result, ()) = tokio::join!(
        async {
            let result = u.upload(&j).await;
            assert_eq!(check_state(dir.path(), &id), 0);
            result
        },
        serve
    );
    assert!(result.unwrap_err().to_string().contains("changed"));
}

#[tokio::test]
async fn transient_part_outage_keeps_proven_progress() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let (u, b, j) = setup(
        server.addr(),
        dir.path(),
        SIZE,
        WritePrecondition::Unconditional,
    );
    let id = rand::random::<u128>().to_string();
    let serve = async {
        server.create(&id, false).await;
        server.part(1).await;
        let second = server.request("PUT").await;
        let count = u.counters().bytes_confirmed;
        second.reply(503, "", &id).await;
        count
    };
    let (result, count) = timeout(Duration::from_secs(4), async {
        tokio::join!(u.upload(&j), serve)
    })
    .await
    .expect("a temporary part failure must not start DELETE");
    assert_eq!(count, PART);
    let message = result.unwrap_err().to_string();
    assert!(message.contains("part 2") && !message.contains(&id));
    let (rows, ()) = tokio::join!(u.list_gcs_uploads(&b, "data/", 1), server.listing(&id));
    assert_eq!(rows.unwrap()[0].kind, GcsUploadKind::RemoteXml);
    let file = fs::read_dir(dir.path().join("state"))
        .unwrap()
        .flatten()
        .find(|e| e.path().extension().unwrap() == "json")
        .unwrap();
    let state: Value = serde_json::from_slice(&fs::read(file.path()).unwrap()).unwrap();
    assert_eq!(state["phase"]["state"], "sending");
    assert_eq!(state["parts"]["1"]["size"], PART);
}

#[tokio::test]
async fn staged_finalization_can_be_recovered_or_aborted() {
    for action in ["late completion", "abort", "resume"] {
        let dir = tempfile::tempdir().unwrap();
        let server = Server::new().await;
        let (u, b, j) = setup(server.addr(), dir.path(), SIZE, WritePrecondition::IfAbsent);
        let id = rand::random::<u128>().to_string();
        let serve = async {
            server.policy().await;
            let marker = server.create(&id, true).await;
            drop(server.parts().await);
            server.request("GET").await.reply(404, "", "").await;
            marker
        };
        let (result, marker) = tokio::join!(u.upload(&j), serve);
        assert!(matches!(
            result.unwrap().outcome,
            UploadOutcome::Unknown { .. }
        ));
        let stage = format!(".blob-beam-tmp/{marker}/0");
        let (rows, ()) = tokio::join!(u.list_gcs_uploads(&b, "data/", 1), async {
            server.request("GET").await.ok("<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>").await;
        });
        let rows = rows.unwrap();
        assert_eq!(rows[0].kind, GcsUploadKind::LocalStaged);
        let discover = async {
            server.request("GET").await.reply(404, "", "").await;
            let req = server.request("GET").await;
            assert!(req.path.contains(".blob-beam-tmp%2F"));
            if action == "late completion" {
                req.ok("<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>").await;
            } else {
                req.ok(&listing(&id, false).replace(KEY, &stage)).await;
            }
        };
        if action == "late completion" {
            let cleanup = async {
                discover.await;
                server.metadata(&stage, &marker, 7).await;
                server.metadata(&stage, &marker, 7).await;
                let req = server.request("DELETE").await;
                assert!(req.path.contains(&stage.replace('/', "%2F")));
                assert!(req.path.ends_with("?generation=7&ifGenerationMatch=7"));
                req.reply(204, "", "").await;
            };
            let (ok, ()) = timeout(Duration::from_secs(4), async {
                tokio::join!(u.abort_gcs_upload(&b, &rows[0], true), cleanup)
            })
            .await
            .expect("abort must check for a stage that finished during discovery");
            assert!(ok.unwrap());
        } else if action == "abort" {
            let (ok, ()) = tokio::join!(u.abort_gcs_upload(&b, &rows[0], true), async {
                discover.await;
                let req = server.request("DELETE").await;
                assert!(req.path.ends_with(&format!("?uploadId={id}")));
                req.reply(204, "", "").await;
                server.request("GET").await.reply(404, "", "").await;
            });
            assert!(ok.unwrap());
        } else {
            let (result, ()) = tokio::join!(u.upload(&j), async {
                discover.await;
                server.request("GET").await.ok(&format!("<ListPartsResult><UploadId>{id}</UploadId><IsTruncated>false</IsTruncated></ListPartsResult>")).await;
                server.parts().await.ok("<CompleteMultipartUploadResult><ETag>x</ETag></CompleteMultipartUploadResult>").await;
                server.metadata(&stage, &marker, 7).await;
                server
                    .request("POST")
                    .await
                    .ok(
                        &object(KEY, &marker, 8, SIZE, Crc32c::of(&vec![0; SIZE as usize]))
                            .to_string(),
                    )
                    .await;
                server.request("GET").await.reply(404, "", "").await;
            });
            assert!(
                matches!(result.unwrap().outcome,UploadOutcome::GcsUploaded{receipt,..} if receipt.generation().get()==8)
            );
        }
        assert_eq!(check_state(dir.path(), &id), 0);
    }
}

#[tokio::test]
async fn retry_only_known_rejections_and_pinned_cleanup() {
    for point in ["bucket", "create", "complete", "compose", "cleanup"] {
        let dir = tempfile::tempdir().unwrap();
        let server = Server::new().await;
        let (base, _, j) = setup(server.addr(), dir.path(), SIZE, WritePrecondition::IfAbsent);
        let mut config = base.config().clone();
        config.retry.max_retries = 1;
        let u = Uploader::with_transport(base.transport().clone(), config, upload::silent());
        let id = rand::random::<u128>().to_string();
        let serve = async {
            if point == "bucket" {
                server.request("GET").await.reply(503, "", "").await;
            }
            server.policy().await;
            if point == "create" {
                server.request("POST").await.reply(429, "", "").await;
            }
            let marker = server.create(&id, true).await;
            let stage = format!(".blob-beam-tmp/{marker}/0");
            let mut post = server.parts().await;
            if point == "complete" {
                post.reply(429, "", "").await;
                post = server.request("POST").await;
            }
            post.ok(
                "<CompleteMultipartUploadResult><ETag>x</ETag></CompleteMultipartUploadResult>",
            )
            .await;
            server.metadata(&stage, &marker, 7).await;
            if point == "compose" {
                server.request("POST").await.reply(429, "", "").await;
            }
            server.request("POST").await.reply(412, "", "").await;
            server.metadata(&stage, &marker, 7).await;
            server.metadata(&stage, &marker, 7).await;
            if point == "cleanup" {
                server.request("DELETE").await.reply(503, "", "").await;
            }
            let req = server.request("DELETE").await;
            assert!(req.path.ends_with("?generation=7&ifGenerationMatch=7"));
            req.reply(204, "", "").await;
        };
        let (result, ()) = timeout(Duration::from_secs(4), async {
            tokio::join!(u.upload(&j), serve)
        })
        .await
        .unwrap_or_else(|_| panic!("no retry at {point}"));
        let report = result.unwrap();
        assert_eq!(report.outcome, UploadOutcome::Conflict);
        assert_eq!(report.confirmed_bytes, SIZE);
        assert!(report.cleanup_pending.is_none());
    }
}

#[tokio::test]
async fn transient_xml_error_requires_readback() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let (u, _, j) = setup(
        server.addr(),
        dir.path(),
        SIZE,
        WritePrecondition::Unconditional,
    );
    let id = rand::random::<u128>().to_string();
    let serve = async {
        let marker = server.create(&id, false).await;
        server
            .parts()
            .await
            .ok("<Error><Code>InternalError</Code><Message>lost</Message></Error>")
            .await;
        server.metadata(KEY, &marker, 19).await;
    };
    let (result, ()) = tokio::join!(u.upload(&j), serve);
    assert!(matches!(
        result.unwrap().outcome,
        UploadOutcome::GcsUploaded {
            confirmed_by: Confirmation::Head,
            ..
        }
    ));
}

#[tokio::test]
async fn foreign_damaged_journal_cannot_block_other_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let (u, b, _) = setup(
        server.addr(),
        dir.path(),
        SIZE,
        WritePrecondition::Unconditional,
    );
    let state = dir.path().join("state");
    fs::create_dir_all(&state).unwrap();
    fs::write(state.join("gcs-foreign-invalid.json"), "{").unwrap();
    let (rows, ()) = tokio::join!(
        u.list_gcs_uploads(&b, "data/", 1),
        server.listing("test-foreign")
    );
    assert_eq!(rows.unwrap()[0].kind, GcsUploadKind::Unclaimed);
}

#[tokio::test]
async fn large_gcs_whole_file_groups_grow_the_part_size() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let (base, _, j) = setup(
        server.addr(),
        dir.path(),
        SIZE,
        WritePrecondition::Unconditional,
    );
    let u = Uploader::with_transport(
        base.transport().clone(),
        config_in(base.config().state_dir.clone(), 16 << 20, 1),
        upload::silent(),
    );
    let path = dir.path().join("source");
    fs::File::create(&path)
        .unwrap()
        .set_len(10000 * (8 << 20) + 1)
        .unwrap();
    let mut job = j.job().clone();
    job.source = UploadSource::open(path).unwrap();
    let plan = upload::UploadPlan {
        jobs: vec![job],
        whole_files: vec![upload::WholeFileDigest {
            jobs: vec![0],
            mode: upload::WholeFileDigestMode::Report,
        }],
        ..Default::default()
    };
    let prepared = u.prepare_plan(&plan).unwrap();
    assert!(
        matches!(prepared.jobs()[0].method(),UploadMethod::Multipart{plan} if plan.part_size()==16<<20 && plan.count()==5001)
    );
}

#[tokio::test]
async fn source_change_while_checking_skip_has_no_obligation() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let (u, b, j) = setup(
        server.addr(),
        dir.path(),
        SIZE,
        WritePrecondition::Unconditional,
    );
    let mut job = j.job().clone();
    job.target = UploadTarget::gcs(
        b.object(KEY.parse().unwrap()),
        GcsWritePolicy::SkipIfChecksumMatches,
    );
    let j = u.prepare(job).unwrap();
    let (result, ()) = tokio::join!(u.upload(&j), async {
        let req = server.request("GET").await;
        fs::write(dir.path().join("source"), b"changed").unwrap();
        req.reply(404, "", "").await;
    });
    assert!(result.unwrap_err().to_string().contains("changed"));
    assert_eq!(check_state(dir.path(), "unused"), 0);
}

#[tokio::test]
async fn resumed_parts_release_hash_ahead_budget_for_following_files() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let id = rand::random::<u128>().to_string();
    let provider = GcsTokenProvider::static_token(BearerToken::parse("tok").unwrap());
    let transport =
        Transport::with_gcs_write_emulator(transport_config(), server.addr(), &provider).unwrap();
    let mut cfg = config_in(
        StateDir::new(dir.path().join("state")).unwrap(),
        PART * 4,
        4096,
    );
    cfg.retry.max_retries = 1;
    cfg.checkpoint_interval = Duration::from_millis(1);
    let u = Uploader::with_transport(transport, cfg, upload::silent());
    let bucket = GcsBucketTarget::new(
        "bucket".parse().unwrap(),
        GcsAuth::Bearer(BearerAuth::Provider(provider)),
    );
    let path_a = dir.path().join("a");
    let path_b = dir.path().join("b");
    fs::write(&path_a, vec![0x41; SIZE as usize]).unwrap();
    fs::write(&path_b, vec![0x42; 1024]).unwrap();
    let digest_key = upload::MetadataName::new("blake3").unwrap();
    let job_a = UploadJob {
        source: UploadSource::open(&path_a).unwrap(),
        target: UploadTarget::gcs(
            bucket.object(KEY.parse().unwrap()),
            GcsWritePolicy::Write(WritePrecondition::Unconditional),
        ),
        metadata: ObjectMetadata::new(),
        digest: ContentDigest::Metadata {
            key: digest_key.clone(),
        },
    };
    let job_b = UploadJob {
        source: UploadSource::open(&path_b).unwrap(),
        target: UploadTarget::gcs(
            bucket.object("data/small".parse().unwrap()),
            GcsWritePolicy::Write(WritePrecondition::Unconditional),
        ),
        metadata: ObjectMetadata::new(),
        digest: ContentDigest::Metadata { key: digest_key },
    };

    // persist parts 1 and 2, then interrupt before part 3 finishes
    let prep_a = u.prepare(job_a.clone()).unwrap();
    let mut marker = String::new();
    let mut p1 = None;
    let mut p2 = None;
    let (first_run, ()) = tokio::join!(u.upload(&prep_a), async {
        let req = server.request("POST").await;
        marker = req.headers["x-goog-meta-blob-beam-write"].clone();
        req.ok(&format!(
            "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
        ))
        .await;
        let mut p3 = None;
        while p1.is_none() || p2.is_none() {
            let req = server.request("PUT").await;
            let crc = Crc32c::of(&req.body);
            if req.path.contains("?partNumber=1&uploadId=") {
                req.reply(
                    200,
                    &format!("ETag: \"a&amp1\"\r\nx-goog-hash: crc32c={crc}\r\n"),
                    "",
                )
                .await;
                p1 = Some(crc);
            } else if req.path.contains("?partNumber=2&uploadId=") {
                req.reply(
                    200,
                    &format!("ETag: \"a&amp2\"\r\nx-goog-hash: crc32c={crc}\r\n"),
                    "",
                )
                .await;
                p2 = Some(crc);
            } else {
                assert!(req.path.contains("?partNumber=3&uploadId="));
                p3 = Some(req);
            }
        }
        // fail part 3 so the journal keeps parts 1 and 2
        let first_p3 = match p3 {
            Some(req) => req,
            None => server.request("PUT").await,
        };
        assert!(first_p3.path.contains("?partNumber=3&uploadId="));
        first_p3.reply(500, "", "").await;
        let second_p3 = server.request("PUT").await;
        assert!(second_p3.path.contains("?partNumber=3&uploadId="));
        second_p3.reply(500, "", "").await;
    });
    assert!(first_run.is_err());
    let part_crcs = [p1.unwrap(), p2.unwrap()];

    // second run: hash_ahead_bytes is smaller than SIZE so file B is blocked until file A
    // releases its resumed 2 * PART bytes before part 3 finishes
    let plan = upload::UploadPlan {
        jobs: vec![job_a, job_b],
        ..Default::default()
    };
    let options = upload::BulkUploadOptions {
        hash_ahead_bytes: PART,
        ..Default::default()
    };
    let (bulk, ()) = tokio::join!(u.upload_plan(&plan, options), async {
        server.listing(&id).await;
        let list_parts = server.request("GET").await;
        assert!(list_parts.path.contains(&format!("?uploadId={id}")));
        list_parts
            .ok(&format!(
                "<ListPartsResult><UploadId>{id}</UploadId><IsTruncated>false</IsTruncated>\
                 <Part><PartNumber>1</PartNumber><ETag>&quot;a&amp;amp1&quot;</ETag><Size>{PART}</Size></Part>\
                 <Part><PartNumber>2</PartNumber><ETag>&quot;a&amp;amp2&quot;</ETag><Size>{PART}</Size></Part>\
                 </ListPartsResult>"
            ))
            .await;

        // hold file A's part 3 while waiting for file B to start uploading
        let first_put = server.request("PUT").await;
        let second_put = server.request("PUT").await;
        let (part3, small) = if first_put.path.contains("?partNumber=3&uploadId=") {
            (first_put, second_put)
        } else {
            (second_put, first_put)
        };
        assert!(part3.path.contains(&format!("?partNumber=3&uploadId={id}")));
        assert_eq!(small.path, "/bucket/data/small");

        // finish file B before releasing file A's part 3
        let small_crc = Crc32c::of(&small.body);
        let small_len = small.body.len();
        small
            .reply(
                200,
                &format!(
                    "x-goog-generation: 21\r\nx-goog-stored-content-length: {small_len}\r\nx-goog-hash: crc32c={small_crc}\r\n"
                ),
                "",
            )
            .await;

        let part3_crc = Crc32c::of(&part3.body);
        part3
            .reply(
                200,
                &format!("ETag: \"a&amp3\"\r\nx-goog-hash: crc32c={part3_crc}\r\n"),
                "",
            )
            .await;

        let complete = server.request("POST").await;
        complete
            .ok("<CompleteMultipartUploadResult><ETag>opaque</ETag></CompleteMultipartUploadResult>")
            .await;
        let full_crc = part_crcs[0]
            .combine(part_crcs[1], PART)
            .combine(part3_crc, SIZE - 2 * PART);
        server
            .request("GET")
            .await
            .ok(&object(KEY, &marker, 22, SIZE, full_crc).to_string())
            .await;
    });
    let report = bulk.unwrap();
    assert_eq!(report.objects.len(), 2);
    assert_eq!(report.objects[0].parts_resumed, 2);
    assert_eq!(check_state(dir.path(), &id), 0);
}

#[tokio::test]
async fn staged_initiating_abort_cleans_temporary_upload() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new().await;
    let (u, b, j) = setup(server.addr(), dir.path(), SIZE, WritePrecondition::IfAbsent);
    let id = rand::random::<u128>().to_string();
    let mut stage_key = String::new();
    let (first, ()) = tokio::join!(u.upload(&j), async {
        server.policy().await;
        let req = server.request("POST").await;
        let marker = req.headers["x-goog-meta-blob-beam-write"].clone();
        stage_key = format!(".blob-beam-tmp/{marker}/0");
        assert_eq!(req.path, format!("/bucket/{stage_key}?uploads"));
        // drop the initiation reply so the journal stays in Phase::Initiating
        drop(req);
    });
    assert!(first.is_err());
    assert_eq!(check_state(dir.path(), &id), 1);

    let (rows, ()) = tokio::join!(u.list_gcs_uploads(&b, "data/", 2), async {
        server
            .request("GET")
            .await
            .ok("<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>")
            .await;
    });
    let rows = rows.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].kind, GcsUploadKind::Initiating);
    assert_eq!(rows[0].key, KEY);

    let (aborted, ()) = tokio::join!(u.abort_gcs_upload(&b, &rows[0], true), async {
        let list_req = server.request("GET").await;
        assert!(list_req.path.contains(".blob-beam-tmp"));
        list_req
            .ok(&format!(
                "<ListMultipartUploadsResult><IsTruncated>false</IsTruncated>\
                 <Upload><Key>{stage_key}</Key><UploadId>{id}</UploadId>\
                 <Initiated>2026-12-11T00:00:00Z</Initiated></Upload></ListMultipartUploadsResult>"
            ))
            .await;
        let del = server.request("DELETE").await;
        assert_eq!(del.path, format!("/bucket/{stage_key}?uploadId={id}"));
        del.reply(204, "", "").await;
    });
    assert!(aborted.unwrap());
    assert_eq!(check_state(dir.path(), &id), 0);
}

#[tokio::test]
async fn concurrent_gcs_multipart_uploads_bound_peak_buffered_bytes() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let provider = GcsTokenProvider::static_token(BearerToken::parse("tok").unwrap());
    let mut tcfg = transport_config();
    tcfg.connections = 2.try_into().unwrap();
    let transport = Transport::with_gcs_write_emulator(tcfg, addr, &provider).unwrap();
    // large memory budget (16 parts) with 4 open uploads of 4 parts each and connections=2
    let mut cfg = config_in(
        StateDir::new(dir.path().join("state")).unwrap(),
        PART * 16,
        4096,
    );
    cfg.budget =
        upload::UploadBudget::new(PART * 16, upload::PartSize::new(PART).unwrap()).unwrap();
    let u = Uploader::with_transport(transport, cfg, upload::silent());
    let bucket = GcsBucketTarget::new(
        "bucket".parse().unwrap(),
        GcsAuth::Bearer(BearerAuth::Provider(provider)),
    );

    let file_size = PART * 4;
    let mut jobs = Vec::new();
    for i in 0..4 {
        let path = dir.path().join(format!("file-{i}"));
        fs::write(&path, vec![(i as u8) + 1; file_size as usize]).unwrap();
        jobs.push(UploadJob {
            source: UploadSource::open(&path).unwrap(),
            target: UploadTarget::gcs(
                bucket.object(format!("data/obj-{i}").parse().unwrap()),
                GcsWritePolicy::Write(WritePrecondition::Unconditional),
            ),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::None,
        });
    }
    let plan = upload::UploadPlan {
        jobs,
        ..Default::default()
    };
    let options = upload::BulkUploadOptions {
        max_open_uploads: 4.try_into().unwrap(),
        ..Default::default()
    };

    let server = tokio::spawn(async move {
        let mut next_id = 0u64;
        let markers = std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::<
            String,
            (String, String, u64),
        >::new()));
        while let Ok((socket, _)) = listener.accept().await {
            let markers = markers.clone();
            next_id += 1;
            let req_id = next_id;
            tokio::spawn(async move {
                let mut reader = BufReader::new(socket);
                let mut line = String::new();
                match reader.read_line(&mut line).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
                let mut parts = line.split_whitespace();
                let method = parts.next().unwrap().to_owned();
                let path = parts.next().unwrap().to_owned();
                let mut headers = std::collections::HashMap::new();
                loop {
                    line.clear();
                    reader.read_line(&mut line).await.unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    let (k, v) = line.split_once(':').unwrap();
                    headers.insert(k.to_ascii_lowercase(), v.trim().to_owned());
                }
                let len: usize = headers
                    .get("content-length")
                    .map_or(0, |v| v.parse().unwrap());
                let mut body = vec![0; len];
                reader.read_exact(&mut body).await.unwrap();

                let (status, extra_headers, resp_body) = if method == "POST"
                    && path.ends_with("?uploads")
                {
                    let key = path
                        .strip_prefix("/bucket/")
                        .unwrap()
                        .strip_suffix("?uploads")
                        .unwrap()
                        .to_owned();
                    let marker = headers["x-goog-meta-blob-beam-write"].clone();
                    let upload_id = format!("u-{req_id}");
                    markers
                        .lock()
                        .unwrap()
                        .insert(upload_id.clone(), (key, marker, req_id + 10));
                    (
                        200,
                        String::new(),
                        format!(
                            "<InitiateMultipartUploadResult><UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>"
                        ),
                    )
                } else if method == "PUT" {
                    // brief pause so all 4 open uploads contend on part slots concurrently
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let crc = Crc32c::of(&body);
                    (
                        200,
                        format!("ETag: \"part-{req_id}\"\r\nx-goog-hash: crc32c={crc}\r\n"),
                        String::new(),
                    )
                } else if method == "POST" && path.contains("?uploadId=") {
                    let upload_id = path.split("?uploadId=").nth(1).unwrap();
                    let generation = markers.lock().unwrap()[upload_id].2;
                    (
                        200,
                        format!("x-goog-generation: {generation}\r\n"),
                        "<CompleteMultipartUploadResult><ETag>done</ETag></CompleteMultipartUploadResult>".to_owned(),
                    )
                } else if method == "GET" && path.starts_with("/storage/v1/b/bucket/o/") {
                    let encoded = path
                        .strip_prefix("/storage/v1/b/bucket/o/")
                        .unwrap()
                        .split('?')
                        .next()
                        .unwrap();
                    let key = encoded.replace("%2F", "/");
                    let idx: u8 = key.rsplit('-').next().unwrap().parse().unwrap();
                    let (_, marker, generation) = markers
                        .lock()
                        .unwrap()
                        .values()
                        .find(|(k, _, _)| k == &key)
                        .cloned()
                        .unwrap();
                    let crc = Crc32c::of(&vec![idx + 1; file_size as usize]);
                    (
                        200,
                        String::new(),
                        object(&key, &marker, generation, file_size, crc).to_string(),
                    )
                } else {
                    panic!("unexpected request: {method} {path}");
                };
                let reply = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = reader.into_inner().write_all(reply.as_bytes()).await;
            });
        }
    });

    let report = u.upload_plan(&plan, options).await.unwrap();
    server.abort();
    assert_eq!(report.objects.len(), 4);
    assert!(!report.has_unsettled());
    // with connections=2, part_slots = 2 + ceil(2/4) = 3, far below the 16-part memory budget
    assert!(
        u.counters().peak_buffered_bytes <= PART * 3,
        "peak_buffered_bytes={} exceeded 3 * PART ({})",
        u.counters().peak_buffered_bytes,
        PART * 3
    );
    assert_eq!(u.counters().buffered_bytes, 0);
}

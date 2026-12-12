//! Opt-in acceptance tests for a disposable regional bucket and its attached GCE account

use std::env;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::Barrier;
use std::time::{Duration, Instant};

use blob_beam::checksum::Crc32c;
use blob_beam::gcs::{GcsBucketTarget, GcsSelection, GcsTransportMode};
use blob_beam::gcs_auth::{BearerAuth, GcsAuth};
use blob_beam::upload::{
    self, GcsWritePolicy, GrowingFile, GrowingJob, GrowingLen, ObjectMetadata, StateDir,
    StreamDigest, UploadTarget, Uploader, WritePrecondition,
};
use blob_beam::{
    Blake3Hex, DownloadJob, FetchConfig, Fetcher, SourceResolver, Transport, TransportConfig,
    Verification,
};
use eyre::{Result, ensure, eyre};
use serde_json::{Value, json};

use crate::gcs_grpc::live::cloud;

const MIB: usize = 1 << 20;
const LARGE: usize = 24 * MIB + 17;

struct Live {
    route: &'static str,
    dir: tempfile::TempDir,
    bucket: GcsBucketTarget,
    transport: Transport,
    uploader: Uploader,
}

impl Live {
    async fn new(route: &'static str) -> Result<Self> {
        ensure!(
            env::var("CLOUDSDK_CORE_PROJECT")? == "gen-lang-client-0828469940",
            "wrong project"
        );
        let run = env::var("BB_GCS_GCE_RUN")?;
        let id = run
            .strip_prefix("bbgcs-")
            .ok_or_else(|| eyre!("wrong run"))?;
        ensure!(
            id.len() == 16 && id.bytes().all(|c| c.is_ascii_hexdigit()),
            "wrong run"
        );
        let meta = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(4))
            .build()?;
        for (key, expected) in [
            (
                "project/project-id",
                "gen-lang-client-0828469940".to_owned(),
            ),
            ("instance/name", format!("{run}-vm")),
            (
                "instance/service-accounts/default/email",
                format!("{run}@gen-lang-client-0828469940.iam.gserviceaccount.com"),
            ),
            ("instance/attributes/bb-bucket", format!("{run}-data")),
        ] {
            let value = meta
                .get(format!(
                    "http://metadata.google.internal/computeMetadata/v1/{key}"
                ))
                .header("Metadata-Flavor", "Google")
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            ensure!(value == expected, "wrong GCE environment");
        }
        let GcsAuth::Bearer(BearerAuth::MetadataOrUnsigned(probe)) =
            GcsAuth::discover(&|n| env::var(n).ok())?.auth
        else {
            return Err(eyre!("expected metadata credentials"));
        };
        let provider = probe
            .provider()
            .await?
            .ok_or_else(|| eyre!("missing VM identity"))?;
        let bucket = GcsBucketTarget::new(
            format!("{run}-data").parse()?,
            GcsAuth::Bearer(BearerAuth::Provider(provider)),
        );
        let dir = tempfile::tempdir()?;
        let mode: GcsTransportMode = route.parse()?;
        if mode == GcsTransportMode::GrpcTls {
            ensure!(
                env::var("GOOGLE_CLOUD_DISABLE_DIRECT_PATH")? == "true",
                "TLS control requires discovery disabled"
            );
        }
        let transport = Transport::new(TransportConfig {
            gcs_transport: mode,
            ..Default::default()
        })?;
        let uploader = Uploader::with_transport(
            transport.clone(),
            crate::upload::config_in(StateDir::new(dir.path().join("state"))?, 16 << 20, 1 << 20),
            upload::silent(),
        );
        Ok(Self {
            route,
            dir,
            bucket,
            transport,
            uploader,
        })
    }
    fn url(&self, key: &str) -> String {
        format!("gs://{}/{}/{key}", self.bucket.bucket(), self.route)
    }
    fn cli(&self, args: &[&str]) -> Command {
        let mut command = Command::new(
            env::var_os("BB_GCS_CLI").unwrap_or_else(|| env!("CARGO_BIN_EXE_blob-beam").into()),
        );
        command
            .current_dir(self.dir.path())
            .env("XDG_STATE_HOME", self.dir.path())
            .args(["--gcs-transport", self.route, "--json", "-q"])
            .args(args);
        command
    }
    fn command(&self, args: &[&str]) -> Result<Value> {
        let out = self.cli(args).output()?;
        ensure!(out.status.success(), "{} failed on {}", args[0], self.route);
        Ok(serde_json::from_slice(&out.stdout)?)
    }
    fn put(&self, key: &str, bytes: &[u8], flags: &[&str]) -> Result<Value> {
        fs::write(self.dir.path().join("input"), bytes)?;
        let url = self.url(key);
        let mut args = vec![
            "put",
            "input",
            &url,
            "--blake3",
            "--part-size",
            "5MiB",
            "--gcs-shard-size",
            "8MiB",
            "--memory",
            "16MiB",
        ];
        args.extend_from_slice(flags);
        let r = self.command(&args)?;
        assert_eq!(r["receipt"]["size"], bytes.len());
        assert_eq!(r["receipt"]["crc32c"], Crc32c::of(bytes).to_string());
        assert_eq!(r["blake3"], Blake3Hex::digest(bytes).to_string());
        assert!(r["receipt"]["generation"].as_u64().unwrap() > 0);
        Ok(r)
    }
    async fn describe(&self, key: &str) -> Result<Value> {
        Ok(serde_json::from_slice(
            &cloud(&[
                "storage",
                "objects",
                "describe",
                &self.url(key),
                "--raw",
                "--format=json",
            ])
            .await,
        )?)
    }
    async fn verify(&self, key: &str, bytes: &[u8], r: &Value) -> Result<Value> {
        let info = self.describe(key).await?;
        assert_eq!(info["generation"], r["receipt"]["generation"].to_string());
        assert_eq!(info["size"], bytes.len().to_string());
        assert_eq!(info["crc32c"], Crc32c::of(bytes).to_string());
        assert!(info["metadata"]["blob-beam-write"].is_string());
        assert!(cloud(&["storage", "cat", &self.url(key)]).await == bytes);
        Ok(info)
    }
    async fn round_trips(&self) -> Result<()> {
        for len in [
            0,
            1,
            (1 << 18) - 1,
            1 << 18,
            (1 << 18) + 1,
            2 * MIB - 1,
            2 * MIB,
            2 * MIB + 1,
            16 * MIB - 1,
            16 * MIB,
            16 * MIB + 1,
        ] {
            let bytes = crate::support::data(len, 13);
            let key = format!("sizes/{len}");
            let r = self.put(&key, &bytes, &["--if-absent"])?;
            assert_eq!(r["status"], "gcs_uploaded");
            let dest = format!("size-{len}");
            self.command(&["get", &self.url(&key), &dest])?;
            assert!(fs::read(self.dir.path().join(dest))? == bytes);
        }
        let bytes = vec![17; 9 * MIB + 1];
        let mut child = self
            .cli(&[
                "put",
                "-",
                &self.url("stdin"),
                "--blake3",
                "--single-put-max",
                "1MiB",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        child.stdin.take().unwrap().write_all(&bytes)?;
        let out = child.wait_with_output()?;
        ensure!(out.status.success(), "stdin failed");
        let r: Value = serde_json::from_slice(&out.stdout)?;
        assert_eq!(r["method"]["kind"], "resumable");
        self.verify("stdin", &bytes, &r).await?;
        let path = self.dir.path().join("growing");
        let mut file = fs::File::create(&path)?;
        file.write_all(&bytes)?;
        let (tx, rx) = tokio::sync::watch::channel(GrowingLen::Committed(bytes.len() as u64));
        let target = self
            .bucket
            .object(format!("{}/growing", self.route).parse()?);
        let prepared = self.uploader.prepare_growing(GrowingJob {
            source: GrowingFile::open(&path, rx)?,
            expected_len: (bytes.len() + 1) as u64,
            target: UploadTarget::gcs(target, GcsWritePolicy::Write(WritePrecondition::IfAbsent)),
            metadata: ObjectMetadata::new(),
            digest: StreamDigest::Report,
        })?;
        let producer = async {
            tokio::time::timeout(Duration::from_secs(30), async {
                while self.uploader.bytes_sent() == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            file.write_all(b"x")?;
            tx.send(GrowingLen::Final((bytes.len() + 1) as u64))?;
            Ok::<_, eyre::Report>(())
        };
        let (report, ()) = tokio::try_join!(self.uploader.upload_growing(&prepared), producer)?;
        let mut expected = bytes;
        expected.push(b'x');
        self.verify("growing", &expected, &serde_json::to_value(report)?)
            .await?;
        Ok(())
    }
    fn tree(&self) -> Result<()> {
        let root = self.dir.path();
        fs::create_dir_all(root.join("tree/ascii"))?;
        fs::write(root.join("tree/ascii/a.bin"), b"plain")?;
        fs::write(root.join("tree/ascii/b.txt"), b"other")?;
        fs::write(root.join("tree/é%20"), b"literal")?;
        self.command(&["put-tree", "tree", &self.url("tree/"), "--if-absent"])?;
        let literal = self.url("tree/é%20");
        self.command(&["get", &literal, "literal"])?;
        assert_eq!(fs::read(root.join("literal"))?, b"literal");
        self.command(&[
            "sync",
            &self.url("tree/ascii/"),
            "filtered",
            "--suffix",
            ".bin",
        ])?;
        assert_eq!(fs::read(root.join("filtered/a.bin"))?, b"plain");
        assert!(!root.join("filtered/b.txt").exists());
        fs::write(
            root.join("keys"),
            format!("{}/tree/ascii/b.txt\n", self.route),
        )?;
        self.command(&[
            "sync",
            &self.url("tree/ascii/"),
            "keys-out",
            "--keys-file",
            "keys",
        ])?;
        assert_eq!(fs::read(root.join("keys-out/b.txt"))?, b"other");
        let bad = self.cli(&["sync", &self.url("tree/"), "unsafe"]).output()?;
        assert!(
            !bad.status.success() && String::from_utf8_lossy(&bad.stderr).contains("relative path")
        );
        let manifest = json!({"version":1,"files":[
            {"source":literal,"rel_path":"literal.bin","blake3":Blake3Hex::digest(b"literal")},
            {"source":self.url("tree/ascii/a.bin"),"rel_path":"ascii.bin","blake3":Blake3Hex::digest(b"plain")}
        ]});
        fs::write(root.join("manifest.json"), manifest.to_string())?;
        self.command(&["manifest", "manifest.json", "out"])?;
        assert_eq!(fs::read(root.join("out/literal.bin"))?, b"literal");
        assert_eq!(fs::read(root.join("out/ascii.bin"))?, b"plain");
        Ok(())
    }
    async fn skip(&self) -> Result<()> {
        let mut bytes = vec![18; LARGE];
        let flags = ["--skip-existing", "checksum", "--meta", "tag=first"];
        let r = self.put("large", &bytes, &flags)?;
        assert_eq!(
            r["method"]["kind"],
            if self.route == "http" {
                "multipart"
            } else {
                "sharded"
            }
        );
        let info = self.verify("large", &bytes, &r).await?;
        assert!(info.get("md5Hash").is_none());
        assert_eq!(info["metadata"]["tag"], "first");
        let skipped = self.put("large", &bytes, &flags)?;
        assert_eq!(skipped["status"], "gcs_skipped");
        assert_eq!(skipped["receipt"], r["receipt"]);
        bytes[0] ^= 1;
        let changed = self.put("large", &bytes, &flags)?;
        assert_eq!(changed["status"], "gcs_uploaded");
        let meta = self.put(
            "large",
            &bytes,
            &["--skip-existing", "checksum", "--meta", "tag=second"],
        )?;
        assert_eq!(meta["status"], "gcs_uploaded");
        assert_ne!(
            meta["receipt"]["generation"],
            changed["receipt"]["generation"]
        );
        assert_eq!(
            self.verify("large", &bytes, &meta).await?["metadata"]["tag"],
            "second"
        );
        Ok(())
    }
    async fn reads(&self) -> Result<()> {
        let mut bytes = vec![18; LARGE];
        bytes[0] ^= 1;
        for replace in [false, true] {
            let target = self.bucket.object(format!("{}/large", self.route).parse()?);
            let resolver = SourceResolver {
                gcs_auth: self.bucket.auth().clone(),
                ..Default::default()
            };
            let job = DownloadJob {
                object: resolver.resolve_gcs(target.identity(), GcsSelection::Current)?,
                dest: self.dir.path().join("partial"),
                size: None,
                force: false,
                verification: Verification::None,
            };
            let cfg = FetchConfig {
                chunk_size: (256u64 << 10).try_into()?,
                concurrency: 1.try_into()?,
                checkpoint_interval: Duration::from_millis(5),
                ..Default::default()
            };
            let fetch =
                Fetcher::with_transport(self.transport.clone(), cfg, blob_beam::engine::silent());
            let state = self.dir.path().join("partial.blob-beam.state.json");
            tokio::select! {
                result=fetch.download(&job)=>{result?;return Err(eyre!("no partial download"));},
                ()=async {loop {
                    if let Some(record)=json_file(&state) && record["completed"].as_array().is_some_and(|a|!a.is_empty()) {break;}
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }}=>{}
            }
            if replace {
                bytes[0] ^= 1;
                self.put("large", &bytes, &[])?;
            }
            let r = self.command(&[
                "get",
                &self.url("large"),
                "partial",
                "--chunk-size",
                "256KiB",
            ])?;
            assert_eq!(r["chunks_resumed"].as_u64().unwrap() > 0, !replace);
            assert!(fs::read(&job.dest)? == bytes);
            fs::remove_file(job.dest)?;
        }
        let stats = self.transport.gcs_routes();
        let active = match self.route {
            "grpc-direct" => stats.direct_path_alts,
            "grpc-tls" => stats.grpc_tls,
            _ => stats.http,
        };
        assert!(active.read_bytes > 0 && active.write_bytes > 0);
        Ok(())
    }
    fn interrupted(&self, key: &str) -> Result<Vec<String>> {
        let args = [
            "put",
            "input",
            &self.url(key),
            "--state-dir",
            "state",
            "--part-size",
            "5MiB",
            "--gcs-shard-size",
            "8MiB",
            "--connections",
            if self.route == "http" { "1" } else { "2" },
            "--memory",
            "16MiB",
            "--blake3",
        ]
        .map(String::from);
        let mut child = self
            .cli(&[])
            .args(&args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        let start = Instant::now();
        loop {
            if let Some(status) = child.try_wait()? {
                return Err(eyre!("no upload checkpoint before exit {status}"));
            }
            if start.elapsed() > Duration::from_secs(40) {
                child.kill()?;
                child.wait()?;
                return Err(eyre!("upload checkpoint timeout"));
            }
            if fs::read_dir(self.dir.path().join("state"))
                .into_iter()
                .flatten()
                .flatten()
                .any(|entry| {
                    json_file(&entry.path()).is_some_and(|j| {
                        j["parts"].as_object().is_some_and(|p| !p.is_empty())
                            || j["shards"]
                                .as_array()
                                .is_some_and(|a| a.iter().any(|s| s["proof"].is_object()))
                    })
                })
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        child.kill()?;
        child.wait()?;
        Ok(args.to_vec())
    }
    async fn writes(&self) -> Result<()> {
        let bytes = vec![21; LARGE];
        fs::write(self.dir.path().join("input"), &bytes)?;
        let args = self.interrupted("resume")?;
        let out = self.cli(&[]).args(args).output()?;
        ensure!(out.status.success(), "resume failed");
        let r: Value = serde_json::from_slice(&out.stdout)?;
        assert!(r["parts_resumed"].as_u64().unwrap() > 0);
        self.verify("resume", &bytes, &r).await?;
        let url = self.url("admin/");
        if self.route != "http" {
            let rejected = self.cli(&["uploads", "list", &url]).output()?;
            assert!(
                !rejected.status.success()
                    && String::from_utf8_lossy(&rejected.stderr)
                        .contains("requires --gcs-transport http")
            );
            return Ok(());
        }
        self.interrupted("admin/journal")?;
        let GcsAuth::Bearer(auth) = self.bucket.auth() else {
            unreachable!()
        };
        let token = auth.provider().await?.unwrap().token().await?;
        let response = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()?
            .post(format!(
                "https://storage.googleapis.com/{}/http/admin/other?uploads",
                self.bucket.bucket()
            ))
            .header("authorization", token.header_value())
            .header("content-length", "0")
            .send()
            .await?;
        ensure!(response.status().is_success(), "XML initiation failed");
        let rows = || self.command(&["uploads", "ls", &url, "--state-dir", "state"]);
        let list = rows()?;
        assert_eq!(list.as_array().unwrap().len(), 2);
        for include in [false, true] {
            let mut args = vec!["uploads", "abort", &url, "--state-dir", "state"];
            if include {
                args.push("--include-journaled");
            }
            ensure!(
                self.cli(&args).output()?.status.success(),
                "XML abort failed"
            );
            let list = rows()?;
            assert_eq!(list.as_array().unwrap().len(), usize::from(!include));
            if !include {
                assert_eq!(list[0]["journaled"], true);
            }
        }
        Ok(())
    }
    async fn races(&self) -> Result<()> {
        for (name, len, method) in [
            ("small", 13, "single"),
            ("stream", 9 * MIB + 1, "resumable"),
            (
                "staged",
                LARGE,
                if self.route == "http" {
                    "composed"
                } else {
                    "sharded"
                },
            ),
        ] {
            for replace in [false, true] {
                let key = format!("race/{name}-{replace}");
                let url = self.url(&key);
                let generation = if replace {
                    fs::write(self.dir.path().join("seed"), b"seed")?;
                    cloud(&[
                        "storage",
                        "cp",
                        self.dir.path().join("seed").to_str().unwrap(),
                        &url,
                    ])
                    .await;
                    Some(
                        self.describe(&key).await?["generation"]
                            .as_str()
                            .unwrap()
                            .to_owned(),
                    )
                } else {
                    None
                };
                let barrier = Barrier::new(2);
                let attempt = |tag: u8| -> Result<(Output, Vec<u8>)> {
                    let bytes = vec![tag; len];
                    let path = format!("candidate-{tag}");
                    fs::write(self.dir.path().join(&path), &bytes)?;
                    let mut cmd = self.cli(&[
                        "put",
                        if name == "stream" { "-" } else { &path },
                        &url,
                        "--part-size",
                        "5MiB",
                        "--gcs-shard-size",
                        "8MiB",
                        "--memory",
                        "16MiB",
                    ]);
                    if let Some(g) = &generation {
                        cmd.args(["--if-generation-match", g]);
                    } else {
                        cmd.arg("--if-absent");
                    }
                    if name == "stream" {
                        cmd.args(["--single-put-max", "1MiB"]);
                        cmd.stdin(fs::File::open(self.dir.path().join(path))?);
                    }
                    barrier.wait();
                    Ok((cmd.output()?, bytes))
                };
                let mut results = std::thread::scope(|scope| {
                    let a = scope.spawn(|| attempt(31));
                    let b = scope.spawn(|| attempt(32));
                    Ok::<_, eyre::Report>([a.join().unwrap()?, b.join().unwrap()?])
                })?;
                results.sort_by_key(|(out, _)| !out.status.success());
                let [(winner, bytes), (loser, _)] = results;
                ensure!(
                    winner.status.success() && loser.status.code() == Some(1),
                    "race status mismatch"
                );
                let winner: Value = serde_json::from_slice(&winner.stdout)?;
                assert_eq!(winner["method"]["kind"], method);
                assert_eq!(
                    serde_json::from_slice::<Value>(&loser.stdout)?["status"],
                    "conflict"
                );
                let wrong = self
                    .cli(&[
                        "put",
                        "candidate-31",
                        &url,
                        "--if-generation-match",
                        "1",
                        "--part-size",
                        "5MiB",
                        "--gcs-shard-size",
                        "8MiB",
                        "--memory",
                        "16MiB",
                    ])
                    .output()?;
                assert_eq!(wrong.status.code(), Some(1));
                assert_eq!(
                    serde_json::from_slice::<Value>(&wrong.stdout)?["status"],
                    "conflict"
                );
                self.verify(&key, &bytes, &winner).await?;
            }
        }
        Ok(())
    }
}

fn json_file(path: &Path) -> Option<Value> {
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

async fn suite(route: &'static str) -> Result<()> {
    let live = Live::new(route).await?;
    let phase = |name: &str| fs::write(format!("{route}.phase"), name);
    phase("round-trips")?;
    live.round_trips().await?;
    phase("tree")?;
    live.tree()?;
    phase("skip")?;
    live.skip().await?;
    phase("reads")?;
    live.reads().await?;
    phase("writes")?;
    live.writes().await?;
    phase("races")?;
    live.races().await?;
    phase("cleanup")?;
    assert!(
        live.uploader
            .list_objects(&live.bucket, ".blob-beam-tmp/", None)
            .await?
            .is_empty()
    );
    let http = Transport::new(TransportConfig {
        gcs_transport: GcsTransportMode::Http,
        ..Default::default()
    })?;
    let admin = Uploader::with_transport(http, live.uploader.config().clone(), upload::silent());
    assert!(
        admin
            .list_gcs_uploads(&live.bucket, "", 5)
            .await?
            .is_empty()
    );
    phase("passed")?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "disposable GCE acceptance environment only"]
async fn http() -> Result<()> {
    suite("http").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "disposable GCE acceptance environment with discovery disabled"]
async fn tls() -> Result<()> {
    suite("grpc-tls").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "disposable GCE acceptance environment with DirectPath"]
async fn direct() -> Result<()> {
    suite("grpc-direct").await
}

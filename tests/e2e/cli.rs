//! CLI tests: signed-URL redaction in every output, `pull-stage` / `stage-sign` end to end, and
//! `put` against the mock S3

use std::process::{Command, Output};

use blob_beam::types::Blake3Hex;

use crate::crc64::{crc64nvme, to_header};
use crate::mock_s3::{MockS3, Op};
use crate::server::{Fault, TestServer};
use crate::stage::{DOMAIN, KEY_PAIR, RUN, fixture, staged_run};
use crate::support::{CHUNK, data};
use crate::write::{REGION, credentials};

const SECRET_QUERY: &str = "Policy=eyJTRUNSRVQifQ__&Signature=SECRETSIG-_~abc&Key-Pair-Id=K1&X-Amz-Credential=AKIA%2F20250101%2Fus-east-1&X-Amz-Security-Token=SECRETTOKEN%3D%3D";

/// Runs the binary with a clean AWS/STAGE environment
async fn run(args: Vec<String>, env: Vec<(&'static str, String)>) -> Output {
    tokio::task::spawn_blocking(move || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_blob-beam"));
        command
            .args(&args)
            .env("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
            .env("NO_COLOR", "1");
        for (name, _) in std::env::vars() {
            if name.starts_with("AWS_") && name != "AWS_SHARED_CREDENTIALS_FILE"
                || name.starts_with("STAGE_")
            {
                command.env_remove(name);
            }
        }
        for (name, value) in env {
            command.env(name, value);
        }
        command.output().unwrap()
    })
    .await
    .unwrap()
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn fast_flags() -> Vec<String> {
    [
        "--chunk-size",
        "64KiB",
        "--min-parallel-size",
        "16KiB",
        "--concurrency",
        "4",
    ]
    .map(String::from)
    .to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_query_is_sent_verbatim_and_never_printed() {
    let server = TestServer::start().await;
    let body = data(6 * CHUNK as usize + 11, 50);
    server.put("/signed/obj.bin", body.clone(), Some("\"e\""));
    server.fault(
        "/signed/obj.bin",
        Some(2 * CHUNK),
        Fault::Status {
            status: 503,
            retry_after: Some("0"),
        },
        1,
    );
    let url = server.url(&format!("/signed/obj.bin?{SECRET_QUERY}"));
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("obj.bin");

    let mut args = fast_flags();
    args.extend([
        "get".into(),
        url.clone(),
        dest.to_str().unwrap().into(),
        "--blake3".into(),
        Blake3Hex::digest(&body).to_string(),
    ]);
    let output = run(args.clone(), vec![]).await;
    let all = text(&output);
    assert!(output.status.success(), "{all}");
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert!(
        all.contains("retry 1") && all.contains("/signed/obj.bin?<redacted>"),
        "{all}"
    );
    assert!(!all.contains("SECRET"), "{all}");
    for request in server.requests() {
        assert_eq!(
            request.target,
            format!("/signed/obj.bin?{SECRET_QUERY}"),
            "query sent byte for byte"
        );
    }

    // a JSON summary and a permanent failure stay redacted too, and so does the resume state
    let mut json_args = args.clone();
    json_args.insert(0, "--json".into());
    json_args.push("--force".into());
    let output = run(json_args, vec![]).await;
    assert!(output.status.success());
    assert!(!text(&output).contains("SECRET"));
    assert!(String::from_utf8_lossy(&output.stdout).contains("\"source\": \"http://127.0.0.1"));

    server.fault(
        "/signed/obj.bin",
        Some(3 * CHUNK),
        Fault::Status {
            status: 403,
            retry_after: None,
        },
        1,
    );
    let mut failing: Vec<String> = [
        "--chunk-size",
        "64KiB",
        "--min-parallel-size",
        "16KiB",
        "--concurrency",
        "1",
    ]
    .map(String::from)
    .to_vec();
    failing.extend([
        "get".into(),
        url,
        dir.path().join("fail.bin").to_str().unwrap().into(),
    ]);
    let output = run(failing, vec![]).await;
    let all = text(&output);
    assert!(!output.status.success());
    assert!(all.contains("403") && all.contains("?<redacted>"), "{all}");
    assert!(!all.contains("SECRET"), "{all}");
    let state = std::fs::read_to_string(dir.path().join("fail.bin.blob-beam.state.json")).unwrap();
    assert!(
        !state.contains("SECRET") && state.contains("?<redacted>"),
        "{state}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pull_stage_cli_matches_pull_sh_environment() {
    let staged = staged_run().await;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let env = vec![
        ("STAGE_DOMAIN", DOMAIN.to_string()),
        ("STAGE_KEY_PAIR_ID", KEY_PAIR.to_string()),
        (
            "STAGE_PRIVATE_KEY",
            fixture("cf-test-pkcs8.pem").to_str().unwrap().to_string(),
        ),
        (
            "STAGE_SUMS_BLAKE3",
            Blake3Hex::digest(&staged.sums).to_string(),
        ),
        ("STAGE_ORIGIN", staged.server.base()),
        ("STAGE_URL_HOURS", "2".to_string()),
    ];
    let mut args = fast_flags();
    args.extend([
        "pull-stage".into(),
        RUN.into(),
        out.to_str().unwrap().into(),
    ]);
    let output = run(args, env.clone()).await;
    let all = text(&output);
    assert!(output.status.success(), "{all}");
    assert!(
        all.contains("joined: big.bin") && all.contains(&format!("run {RUN} pulled to")),
        "{all}"
    );
    assert!(!all.contains("Signature="), "{all}");
    assert_eq!(std::fs::read(out.join("big.bin")).unwrap(), staged.big);

    // `stage-sign` prints the query `pull.sh sign` would, and `--signed-query-file` takes it back
    let output = run(vec!["stage-sign".into(), RUN.into()], env.clone()).await;
    assert!(output.status.success(), "{}", text(&output));
    let query = String::from_utf8(output.stdout).unwrap();
    assert!(
        query.starts_with("Policy=")
            && query
                .trim_end()
                .ends_with(&format!("&Key-Pair-Id={KEY_PAIR}&Hash-Algorithm=SHA256"))
    );
    let query_file = dir.path().join("query.txt");
    std::fs::write(&query_file, &query).unwrap();
    let out2 = dir.path().join("out2");
    let mut args = fast_flags();
    args.extend([
        "pull-stage".into(),
        RUN.into(),
        out2.to_str().unwrap().into(),
        "--signed-query-file".into(),
        query_file.to_str().unwrap().into(),
        "--no-verify".into(),
    ]);
    let no_key_env: Vec<_> = env
        .into_iter()
        .filter(|(name, _)| *name != "STAGE_PRIVATE_KEY")
        .collect();
    let output = run(args, no_key_env).await;
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(
        std::fs::read(out2.join("a.bin")).unwrap(),
        staged.files[1].1
    );

    let output = run(
        vec!["pull-stage".into(), "../x".into(), "out".into()],
        vec![],
    )
    .await;
    assert!(!output.status.success());
    let output = run(
        vec!["pull-stage".into(), RUN.into(), "out".into()],
        vec![
            ("STAGE_URL_HOURS", "169".to_string()),
            ("STAGE_DOMAIN", DOMAIN.to_string()),
        ],
    )
    .await;
    assert!(!output.status.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unparseable_secret_arguments_are_never_echoed() {
    let dir = tempfile::tempdir().unwrap();
    // a raw space makes the source fail to parse; its query must not appear in the error
    let output = run(
        vec![
            "get".into(),
            "https://h.example/a b?Signature=SECRETSIG&X-Amz-Security-Token=SECRETTOKEN".into(),
            dir.path().join("x").to_str().unwrap().into(),
        ],
        vec![],
    )
    .await;
    let all = text(&output);
    assert!(!output.status.success());
    assert!(!all.contains("SECRET"), "{all}");

    // a signed query missing its Key-Pair-Id is refused without being printed, from a flag or
    // from the environment
    let bad_query = "Policy=SECRETPOLICY&Signature=SECRETSIG".to_string();
    for (args, env) in [
        (
            vec!["--signed-query".to_string(), bad_query.clone()],
            vec![],
        ),
        (vec![], vec![("STAGE_SIGNED_QUERY", bad_query.clone())]),
    ] {
        let mut all_args = vec![
            "pull-stage".to_string(),
            RUN.into(),
            dir.path().join("out").to_str().unwrap().into(),
            "--origin".into(),
            "http://127.0.0.1:9".into(),
        ];
        all_args.extend(args);
        let output = run(all_args, env).await;
        let all = text(&output);
        assert!(!output.status.success());
        assert!(all.contains("Key-Pair-Id"), "{all}");
        assert!(!all.contains("SECRET"), "{all}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_round_trips_with_json() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("x.bin");
    let body = data((11 << 20) + 5, 60);
    std::fs::write(&file, &body).unwrap();
    let env = vec![
        ("AWS_ACCESS_KEY_ID", "AKIDUPLOAD".to_string()),
        ("AWS_SECRET_ACCESS_KEY", "UPLOADSECRET".to_string()),
        ("AWS_SESSION_TOKEN", "UPLOADTOKEN".to_string()),
    ];
    let args: Vec<String> = [
        "--connections",
        "4",
        "-q",
        "--json",
        "put",
        file.to_str().unwrap(),
        "s3://bucket/run/x.bin",
        "--endpoint-url",
        &mock.base(),
        "--region",
        REGION,
        "--path-style",
        "--provider",
        "aws",
        "--part-size",
        "5MiB",
        "--memory",
        "20MiB",
        "--single-put-max",
        "5MiB",
        "--meta",
        "run=r1",
        "--if-absent",
    ]
    .map(String::from)
    .to_vec();

    let output = run(args.clone(), env.clone()).await;
    assert!(output.status.success(), "{}", text(&output));
    assert!(output.stderr.is_empty(), "{}", text(&output));
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let stored = mock.object("/bucket/run/x.bin").unwrap();
    assert_eq!(stored.data, body);
    assert_eq!(stored.metadata["x-amz-meta-run"], "r1");
    assert_eq!(report["status"], "uploaded");
    assert_eq!(report["confirmed_by"], "reply");
    assert_eq!(report["size"], body.len());
    assert_eq!(report["etag"], stored.etag.as_str());
    assert_eq!(report["crc64nvme"], to_header(crc64nvme(&body)));
    assert_eq!(report["version_id"], stored.version_id.as_str());
    assert_eq!(report["checksum"], "crc64nvme");
    assert_eq!(report["method"]["kind"], "multipart");
    assert_eq!(report["method"]["count"], 3);
    assert_eq!(
        report["target"],
        format!("{}/bucket/run/x.bin", mock.base())
    );
    assert_eq!(
        mock.requests_of(Op::CompleteMultipartUpload)[0].headers["if-none-match"],
        "*"
    );

    // the key now exists: a conflict, reported and a failure
    let output = run(args, env).await;
    assert!(!output.status.success());
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["status"], "conflict");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("nothing was written"), "{stderr}");
    assert!(!text(&output).contains("mock-upload-"), "{}", text(&output));
    assert_eq!(mock.open_uploads(), 0);
}

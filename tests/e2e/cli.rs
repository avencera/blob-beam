//! CLI tests: signed-URL redaction in every output, `pull-stage` / `stage-sign` end to end,
//! and `put` (with a killed run resumed) and `uploads list|abort` against the mock S3

use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, SystemTime};

use blob_beam::checksum::Crc64Nvme;
use blob_beam::types::Blake3Hex;

use crate::crc64::{crc64nvme, to_header};
use crate::mock_s3::{Fault as S3Fault, MockS3, Op};
use crate::server::{Fault, TestServer};
use crate::stage::{DOMAIN, KEY_PAIR, RUN, fixture, staged_run};
use crate::support::{CHUNK, data};
use crate::write::{REGION, credentials};

const SECRET_QUERY: &str = "Policy=eyJTRUNSRVQifQ__&Signature=SECRETSIG-_~abc&Key-Pair-Id=K1&X-Amz-Credential=AKIA%2F20250101%2Fus-east-1&X-Amz-Security-Token=SECRETTOKEN%3D%3D";

/// The binary with a clean AWS/STAGE/Google environment, and upload journals kept out of the
/// user's own state directory
fn command(args: &[String], env: &[(&'static str, String)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_blob-beam"));
    command
        .args(args)
        .env("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
        .env("NO_COLOR", "1")
        .env(
            "XDG_STATE_HOME",
            Path::new(env!("CARGO_TARGET_TMPDIR")).join("cli-state"),
        );
    for (name, _) in std::env::vars() {
        if name.starts_with("AWS_") && name != "AWS_SHARED_CREDENTIALS_FILE"
            || name.starts_with("STAGE_")
            || name.starts_with("GOOGLE_")
            || name.starts_with("CLOUDSDK_")
            || name.starts_with("GCE_")
            || name == "NO_GCE_CHECK"
        {
            command.env_remove(name);
        }
    }
    for (name, value) in env {
        command.env(name, value);
    }
    command
}

/// Runs the binary to completion
async fn run(args: Vec<String>, env: Vec<(&'static str, String)>) -> Output {
    tokio::task::spawn_blocking(move || command(&args, &env).output().unwrap())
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
async fn pull_stage_cli_reads_stage_environment() {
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

    // `stage-sign` prints the signed query, and `--signed-query-file` takes it back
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
    // a raw space in the query (and an invalid port) both fail during URL parsing before any
    // network call; the query must not appear in either error
    for bad_url in [
        "https://h.invalid/a?Signature=SECRET SIG&X-Amz-Security-Token=SECRETTOKEN",
        "https://h.invalid:99999/a?Signature=SECRETSIG&X-Amz-Security-Token=SECRETTOKEN",
    ] {
        let output = run(
            vec![
                "get".into(),
                bad_url.into(),
                dir.path().join("x").to_str().unwrap().into(),
            ],
            vec![],
        )
        .await;
        let all = text(&output);
        assert!(!output.status.success());
        assert!(!all.contains("SECRET"), "{all}");
    }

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

fn upload_env() -> Vec<(&'static str, String)> {
    vec![
        ("AWS_ACCESS_KEY_ID", "AKIDUPLOAD".to_string()),
        ("AWS_SECRET_ACCESS_KEY", "UPLOADSECRET".to_string()),
        ("AWS_SESSION_TOKEN", "UPLOADTOKEN".to_string()),
    ]
}

/// The mock S3 endpoint flags, with journals in `state`
fn s3_flags(mock: &MockS3, state: &Path) -> Vec<String> {
    [
        "--endpoint-url",
        &mock.base(),
        "--region",
        REGION,
        "--path-style",
        "--state-dir",
        state.to_str().unwrap(),
    ]
    .map(String::from)
    .to_vec()
}

/// `put FILE s3://bucket/KEY` in 5 MiB parts, two at a time
fn put_args(mock: &MockS3, state: &Path, file: &Path, key: &str) -> Vec<String> {
    let mut args: Vec<String> = [
        "--connections",
        "2",
        "put",
        file.to_str().unwrap(),
        &format!("s3://bucket/{key}"),
        "--provider",
        "aws",
        "--part-size",
        "5MiB",
        "--memory",
        "10MiB",
        "--single-put-max",
        "1MiB",
    ]
    .map(String::from)
    .to_vec();
    args.extend(s3_flags(mock, state));
    args
}

/// The most acknowledged parts any journal in `state` holds
fn journaled_parts(state: &Path) -> usize {
    journals(state)
        .iter()
        .map(|journal| journal["stage"]["parts"].as_array().map_or(0, Vec::len))
        .max()
        .unwrap_or(0)
}

/// Journals in `state`, parsed
fn journals(state: &Path) -> Vec<serde_json::Value> {
    let Ok(entries) = std::fs::read_dir(state) else {
        return Vec::new();
    };
    entries
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .filter_map(|path| serde_json::from_slice(&std::fs::read(path).ok()?).ok())
        .collect()
}

/// Whether every part in `held` (whose replies are held back) has reached the mock
fn held_arrived(mock: &MockS3, held: &[u16]) -> bool {
    let seen = mock.part_requests_since(0);
    held.iter().all(|part| seen.contains_key(part))
}

/// Starts `put`, waits until `until` holds, then kills it
async fn put_killed(mock: &MockS3, state: &Path, file: &Path, key: &str, until: impl Fn() -> bool) {
    let mut child = command(&put_args(mock, state, file, key), &upload_env())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while !until() {
        assert!(child.try_wait().unwrap().is_none(), "put exited early");
        assert!(std::time::Instant::now() < deadline, "put never got there");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    child.kill().unwrap();
    child.wait().unwrap();
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_put_resumes_with_only_the_missing_parts() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let file = dir.path().join("k.bin");
    let body = data((20 << 20) + 9, 61);
    std::fs::write(&file, &body).unwrap();
    // parts 3 and 4 are stored but never answered
    for part in 3..=4 {
        mock.fault(
            Op::UploadPart,
            Some(part),
            S3Fault::DelayResponse(Duration::from_secs(120)),
            1,
        );
    }
    put_killed(&mock, &state, &file, "run/k.bin", || {
        journaled_parts(&state) >= 2 && held_arrived(&mock, &[3, 4])
    })
    .await;

    let mark = mock.mark();
    let mut args = put_args(&mock, &state, &file, "run/k.bin");
    args.insert(0, "--json".into());
    let output = run(args, upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(mock.object("/bucket/run/k.bin").unwrap().data, body);
    assert_eq!(
        mock.part_requests_since(mark),
        [(3, 1), (4, 1), (5, 1)].into()
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["parts_resumed"], 2);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("resuming"), "{stderr}");
    assert!(!text(&output).contains("mock-upload-"), "{}", text(&output));
    assert_eq!(mock.open_uploads(), 0);
    assert!(std::fs::read_dir(&state).unwrap().next().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_blake3_prints_the_objects_blake3() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let file = dir.path().join("b.bin");
    let body = data((17 << 20) + 3, 62);
    std::fs::write(&file, &body).unwrap();
    let expected = blake3::hash(&body).to_hex().to_string();

    let mut args = put_args(&mock, &state, &file, "b.bin");
    args.push("--blake3".into());
    let output = run(args.clone(), upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    assert!(
        stdout(&output).contains(&format!("BLAKE3 {expected}")),
        "{}",
        stdout(&output)
    );
    // 8 MiB power-of-two parts, not the 5 MiB asked for
    assert!(stdout(&output).contains("3 parts"), "{}", stdout(&output));

    args.insert(0, "--json".into());
    let output = run(args, upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["blake3"], expected.as_str());
    assert_eq!(report["method"]["part_size"], 8 << 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uploads_list_and_abort_stay_inside_their_scope() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let two_days_ago = SystemTime::now() - Duration::from_secs(2 * 86_400);
    let old = mock.open_upload("/bucket/dir/old", two_days_ago);
    mock.open_upload("/bucket/dir/sub/old", two_days_ago);
    let recent = mock.open_upload("/bucket/dir/recent", SystemTime::now());
    let outside = mock.open_upload("/bucket/other/old", two_days_ago);
    // a killed put leaves an upload its journal will resume
    let file = dir.path().join("j.bin");
    let body = data((10 << 20) + 1, 63);
    std::fs::write(&file, &body).unwrap();
    mock.fault(
        Op::UploadPart,
        Some(2),
        S3Fault::DelayResponse(Duration::from_secs(120)),
        1,
    );
    put_killed(&mock, &state, &file, "dir/journaled", || {
        journaled_parts(&state) >= 1 && held_arrived(&mock, &[2])
    })
    .await;
    let journaled = mock.uploads_of("/bucket/dir/journaled");
    assert_eq!(journaled.len(), 1);

    let uploads = |action: &str, prefix: &str, extra: &[&str]| {
        let mut args: Vec<String> = vec!["uploads".into(), action.into(), prefix.into()];
        args.extend(extra.iter().map(|arg| (*arg).to_string()));
        args.extend(s3_flags(&mock, &state));
        run(args, upload_env())
    };

    let output = uploads("list", "s3://bucket/dir/", &[]).await;
    assert!(output.status.success(), "{}", text(&output));
    let listed = stdout(&output);
    for key in ["dir/old", "dir/sub/old", "dir/recent", "dir/journaled"] {
        assert!(listed.contains(key), "{key}: {listed}");
    }
    assert!(!listed.contains("other/old"), "{listed}");
    assert!(!listed.contains("mock-upload-"), "{listed}");
    assert!(
        listed
            .lines()
            .any(|line| line.ends_with("dir/journaled  (journaled here)")),
        "{listed}"
    );
    assert!(listed.contains("4 open multipart uploads"), "{listed}");

    let output = uploads("list", "s3://bucket/dir/", &["--show-ids", "--json"]).await;
    let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let ids: Vec<&str> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["upload"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&old.as_str()), "{rows}");
    assert_eq!(
        rows.as_array()
            .unwrap()
            .iter()
            .filter(|row| row["journaled"] == true)
            .count(),
        1
    );

    // never across a whole bucket by age alone
    let output = uploads("abort", "s3://bucket/", &["--older-than", "1d"]).await;
    assert!(!output.status.success());
    assert!(text(&output).contains("needs --key"), "{}", text(&output));
    let output = uploads("abort", "s3://bucket/dir/", &["--key", "other/old"]).await;
    assert!(!output.status.success());
    assert_eq!(mock.open_uploads(), 5);

    let output = uploads("abort", "s3://bucket/dir/", &["--older-than", "1d"]).await;
    assert!(output.status.success(), "{}", text(&output));
    assert!(stdout(&output).contains("2 aborted"), "{}", stdout(&output));
    assert!(mock.uploads_of("/bucket/dir/old").is_empty());
    assert!(mock.uploads_of("/bucket/dir/sub/old").is_empty());
    assert_eq!(mock.uploads_of("/bucket/dir/recent"), [recent]);
    assert_eq!(mock.uploads_of("/bucket/other/old"), [outside]);

    // the journaled upload is kept unless asked for
    let output = uploads("abort", "s3://bucket/dir/", &[]).await;
    assert!(output.status.success(), "{}", text(&output));
    assert!(
        stdout(&output).contains("1 aborted, 0 already gone, 1 journaled and kept"),
        "{}",
        stdout(&output)
    );
    assert!(mock.uploads_of("/bucket/dir/recent").is_empty());
    assert_eq!(mock.uploads_of("/bucket/dir/journaled"), journaled);
    let output = uploads(
        "abort",
        "s3://bucket/dir/",
        &["--key", "dir/journaled", "--include-journaled"],
    )
    .await;
    assert!(output.status.success(), "{}", text(&output));
    assert!(mock.uploads_of("/bucket/dir/journaled").is_empty());
    assert!(!text(&output).contains("mock-upload-"), "{}", text(&output));

    // the next put finds its upload gone and starts over
    let output = run(
        put_args(&mock, &state, &file, "dir/journaled"),
        upload_env(),
    )
    .await;
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(mock.object("/bucket/dir/journaled").unwrap().data, body);
    assert_eq!(mock.uploads_of("/bucket/other/old").len(), 1);

    // a put killed while its Create was in flight has no upload ID journaled yet, so every
    // upload of its key may be its own and is kept
    mock.fault(
        Op::CreateMultipartUpload,
        None,
        S3Fault::DelayResponse(Duration::from_secs(120)),
        1,
    );
    let creates = mock.requests_of(Op::CreateMultipartUpload).len();
    put_killed(&mock, &state, &file, "dir/creating", || {
        mock.requests_of(Op::CreateMultipartUpload).len() > creates
            && journals(&state)
                .iter()
                .any(|journal| journal["stage"]["state"] == "creating")
    })
    .await;
    assert_eq!(mock.uploads_of("/bucket/dir/creating").len(), 1);
    let output = uploads("abort", "s3://bucket/dir/", &[]).await;
    assert!(output.status.success(), "{}", text(&output));
    assert!(
        stdout(&output).contains("0 aborted, 0 already gone, 1 journaled and kept"),
        "{}",
        stdout(&output)
    );
    assert_eq!(mock.uploads_of("/bucket/dir/creating").len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_tree_uploads_skips_by_size_honors_if_absent_and_refuses_symlinks() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let tree = dir.path().join("tree");
    std::fs::create_dir_all(tree.join("nested")).unwrap();

    let big_body = data((9 << 20) + 17, 70);
    let small_a = data(4096, 71);
    let small_b = data(1234, 72);
    std::fs::write(tree.join("big.bin"), &big_body).unwrap();
    std::fs::write(tree.join("a.txt"), &small_a).unwrap();
    std::fs::write(tree.join("nested/b.txt"), &small_b).unwrap();

    // first run: upload the whole tree with --blake3 --json
    let base_args = |extra: &[&str]| {
        let mut args: Vec<String> = [
            "--connections",
            "4",
            "-q",
            "--json",
            "put-tree",
            tree.to_str().unwrap(),
            "s3://bucket/tree/",
            "--provider",
            "aws",
            "--part-size",
            "5MiB",
            "--memory",
            "24MiB",
            "--single-put-max",
            "1MiB",
            "--max-open-uploads",
            "4",
            "--small-streams",
            "8",
            "--hash-ahead",
            "16MiB",
        ]
        .map(String::from)
        .to_vec();
        args.extend(extra.iter().map(|s| (*s).to_string()));
        args.extend(s3_flags(&mock, &state));
        args
    };

    let output = run(base_args(&["--blake3"]), upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["skipped"], 0);
    assert_eq!(report["objects"].as_array().unwrap().len(), 3);

    assert_eq!(mock.object("/bucket/tree/big.bin").unwrap().data, big_body);
    assert_eq!(mock.object("/bucket/tree/a.txt").unwrap().data, small_a);
    assert_eq!(
        mock.object("/bucket/tree/nested/b.txt").unwrap().data,
        small_b
    );

    let expected_hashes = [
        ("a.txt", blake3::hash(&small_a).to_hex().to_string()),
        ("big.bin", blake3::hash(&big_body).to_hex().to_string()),
        ("nested/b.txt", blake3::hash(&small_b).to_hex().to_string()),
    ];
    for (i, (_, hash)) in expected_hashes.iter().enumerate() {
        assert_eq!(report["objects"][i]["blake3"], hash.as_str());
    }

    // --skip-existing size: modify a.txt to a new size and add c.txt; big.bin and nested/b.txt
    // match size and are skipped with ONE ListObjectsV2 and ZERO HeadObject calls
    let small_a_v2 = data(5000, 73);
    let small_c = data(777, 74);
    std::fs::write(tree.join("a.txt"), &small_a_v2).unwrap();
    std::fs::write(tree.join("c.txt"), &small_c).unwrap();
    let mark = mock.mark();
    let output = run(base_args(&["--skip-existing", "size"]), upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["skipped"], 2);
    assert_eq!(report["objects"].as_array().unwrap().len(), 2);
    assert_eq!(mock.object("/bucket/tree/a.txt").unwrap().data, small_a_v2);
    assert_eq!(mock.object("/bucket/tree/c.txt").unwrap().data, small_c);
    let since = &mock.requests()[mark..];
    assert_eq!(
        since
            .iter()
            .filter(|r| r.op == Some(Op::ListObjectsV2))
            .count(),
        1
    );
    assert_eq!(
        since
            .iter()
            .filter(|r| r.op == Some(Op::HeadObject))
            .count(),
        0,
        "--skip-existing size must not send per-file HEAD"
    );

    // --if-absent when keys exist reports conflicts and exits non-zero
    let output = run(base_args(&["--if-absent"]), upload_env()).await;
    assert!(!output.status.success());
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        report["objects"]
            .as_array()
            .unwrap()
            .iter()
            .all(|o| o["status"] == "conflict")
    );

    // --blake3-meta exercises hash-ahead from the CLI and attaches x-amz-meta-blake3
    let output = run(base_args(&["--blake3-meta"]), upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(
        mock.object("/bucket/tree/big.bin").unwrap().metadata["x-amz-meta-blake3"],
        blake3::hash(&big_body).to_hex().as_str()
    );
    assert_eq!(
        mock.object("/bucket/tree/c.txt").unwrap().metadata["x-amz-meta-blake3"],
        blake3::hash(&small_c).to_hex().as_str()
    );

    // refuses symlinks under DIR before sending any request
    let link = tree.join("escape");
    std::os::unix::fs::symlink(tree.join("a.txt"), &link).unwrap();
    let mark = mock.mark();
    let output = run(base_args(&[]), upload_env()).await;
    assert!(!output.status.success());
    assert!(text(&output).contains("symlink"), "{}", text(&output));
    assert_eq!(mock.requests().len(), mark);
    std::fs::remove_file(&link).unwrap();

    // refuses non-UTF-8 filenames before sending any request (APFS rejects creating them with
    // EILSEQ, so only assert when the filesystem allows non-UTF-8 names)
    let bad_name = tree.join(OsString::from_vec(vec![b'b', 0xff, b'd']));
    match std::fs::write(&bad_name, b"x") {
        Ok(()) => {
            let mark = mock.mark();
            let output = run(base_args(&[]), upload_env()).await;
            assert!(!output.status.success());
            assert!(text(&output).contains("UTF-8"), "{}", text(&output));
            assert_eq!(mock.requests().len(), mark);
        }
        Err(err) if err.raw_os_error() == Some(libc::EILSEQ) => {}
        Err(err) => panic!("unexpected error creating non-UTF-8 test file: {err}"),
    }
}

/// How long a `put -` run may take before it is killed and the test fails
const STDIN_DEADLINE: Duration = Duration::from_secs(60);

/// Runs the binary with `stdin` piped in, then closed (or, with `keep_open`, held open until
/// the binary exits); kills it and fails the test if it outlives [`STDIN_DEADLINE`]
async fn run_with_stdin(
    args: Vec<String>,
    env: Vec<(&'static str, String)>,
    stdin: Vec<u8>,
    keep_open: bool,
) -> Output {
    tokio::task::spawn_blocking(move || {
        use std::io::Write;
        use std::sync::mpsc;

        let mut child = command(&args, &env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let pid = libc::pid_t::try_from(child.id()).unwrap();
        let mut pipe = child.stdin.take().unwrap();
        let (exited, wait_exit) = mpsc::channel::<()>();
        let feeder = std::thread::spawn(move || {
            // the binary may refuse its arguments before reading, closing the pipe early
            let _ = pipe.write_all(&stdin);
            if keep_open {
                let _ = wait_exit.recv();
            }
        });
        let (done, wait_done) = mpsc::channel::<()>();
        let watchdog = std::thread::spawn(move || {
            let late = wait_done.recv_timeout(STDIN_DEADLINE).is_err();
            if late {
                // SAFETY: kill only sends a signal to the child this test spawned
                unsafe { libc::kill(pid, libc::SIGKILL) };
            }
            late
        });
        let output = child.wait_with_output().unwrap();
        let _ = done.send(());
        let _ = exited.send(());
        feeder.join().unwrap();
        assert!(
            !watchdog.join().unwrap(),
            "put - was still running after {STDIN_DEADLINE:?}: {}",
            text(&output)
        );
        output
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_stdin_streams_with_json() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    // more than two 5 MiB parts, so a multipart upload with an uneven last part
    let body = data((11 << 20) + 5, 61);
    let mut args = put_args(&mock, &state, Path::new("-"), "piped");
    args.extend(
        [
            "-q",
            "--json",
            "--size-hint",
            "12MiB",
            "--blake3",
            "--meta",
            "run=r2",
            "--if-absent",
        ]
        .map(String::from),
    );
    // BLAKE3 parts are a power of two: 8 MiB within the 16 MiB budget
    let memory = args.iter().position(|arg| arg == "--memory").unwrap();
    args[memory + 1] = "16MiB".into();
    let output = run_with_stdin(args.clone(), upload_env(), body.clone(), false).await;
    assert!(output.status.success(), "{}", text(&output));
    assert!(output.stderr.is_empty(), "{}", text(&output));
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let stored = mock.object("/bucket/piped").unwrap();
    assert_eq!(stored.data, body);
    assert_eq!(stored.metadata["x-amz-meta-run"], "r2");
    assert_eq!(report["status"], "uploaded");
    assert_eq!(report["source"], serde_json::Value::Null);
    assert_eq!(report["size"], body.len());
    assert_eq!(report["etag"], stored.etag.as_str());
    assert_eq!(report["crc64nvme"], to_header(crc64nvme(&body)));
    assert_eq!(report["method"]["kind"], "multipart");
    assert_eq!(report["method"]["count"], 2);
    assert_eq!(report["method"]["part_size"], 8 << 20);
    let blake3: Blake3Hex = report["blake3"].as_str().unwrap().parse().unwrap();
    assert_eq!(blake3.as_bytes(), blake3::hash(&body).as_bytes());
    assert_eq!(
        mock.requests_of(Op::CompleteMultipartUpload)[0].headers["if-none-match"],
        "*"
    );

    // a short stream is one PUT; nothing is journaled for either
    let mut args = put_args(&mock, &state, Path::new("-"), "short");
    args.extend(["-q", "--json"].map(String::from));
    let output = run_with_stdin(args, upload_env(), b"hello from stdin".to_vec(), false).await;
    assert!(output.status.success(), "{}", text(&output));
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["method"]["kind"], "single");
    assert_eq!(
        mock.object("/bucket/short").unwrap().data,
        &b"hello from stdin"[..]
    );
    assert!(journals(&state).is_empty(), "a stream keeps no journal");
    assert_eq!(mock.open_uploads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_stdin_refuses_what_a_stream_cannot_do() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let file = dir.path().join("x.bin");
    std::fs::write(&file, b"x").unwrap();

    let mut args = put_args(&mock, &state, Path::new("-"), "meta");
    args.push("--blake3-meta".into());
    let output = run_with_stdin(args, upload_env(), b"bytes".to_vec(), false).await;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("--blake3-meta needs the BLAKE3"),
        "{stderr}"
    );

    let mut args = put_args(&mock, &state, &file, "hinted");
    args.extend(["--size-hint", "1GiB"].map(String::from));
    let output = run(args, upload_env()).await;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--size-hint is for `put -`"), "{stderr}");
    assert!(mock.requests().is_empty(), "nothing was sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_stdin_fails_at_once_when_the_upload_fails_while_stdin_stays_open() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    mock.fault(
        Op::UploadPart,
        None,
        S3Fault::Reply {
            status: 403,
            headers: Vec::new(),
            body: "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>".into(),
        },
        10,
    );
    // one part and a byte, so part 1 goes out; then stdin goes quiet without closing
    let body = data((5 << 20) + 1, 62);
    let args = put_args(&mock, &state, Path::new("-"), "quiet");
    let output = run_with_stdin(args, upload_env(), body, true).await;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("AccessDenied"), "{stderr}");
    assert!(!stderr.contains("mock-upload-"), "{stderr}");
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert_eq!(mock.open_uploads(), 0);
    assert!(mock.object("/bucket/quiet").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_and_put_tree_skip_objects_already_stored() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let file = dir.path().join("s.bin");
    let body = data((12 << 20) + 3, 80);
    std::fs::write(&file, &body).unwrap();

    // put: the first run finds nothing and uploads, the second compares and skips
    let mut args = put_args(&mock, &state, &file, "s.bin");
    args.extend(["--skip-existing", "checksum"].map(String::from));
    let output = run(args.clone(), upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    assert!(
        stdout(&output).starts_with("uploaded: "),
        "{}",
        text(&output)
    );
    let output = run(args.clone(), upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    let crc = Crc64Nvme::from_u64(crc64nvme(&body));
    assert!(
        stdout(&output).starts_with("already stored: ")
            && stdout(&output).contains(&format!("CRC64NVME {crc}")),
        "{}",
        text(&output)
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("comparing "),
        "{}",
        text(&output)
    );
    let mut json = args.clone();
    json.insert(0, "--json".into());
    let output = run(json, upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["status"], "skipped");
    assert_eq!(report["sent_bytes"], 0);
    assert_eq!(mock.requests_of(Op::HeadObject).len(), 3);
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 1);
    for condition in [&["--if-absent"][..], &["--if-match", "abc"]] {
        let mut refused = args.clone();
        refused.extend(condition.iter().map(|arg| (*arg).to_string()));
        let output = run(refused, upload_env()).await;
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("cannot be used with"),
            "{}",
            text(&output)
        );
    }

    // put-tree: a file rewritten with the same size is compared and replaced, the rest skipped
    let tree = dir.path().join("tree");
    std::fs::create_dir_all(tree.join("nested")).unwrap();
    let big = data((9 << 20) + 17, 81);
    std::fs::write(tree.join("big.bin"), &big).unwrap();
    std::fs::write(tree.join("a.txt"), data(4096, 82)).unwrap();
    std::fs::write(tree.join("nested/b.txt"), data(1234, 83)).unwrap();
    let tree_args = |extra: &[&str]| {
        let mut args: Vec<String> = [
            "-q",
            "put-tree",
            tree.to_str().unwrap(),
            "s3://bucket/tree/",
            "--provider",
            "aws",
            "--part-size",
            "5MiB",
            "--memory",
            "24MiB",
            "--single-put-max",
            "1MiB",
        ]
        .map(String::from)
        .to_vec();
        args.extend(extra.iter().map(|arg| (*arg).to_string()));
        args.extend(s3_flags(&mock, &state));
        args
    };
    let output = run(tree_args(&["--skip-existing", "checksum"]), upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    let a_v2 = data(4096, 84);
    std::fs::write(tree.join("a.txt"), &a_v2).unwrap();
    let mark = mock.mark();
    let output = run(tree_args(&["--skip-existing", "checksum"]), upload_env()).await;
    assert!(output.status.success(), "{}", text(&output));
    let out = stdout(&output);
    assert!(out.contains("uploaded: ") && out.contains("a.txt"), "{out}");
    assert!(
        out.contains("already stored: ") && out.contains("big.bin"),
        "{out}"
    );
    assert!(out.contains("3 files (2 already stored)"), "{out}");
    assert_eq!(mock.object("/bucket/tree/a.txt").unwrap().data, a_v2);
    let ops: Vec<Op> = mock.requests()[mark..]
        .iter()
        .filter_map(|request| request.op)
        .collect();
    assert_eq!(ops.iter().filter(|op| **op == Op::HeadObject).count(), 3);
    assert_eq!(ops.iter().filter(|op| **op == Op::PutObject).count(), 1);
    assert!(!ops.contains(&Op::CreateMultipartUpload), "{ops:?}");

    let output = run(
        tree_args(&["--skip-existing", "checksum", "--if-absent"]),
        upload_env(),
    )
    .await;
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("pick one"),
        "{}",
        text(&output)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn google_credentials_are_looked_for_only_for_gs_sources_and_never_printed() {
    let server = TestServer::start().await;
    server.put("/plain/x.bin", data(1000, 7), None);
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let get = |source: String, out: &str, extra: &[&str]| {
        let mut args = vec![
            "get".to_string(),
            source,
            dir.path().join(out).display().to_string(),
            "--max-retries".to_string(),
            "0".to_string(),
        ];
        args.extend(extra.iter().map(|arg| (*arg).to_string()));
        args
    };
    let env = |credentials: &str| {
        vec![
            ("HOME", home.display().to_string()),
            ("GOOGLE_APPLICATION_CREDENTIALS", credentials.to_string()),
        ]
    };

    // a broken Google setup never touches a download that is not gs://
    let output = run(
        get(server.url("/plain/x.bin"), "x.bin", &[]),
        env("/nonexistent/key.json"),
    )
    .await;
    assert!(output.status.success(), "{}", text(&output));
    assert!(!text(&output).contains("gs://"), "{}", text(&output));

    // for gs:// a named credentials file that is missing fails before any request
    let output = run(
        get("gs://bucket/obj".into(), "obj", &[]),
        env("/nonexistent/key.json"),
    )
    .await;
    assert!(!output.status.success());
    let shown = text(&output);
    assert!(
        shown.contains("GOOGLE_APPLICATION_CREDENTIALS") && shown.contains("/nonexistent/key.json"),
        "{shown}"
    );

    // a service account key is reported by email and path, and its token endpoint is tried
    // before anything is sent to GCS (nothing listens on port 1)
    let pem = std::fs::read_to_string(fixture("cf-test-pkcs8.pem")).unwrap();
    let key = dir.path().join("sa.json");
    std::fs::write(
        &key,
        serde_json::json!({
            "type": "service_account",
            "private_key": pem,
            "client_email": "sa@p.iam.gserviceaccount.com",
            "token_uri": "https://127.0.0.1:1/token",
        })
        .to_string(),
    )
    .unwrap();
    let key_path = key.display().to_string();
    let output = run(get("gs://bucket/obj".into(), "obj", &[]), env(&key_path)).await;
    assert!(!output.status.success());
    let shown = text(&output);
    assert!(
        shown.contains(&format!(
            "gs:// credentials: service account sa@p.iam.gserviceaccount.com from {key_path} (GOOGLE_APPLICATION_CREDENTIALS)"
        )),
        "{shown}"
    );
    assert!(
        shown.contains("token request to https://127.0.0.1:1/token failed"),
        "{shown}"
    );
    let key_body = pem.lines().nth(1).unwrap();
    assert!(
        !shown.contains("PRIVATE KEY") && !shown.contains(key_body),
        "{shown}"
    );
    let output = run(
        get("gs://bucket/obj".into(), "obj", &["--quiet"]),
        env(&key_path),
    )
    .await;
    assert!(!text(&output).contains("gs:// credentials"));

    // a token that cannot be a header value is refused without being echoed
    let output = run(
        get(
            "gs://bucket/obj".into(),
            "obj",
            &["--bearer-token", "ya29.SECRET with spaces"],
        ),
        env(&key_path),
    )
    .await;
    assert!(!output.status.success());
    let shown = text(&output);
    assert!(shown.contains("--bearer-token"), "{shown}");
    assert!(!shown.contains("SECRET"), "{shown}");
}

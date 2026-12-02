//! `pull-stage` tests: CloudFront signing, `BLAKE3SUMS` + `ASSEMBLE` round trips and refusals

use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use blob_beam::cloudfront::{CloudFrontSigner, KeyPairId};
use blob_beam::stage::{PullStage, default_options, pull_stage, run_resource};
use blob_beam::types::Blake3Hex;
use ring::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};

use crate::server::{AuthCheck, TestServer};
use crate::support::{CHUNK, config, data, fetcher};

pub const DOMAIN: &str = "d111111abcdef8.cloudfront.net";
pub const KEY_PAIR: &str = "K2JCJMDEHXQW5F";
pub const RUN: &str = "run-1";

pub fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

pub fn signer(file: &str) -> CloudFrontSigner {
    CloudFrontSigner::from_pem_file(&fixture(file), KEY_PAIR.parse::<KeyPairId>().unwrap()).unwrap()
}

fn cf_decode(value: &str) -> Vec<u8> {
    let standard: String = value
        .chars()
        .map(|ch| match ch {
            '-' => '+',
            '_' => '=',
            '~' => '/',
            other => other,
        })
        .collect();
    STANDARD.decode(standard).unwrap()
}

/// A CloudFront stand-in: only requests whose query carries a valid signature over a policy for
/// this run pass
pub fn cloudfront_check(public_key: Vec<u8>) -> AuthCheck {
    Arc::new(move |request| {
        let Some((_, query)) = request.target.split_once('?') else {
            return false;
        };
        let params: std::collections::HashMap<&str, &str> = query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .collect();
        let (Some(policy), Some(signature)) = (params.get("Policy"), params.get("Signature"))
        else {
            return false;
        };
        if params.get("Key-Pair-Id") != Some(&KEY_PAIR)
            || params.get("Hash-Algorithm") != Some(&"SHA256")
        {
            return false;
        }
        let policy = cf_decode(policy);
        let resource = format!("\"Resource\":\"https://{DOMAIN}/staging/{RUN}/*\"");
        if !String::from_utf8_lossy(&policy).contains(&resource) {
            return false;
        }
        UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, &public_key)
            .verify(&policy, &cf_decode(signature))
            .is_ok()
    })
}

pub struct StagedRun {
    pub server: TestServer,
    pub files: Vec<(String, Vec<u8>)>,
    pub big: Vec<u8>,
    pub sums: Vec<u8>,
}

/// Stages `a.bin`, `sub/b.bin` and `big.bin` split in two parts, sealed with `ASSEMBLE` and
/// `BLAKE3SUMS`
pub async fn staged_run() -> StagedRun {
    let server = TestServer::start().await;
    let big = data(3 * CHUNK as usize + 77, 30);
    let (part0, part1) = big.split_at(2 * CHUNK as usize);
    let assemble = format!("{}  big.bin  2\n", Blake3Hex::digest(&big));
    let files: Vec<(String, Vec<u8>)> = vec![
        ("ASSEMBLE".into(), assemble.into_bytes()),
        ("a.bin".into(), data(3 * CHUNK as usize + 5, 31)),
        ("big.bin.part-0000".into(), part0.to_vec()),
        ("big.bin.part-0001".into(), part1.to_vec()),
        ("sub/b.bin".into(), data(900, 32)),
    ];
    let sums: String = files
        .iter()
        .map(|(name, body)| format!("{}  {name}\n", Blake3Hex::digest(body)))
        .collect();
    for (name, body) in &files {
        server.put(
            &format!("/staging/{RUN}/{name}"),
            body.clone(),
            Some("\"e\""),
        );
    }
    server.put(
        &format!("/staging/{RUN}/BLAKE3SUMS"),
        sums.clone(),
        Some("\"s\""),
    );
    server.state.lock().unwrap().auth_check = Some(cloudfront_check(
        signer("cf-test-pkcs1.pem").public_key_der().to_vec(),
    ));
    StagedRun {
        server,
        files,
        big,
        sums: sums.into_bytes(),
    }
}

pub fn stage_config(server: &TestServer, sums: Option<Blake3Hex>, key_file: &str) -> PullStage {
    let resource = run_resource(
        &DOMAIN.parse().unwrap(),
        &"staging/".parse().unwrap(),
        &RUN.parse().unwrap(),
    );
    PullStage {
        origin: server.base(),
        prefix: "staging/".parse().unwrap(),
        run: RUN.parse().unwrap(),
        query: signer(key_file).sign_for_hours(&resource, 6).unwrap(),
        sums_blake3: sums,
        verify: true,
        options: default_options(),
    }
}

#[test]
fn signing_matches_openssl_golden_output_for_both_key_formats() {
    let golden = std::fs::read_to_string(fixture("cf-golden-query.txt")).unwrap();
    let resource = format!("https://{DOMAIN}/staging/{RUN}/*");
    for key in ["cf-test-pkcs8.pem", "cf-test-pkcs1.pem"] {
        let query = signer(key).sign_query(&resource, 1_767_225_600).unwrap();
        assert_eq!(query.expose(), golden.trim(), "{key}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pull_stage_round_trip_joins_parts_and_reruns_cleanly() {
    let staged = staged_run().await;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("pulled");
    let (fetcher, _) = fetcher(config());
    let stage = stage_config(
        &staged.server,
        Some(Blake3Hex::digest(&staged.sums)),
        "cf-test-pkcs8.pem",
    );

    let report = pull_stage(&fetcher, &stage, &out).await.unwrap();
    assert_eq!(std::fs::read(out.join("a.bin")).unwrap(), staged.files[1].1);
    assert_eq!(
        std::fs::read(out.join("sub/b.bin")).unwrap(),
        staged.files[4].1
    );
    assert_eq!(std::fs::read(out.join("big.bin")).unwrap(), staged.big);
    assert_eq!(std::fs::read(out.join("BLAKE3SUMS")).unwrap(), staged.sums);
    assert!(!out.join("big.bin.part-0000").exists() && !out.join("big.bin.part-0001").exists());
    assert!(!out.join("big.bin.blob-beam.partial").exists());
    assert_eq!(report.joined.len(), 1);
    let requests = staged.server.requests();
    assert!(
        requests
            .iter()
            .all(|req| req.target.contains("&Hash-Algorithm=SHA256"))
    );

    // a rerun verifies what is there and fetches no object again, parts included
    staged.server.clear_log();
    let rerun = pull_stage(&fetcher, &stage, &out).await.unwrap();
    assert_eq!(rerun.fetched_bytes(), 0);
    let fetched: Vec<String> = staged
        .server
        .requests()
        .into_iter()
        .map(|req| req.path().to_string())
        .collect();
    assert!(
        fetched.iter().all(|path| !path.contains(".part-")),
        "{fetched:?}"
    );
    assert_eq!(rerun.skipped_parts.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_signature_key_is_refused() {
    let staged = staged_run().await;
    // a different key's signature fails the CloudFront stand-in
    let other = tempfile::tempdir().unwrap();
    let key = fixture("cf-test-other-pkcs8.pem");
    let resource = run_resource(
        &DOMAIN.parse().unwrap(),
        &"staging/".parse().unwrap(),
        &RUN.parse().unwrap(),
    );
    let mut stage = stage_config(&staged.server, None, "cf-test-pkcs8.pem");
    stage.query = CloudFrontSigner::from_pem_file(&key, KEY_PAIR.parse().unwrap())
        .unwrap()
        .sign_for_hours(&resource, 1)
        .unwrap();
    let (fetcher, _) = fetcher(config());
    let err = pull_stage(&fetcher, &stage, &other.path().join("out"))
        .await
        .unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("not sealed yet") && message.contains("403"),
        "{message}"
    );
    assert!(!message.contains("Signature="), "{message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sums_digest_mismatch_is_refused() {
    let staged = staged_run().await;
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    let stage = stage_config(
        &staged.server,
        Some(Blake3Hex::digest(b"something else")),
        "cf-test-pkcs1.pem",
    );
    let err = pull_stage(&fetcher, &stage, &dir.path().join("out"))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("does not match STAGE_SUMS_BLAKE3"),
        "{err:#}"
    );
    assert!(!dir.path().join("out/a.bin").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn traversal_names_are_refused() {
    let staged = staged_run().await;
    let evil = format!("{}  ../evil.bin\n", Blake3Hex::digest(b"x"));
    staged
        .server
        .put(&format!("/staging/{RUN}/BLAKE3SUMS"), evil, None);
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    let stage = stage_config(&staged.server, None, "cf-test-pkcs1.pem");
    let err = pull_stage(&fetcher, &stage, &dir.path().join("out"))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("bad BLAKE3SUMS line"),
        "{err:#}"
    );
    assert!(!dir.path().join("evil.bin").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tampered_object_fails_unless_no_verify() {
    let staged = staged_run().await;
    staged.server.put(
        &format!("/staging/{RUN}/a.bin"),
        data(3 * CHUNK as usize + 5, 99),
        Some("\"t\""),
    );
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let (fetcher, _) = fetcher(config());
    let mut stage = stage_config(
        &staged.server,
        Some(Blake3Hex::digest(&staged.sums)),
        "cf-test-pkcs1.pem",
    );

    let err = pull_stage(&fetcher, &stage, &out).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("1 of 3 downloads failed") && message.contains("a.bin"),
        "{message}"
    );
    assert!(!out.join("a.bin").exists() && !out.join("a.bin.blob-beam.part").exists());
    // the good files stay, the split file among them, written straight from its parts
    assert!(out.join("sub/b.bin").exists());
    assert_eq!(std::fs::read(out.join("big.bin")).unwrap(), staged.big);

    stage.verify = false;
    pull_stage(&fetcher, &stage, &out).await.unwrap();
    assert_eq!(
        std::fs::read(out.join("a.bin")).unwrap(),
        data(3 * CHUNK as usize + 5, 99)
    );
    assert_eq!(std::fs::read(out.join("big.bin")).unwrap(), staged.big);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joined_digest_mismatch_is_refused() {
    let staged = staged_run().await;
    let assemble = format!("{}  big.bin  2\n", Blake3Hex::digest(b"wrong"));
    let files: Vec<(String, Vec<u8>)> = staged
        .files
        .iter()
        .map(|(name, body)| {
            if name == "ASSEMBLE" {
                (name.clone(), assemble.clone().into_bytes())
            } else {
                (name.clone(), body.clone())
            }
        })
        .collect();
    let sums: String = files
        .iter()
        .map(|(name, body)| format!("{}  {name}\n", Blake3Hex::digest(body)))
        .collect();
    staged
        .server
        .put(&format!("/staging/{RUN}/ASSEMBLE"), assemble, None);
    staged
        .server
        .put(&format!("/staging/{RUN}/BLAKE3SUMS"), sums, None);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let (fetcher, _) = fetcher(config());
    let err = pull_stage(
        &fetcher,
        &stage_config(&staged.server, None, "cf-test-pkcs1.pem"),
        &out,
    )
    .await
    .unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("1 of 3 downloads failed")
            && message.contains("big.bin: ")
            && message.contains("does not match its blake3"),
        "{message}"
    );
    // the joined file was written straight from its parts, and nothing of it is left
    for leftover in [
        "big.bin",
        "big.bin.blob-beam.part",
        "big.bin.blob-beam.state.json",
        "big.bin.part-0000",
    ] {
        assert!(!out.join(leftover).exists(), "{leftover}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_symlink_under_out_dir_stops_the_pull_before_anything_is_written() {
    let staged = staged_run().await;
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    // `sub/b.bin` would land outside the output directory
    std::os::unix::fs::symlink(outside.path(), out.join("sub")).unwrap();
    let (fetcher, _) = fetcher(config());
    let stage = stage_config(&staged.server, None, "cf-test-pkcs1.pem");
    let err = pull_stage(&fetcher, &stage, &out).await.unwrap_err();
    assert!(format!("{err:#}").contains("symlink"), "{err:#}");
    assert!(!out.join("BLAKE3SUMS").exists());
    assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
    assert_eq!(
        staged
            .server
            .requests()
            .iter()
            .filter(|req| !req.path().ends_with("/BLAKE3SUMS"))
            .count(),
        0
    );
}

//! `manifest` tests: mixed sources, SHA-256 and BLAKE3, joins and `--no-verify`

use std::num::NonZeroUsize;

use blob_beam::bulk::{BulkOptions, run_bulk};
use blob_beam::manifest::Manifest;
use blob_beam::source::{Addressing, S3Auth, S3Endpoint, SourceResolver};
use blob_beam::types::{Blake3Hex, Sha256Hex};

use crate::server::TestServer;
use crate::support::{CHUNK, config, data, fetcher};

fn options() -> BulkOptions {
    BulkOptions {
        file_concurrency: NonZeroUsize::new(3).unwrap(),
        small_streams: NonZeroUsize::new(64).unwrap(),
        keep_parts: false,
        force: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manifest_downloads_verifies_and_joins() {
    let server = TestServer::start().await;
    let one = data(5 * CHUNK as usize + 1, 40);
    let two = data(700, 41);
    let whole = data(4 * CHUNK as usize + 9, 42);
    let (p0, p1) = whole.split_at(CHUNK as usize * 3);
    server.put("/bucket/one.bin", one.clone(), Some("\"1\""));
    server.put("/files/two.bin", two.clone(), Some("\"2\""));
    server.put("/bucket/parts/w.0", p0.to_vec(), Some("\"3\""));
    server.put("/bucket/parts/w.1", p1.to_vec(), Some("\"4\""));
    let text = serde_json::json!({
        "version": 1,
        "files": [
            { "source": "s3://bucket/one.bin", "rel_path": "one.bin", "blake3": Blake3Hex::digest(&one).to_string(), "size": one.len() },
            { "source": server.url("/files/two.bin?token=SECRET"), "rel_path": "nested/two.bin", "sha256": Sha256Hex::digest(&two).to_string() },
            { "source": "s3://bucket/parts/w.0", "rel_path": "w.bin.part-0000", "blake3": Blake3Hex::digest(p0).to_string() },
            { "source": "s3://bucket/parts/w.1", "rel_path": "w.bin.part-0001" }
        ],
        "assemble": [
            { "rel_path": "w.bin", "parts": ["w.bin.part-0000", "w.bin.part-0001"], "sha256": Sha256Hex::digest(&whole).to_string() }
        ]
    })
    .to_string();
    let manifest = Manifest::parse(&text).unwrap();
    let resolver = SourceResolver {
        s3_endpoint: S3Endpoint::new(Some(&server.base()), "us-east-1", Addressing::Auto).unwrap(),
        s3_auth: S3Auth::Unsigned,
        gcs_auth: blob_beam::gcs_auth::GcsAuth::Unsigned,
    };
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    let report = run_bulk(
        &fetcher,
        manifest.plan(&resolver, true).unwrap(),
        dir.path(),
        options(),
    )
    .await
    .unwrap();
    // the split file was written straight into place from its two parts
    assert_eq!(report.files.len(), 3);
    let joined = report
        .files
        .iter()
        .find(|file| file.dest.ends_with("w.bin"))
        .unwrap();
    assert_eq!((joined.sources, joined.size), (2, whole.len() as u64));
    assert_eq!(report.joined, vec![("w.bin".parse().unwrap(), true)]);
    assert_eq!(std::fs::read(dir.path().join("one.bin")).unwrap(), one);
    assert_eq!(
        std::fs::read(dir.path().join("nested/two.bin")).unwrap(),
        two
    );
    assert_eq!(std::fs::read(dir.path().join("w.bin")).unwrap(), whole);
    assert!(!dir.path().join("w.bin.part-0000").exists());
    assert!(
        server
            .gets("/files/two.bin")
            .iter()
            .all(|req| req.target == "/files/two.bin?token=SECRET")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manifest_digest_mismatch_fails_unless_no_verify() {
    let server = TestServer::start().await;
    let body = data(3 * CHUNK as usize, 43);
    server.put("/x.bin", body.clone(), Some("\"x\""));
    let text = serde_json::json!({
        "version": 1,
        "files": [{ "source": server.url("/x.bin"), "rel_path": "x.bin", "blake3": Blake3Hex::digest(b"no").to_string() }]
    })
    .to_string();
    let manifest = Manifest::parse(&text).unwrap();
    let resolver = SourceResolver::default();
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());

    let err = run_bulk(
        &fetcher,
        manifest.plan(&resolver, true).unwrap(),
        dir.path(),
        options(),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("does not match its blake3"),
        "{err:#}"
    );
    assert!(
        !dir.path().join("x.bin").exists() && !dir.path().join("x.bin.blob-beam.part").exists()
    );

    run_bulk(
        &fetcher,
        manifest.plan(&resolver, false).unwrap(),
        dir.path(),
        options(),
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read(dir.path().join("x.bin")).unwrap(), body);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manifest_rejects_colliding_paths_before_downloading() {
    let server = TestServer::start().await;
    let text = serde_json::json!({
        "version": 1,
        "files": [
            { "source": server.url("/a"), "rel_path": "a" },
            { "source": server.url("/b"), "rel_path": "a.blob-beam.part" }
        ]
    })
    .to_string();
    let plan = Manifest::parse(&text)
        .unwrap()
        .plan(&SourceResolver::default(), true)
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    let err = run_bulk(&fetcher, plan, dir.path(), options())
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("collides"), "{err:#}");
    assert!(server.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_named_like_common_working_suffixes_download_side_by_side() {
    let server = TestServer::start().await;
    let names = ["data", "data.part", "data.part.state.json", "data.partial"];
    let bodies: Vec<Vec<u8>> = (0..names.len())
        .map(|index| data(2 * CHUNK as usize + index, 44 + index as u64))
        .collect();
    for (name, body) in names.iter().zip(&bodies) {
        server.put(&format!("/{name}"), body.clone(), Some("\"e\""));
    }
    let files: Vec<serde_json::Value> = names
        .iter()
        .zip(&bodies)
        .map(|(name, body)| {
            serde_json::json!({ "source": server.url(&format!("/{name}")), "rel_path": name, "blake3": Blake3Hex::digest(body).to_string() })
        })
        .collect();
    let text = serde_json::json!({ "version": 1, "files": files }).to_string();
    let plan = Manifest::parse(&text)
        .unwrap()
        .plan(&SourceResolver::default(), true)
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    run_bulk(&fetcher, plan, dir.path(), options())
        .await
        .unwrap();
    for (name, body) in names.iter().zip(&bodies) {
        assert_eq!(
            &std::fs::read(dir.path().join(name)).unwrap(),
            body,
            "{name}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_part_shared_by_two_joins_serves_both_and_is_removed_after_both() {
    let server = TestServer::start().await;
    let (shared, a_tail, b_tail) = (data(700, 50), data(500, 51), data(300, 52));
    let a = [shared.clone(), a_tail.clone()].concat();
    let b = [shared.clone(), b_tail.clone()].concat();
    server.put("/shared", shared, Some("\"s\""));
    server.put("/a-tail", a_tail, Some("\"a\""));
    server.put("/b-tail", b_tail, Some("\"b\""));
    let manifest = |b_digest: &[u8]| {
        let text = serde_json::json!({
            "version": 1,
            "files": [
                { "source": server.url("/shared"), "rel_path": "parts/shared" },
                { "source": server.url("/a-tail"), "rel_path": "parts/a-tail" },
                { "source": server.url("/b-tail"), "rel_path": "parts/b-tail" }
            ],
            "assemble": [
                { "rel_path": "out/a.bin", "parts": ["parts/shared", "parts/a-tail"], "blake3": Blake3Hex::digest(&a).to_string() },
                // the joined file lands in a directory no download created
                { "rel_path": "joined/deep/b.bin", "parts": ["parts/shared", "parts/b-tail"], "blake3": Blake3Hex::digest(b_digest).to_string() }
            ]
        })
        .to_string();
        Manifest::parse(&text)
            .unwrap()
            .plan(&SourceResolver::default(), true)
            .unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());

    // b fails its check: a is joined, but no part goes while b still needs it
    let err = run_bulk(&fetcher, manifest(b"wrong"), dir.path(), options())
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("joined/deep/b.bin"), "{err:#}");
    assert_eq!(std::fs::read(dir.path().join("out/a.bin")).unwrap(), a);
    for part in ["parts/shared", "parts/a-tail", "parts/b-tail"] {
        assert!(
            dir.path().join(part).exists(),
            "{part} was removed too early"
        );
    }

    // a is in place, b is not: the shared part is still fetched (it is not skipped)
    std::fs::remove_file(dir.path().join("parts/shared")).unwrap();
    let report = run_bulk(&fetcher, manifest(&b), dir.path(), options())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(dir.path().join("joined/deep/b.bin")).unwrap(),
        b
    );
    assert_eq!(report.skipped_parts, vec!["parts/a-tail".parse().unwrap()]);
    for part in ["parts/shared", "parts/a-tail", "parts/b-tail"] {
        assert!(!dir.path().join(part).exists(), "{part} was kept");
    }

    // both in place: every part is skipped and nothing is fetched
    server.clear_log();
    let report = run_bulk(&fetcher, manifest(&b), dir.path(), options())
        .await
        .unwrap();
    assert_eq!(report.skipped_parts.len(), 3);
    assert!(server.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_symlinked_directory_under_out_dir_is_refused_before_downloading() {
    let server = TestServer::start().await;
    server.put("/x", data(100, 53), Some("\"x\""));
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    std::os::unix::fs::symlink(outside.path(), out.join("escape")).unwrap();
    let text = serde_json::json!({
        "version": 1,
        "files": [{ "source": server.url("/x"), "rel_path": "escape/x" }]
    })
    .to_string();
    let plan = Manifest::parse(&text)
        .unwrap()
        .plan(&SourceResolver::default(), true)
        .unwrap();
    let (fetcher, _) = fetcher(config());
    let err = run_bulk(&fetcher, plan, &out, options()).await.unwrap_err();
    assert!(format!("{err:#}").contains("symlink"), "{err:#}");
    assert!(server.requests().is_empty());
    assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
}

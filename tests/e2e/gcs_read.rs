//! Native GCS download, resume and listing contracts

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use blob_beam::bulk::{BulkOptions, run_bulk};
use blob_beam::checksum::Crc32c;
use blob_beam::gcs::{GcsBucketTarget, GcsSelection, GcsTransportMode};
use blob_beam::gcs_auth::GcsAuth;
use blob_beam::manifest::Manifest;
use blob_beam::source::{ObjectSource, StoredCoding};
use blob_beam::state::ResumeState;
use blob_beam::sync::{PrefixUrl, SyncFilter, list_objects, plan_sync, read_keys_file};
use blob_beam::upload::Uploader;
use blob_beam::{Blake3Hex, Fetcher, SourceResolver, Transport};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::mock_gcs::{item, job, object, reader, server};
use crate::server::Reply;
use crate::support::{CHUNK, config, data, part_paths, transport_config};

#[tokio::test]
async fn stored_gzip_range_without_content_length() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transport =
        Transport::with_gcs_emulator(transport_config(), listener.local_addr().unwrap()).unwrap();
    let fetcher = Fetcher::with_transport(transport, config(), blob_beam::engine::silent());
    let body = b"\x1f\x8b\x08\0\0\0\0\0\0\x03\x03\0\0\0\0\0\0\0\0\0";
    let serve = tokio::spawn(async move {
        for status in ["200 OK", "206 Partial Content"] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
            }
            assert!(
                String::from_utf8(request)
                    .unwrap()
                    .contains("accept-encoding: gzip")
            );
            let length = if status.starts_with("200") {
                "Content-Length: 20"
            } else {
                "Content-Range: bytes 0-19/20\r\nTransfer-Encoding: chunked"
            };
            let crc = Crc32c::of(body);
            stream.write_all(format!("HTTP/1.1 {status}\r\n{length}\r\nConnection: close\r\nContent-Encoding: gzip\r\nx-goog-generation: 17\r\nx-goog-hash: crc32c={crc}\r\n\r\n").as_bytes()).await.unwrap();
            if status.starts_with("206") {
                stream.write_all(b"14\r\n").await.unwrap();
                stream.write_all(body).await.unwrap();
                stream.write_all(b"\r\n0\r\n\r\n").await.unwrap();
            }
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let job = job("encoded", &dir.path().join("gzip"), None);
    fetcher.download(&job).await.unwrap();
    serve.await.unwrap();
    assert_eq!(fs::read(job.dest).unwrap(), body);
}

#[tokio::test]
async fn empty_page_and_filtered_limit_pin_the_small_get() {
    let server=server(|req|Some(match req.target.as_str() {
        "/storage/v1/b/bucket/o?prefix=dir%2F"=>Reply::new(200,json!({"kind":"storage#objects","nextPageToken":"a+/="}).to_string()),
        "/storage/v1/b/bucket/o?prefix=dir%2F&pageToken=a%2B%2F%3D"=>Reply::new(200,json!({"kind":"storage#objects","items":[item("dir/a.txt",b"abc"),item("dir/b.bin",b"abc")]}).to_string()),
        "/bucket/dir/b.bin"=>object(req,b"abc",17,Crc32c::of(b"abc")),
        _=>Reply::new(404,""),
    })).await;
    let fetcher = reader(&server);
    let resolver = SourceResolver::default();
    let target: PrefixUrl = "gs://bucket/dir".parse().unwrap();
    let filter = SyncFilter {
        suffix: Some(".bin".into()),
        max_files: Some(1),
    };
    let listed = list_objects(&fetcher, &resolver, &target, &filter)
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    let plan = plan_sync(&resolver, &target, listed, &filter).unwrap();
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(plan.files.len(), 1);
    fs::write(dir.path().join("b.bin"), b"old").unwrap();
    run_bulk(&fetcher, plan, dir.path(), BulkOptions::default())
        .await
        .unwrap();
    assert_eq!(fs::read(dir.path().join("b.bin")).unwrap(), b"abc");
    let requests = server.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2].method, "GET");
    assert_eq!(requests[2].headers["x-goog-if-generation-match"], "17");
    assert!(requests[2].range().is_none());
    let uploader = Uploader::with_transport(
        fetcher.transport().clone(),
        crate::upload::config(4 * crate::upload::PART, crate::upload::PART),
        blob_beam::upload::silent(),
    );
    let bucket = GcsBucketTarget::new("bucket".parse().unwrap(), GcsAuth::Unsigned);
    let records = uploader.list_objects(&bucket, "dir/", None).await.unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].metadata()["label"], "abc");
    assert_eq!(records[1].generation().get(), 17);
}

#[tokio::test]
async fn malformed_or_repeated_pages_and_unsafe_keys_fail() {
    let resolver = SourceResolver::default();
    let target = "gs://bucket/dir".parse().unwrap();
    let filter = SyncFilter::default();
    for page in [
        r#"{"kind":"storage#objects","nextPageToken":"sensitive"}"#,
        r#"{"kind":"storage#objects","items":["#,
        r#"{"kind":"storage#objects","items":[{"name":"dir/a"}]}"#,
        r#"{"kind":"storage#objects","nextPageToken":null}"#,
        r#"{}"#,
    ] {
        let server = server(move |_| Some(Reply::new(200, page))).await;
        let err = list_objects(&reader(&server), &resolver, &target, &filter)
            .await
            .unwrap_err();
        assert!(!format!("{err:#}").contains("sensitive"));
        assert_eq!(
            server.requests().len(),
            if page.contains("sensitive") { 2 } else { 1 }
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys");
    for key in [
        "dir/../outside",
        "dir/a\0b",
        "dir//abs",
        "dir/a b",
        "other/key",
    ] {
        fs::write(&path, key).unwrap();
        let keys = read_keys_file(&path).unwrap();
        assert_eq!(keys[0].size(), None);
        assert!(plan_sync(&resolver, &target, keys, &filter).is_err());
    }
}

#[tokio::test]
async fn gcs_equivalent_content_codings_match_across_apis() {
    let server = server(|req| {
        if req.path() == "/storage/v1/b/bucket/o" {
            let mut plain = item("plain", b"raw");
            plain["contentEncoding"] = json!("identity");
            let mut cleared = item("cleared", b"raw");
            cleared["contentEncoding"] = json!("  ");
            let mut encoded = item("encoded", b"zip");
            encoded["contentEncoding"] = json!("GZIP");
            return Some(Reply::new(
                200,
                json!({"kind":"storage#objects","items":[plain,cleared,encoded]}).to_string(),
            ));
        }
        Some(match req.path() {
            "/bucket/plain" => {
                object(req, b"raw", 17, Crc32c::of(b"raw")).header("Content-Encoding", "")
            }
            "/bucket/cleared" => object(req, b"raw", 17, Crc32c::of(b"raw")),
            _ => object(req, b"zip", 17, Crc32c::of(b"zip")).header(
                "Content-Encoding",
                if req.method == "HEAD" { "GZip" } else { "gzip" },
            ),
        })
    })
    .await;
    let fetcher = reader(&server);
    let dir = tempfile::tempdir().unwrap();
    let resolver = SourceResolver::default();
    let target = "gs://bucket/".parse().unwrap();
    let filter = SyncFilter::default();
    let entries = list_objects(&fetcher, &resolver, &target, &filter)
        .await
        .unwrap();
    let plan = plan_sync(&resolver, &target, entries, &filter).unwrap();
    run_bulk(&fetcher, plan, dir.path(), BulkOptions::default())
        .await
        .unwrap();
    assert_eq!(fs::read(dir.path().join("plain")).unwrap(), b"raw");
    assert_eq!(fs::read(dir.path().join("cleared")).unwrap(), b"raw");
    assert_eq!(fs::read(dir.path().join("encoded")).unwrap(), b"zip");
    let ranged = job("encoded", &dir.path().join("ranged"), None);
    fetcher.download(&ranged).await.unwrap();
    assert_eq!(fs::read(ranged.dest).unwrap(), b"zip");
}

#[tokio::test]
async fn changed_or_bad_versions_never_publish() {
    let body = b"abc";
    for size in [Some(3), None] {
        for bad in ["crc", "generation", "412", "transcoded"] {
            let server = server(move |req| {
                let crc = if bad == "crc" {
                    Crc32c::of(b"xyz")
                } else {
                    Crc32c::of(body)
                };
                if req.method == "GET" && bad == "412" {
                    return Some(Reply::new(412, ""));
                }
                let generation = if req.method == "GET" && bad == "generation" {
                    18
                } else {
                    17
                };
                let mut reply = object(req, body, generation, crc);
                if bad == "transcoded" {
                    reply = reply.header("x-goog-stored-content-encoding", "gzip");
                }
                Some(reply)
            })
            .await;
            let dir = tempfile::tempdir().unwrap();
            let mut job = job("bad", &dir.path().join("dest"), size);
            let identity = job.object.gcs().unwrap().0;
            job.object = SourceResolver::default()
                .resolve_gcs(identity, GcsSelection::Pinned("17".parse().unwrap()))
                .unwrap();
            let error = reader(&server).download(&job).await.unwrap_err();
            assert!(!job.dest.exists(), "{bad}");
            if bad == "crc" {
                assert!(format!("{error:#}").contains("CRC32C"), "{error:#}");
            }
            if let Some(state) = ResumeState::load(&part_paths(&job.dest).1) {
                assert!(state.completed.is_empty());
                assert!(state.chunk_crc32c.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn resumes_only_matching_generations_and_rechecks_disk() {
    for mode in [
        "resume",
        "modified",
        "changed",
        "412",
        "missing",
        "unauthorized",
        "forbidden",
    ] {
        let original = data(3 * CHUNK as usize + 7, 20);
        let replacement = data(original.len(), 21);
        let phase = Arc::new(AtomicU64::new(0));
        let control = phase.clone();
        let first = original.clone();
        let second = replacement.clone();
        let server = server(move |req| {
            let phase = control.load(Ordering::SeqCst);
            if phase == 0 && req.range().is_some_and(|(start, _)| start == 2 * CHUNK) {
                return Some(Reply::new(
                    match mode {
                        "412" => 412,
                        "missing" => 404,
                        "unauthorized" => 401,
                        "forbidden" => 403,
                        _ => 503,
                    },
                    "",
                ));
            }
            let (generation, body) = if phase == 1 && mode == "changed" {
                (18, &second)
            } else {
                (17, &first)
            };
            Some(object(req, body, generation, Crc32c::of(body)))
        })
        .await;
        let fetcher = reader(&server);
        let dir = tempfile::tempdir().unwrap();
        let job = job("ranges", &dir.path().join("dest"), None);
        assert!(fetcher.download(&job).await.is_err());
        assert!(!job.dest.exists());
        let (part, state) = part_paths(&job.dest);
        let saved = ResumeState::load(&state).unwrap();
        let invalid = matches!(mode, "412" | "missing");
        assert_eq!(saved.chunk_crc32c.len(), if invalid { 0 } else { 2 });
        if mode == "modified" {
            use std::os::unix::fs::FileExt;
            fs::OpenOptions::new()
                .write(true)
                .open(part)
                .unwrap()
                .write_all_at(b"bad", 0)
                .unwrap();
        }
        phase.store(1, Ordering::SeqCst);
        server.clear_log();
        let report = fetcher.download(&job).await.unwrap();
        assert_eq!(
            report.chunks_resumed,
            match mode {
                "resume" | "unauthorized" | "forbidden" => 2,
                "modified" => 1,
                _ => 0,
            }
        );
        assert_eq!(
            fs::read(job.dest).unwrap(),
            if mode == "changed" {
                replacement
            } else {
                original
            }
        );
        assert!(
            server
                .requests()
                .iter()
                .filter(|r| r.method == "GET")
                .all(|r| r.headers["x-goog-if-generation-match"]
                    == if mode == "changed" { "18" } else { "17" })
        );
    }
}

#[tokio::test]
async fn literal_name_uses_one_json_segment_and_empty_skips_ranges() {
    let server = server(|req| {
        Some(match req.target.as_str() {
            "/bucket/a//%E6%96%87%25%3F%23" if req.method == "HEAD" => {
                Reply::new(200, "abc").header("x-goog-generation", "17")
            }
            "/storage/v1/b/bucket/o/a%2F%2F%E6%96%87%25%3F%23?generation=17" => {
                Reply::new(200, item("a//文%?#", b"abc").to_string())
            }
            "/bucket/a//%E6%96%87%25%3F%23" => object(req, b"abc", 17, Crc32c::of(b"abc")),
            "/bucket/empty" => object(req, b"", 17, Crc32c::default()),
            _ => Reply::new(404, ""),
        })
    })
    .await;
    let fetcher = reader(&server);
    let dir = tempfile::tempdir().unwrap();
    for (name, want) in [("a//文%?#", "abc"), ("empty", "")] {
        let job = job(name, &dir.path().join("download"), None);
        fetcher.download(&job).await.unwrap();
        assert_eq!(fs::read(job.dest).unwrap(), want.as_bytes());
    }
    assert_eq!(server.requests().len(), 4);
    assert!(server.gets("/bucket/empty").is_empty());
}

#[tokio::test]
async fn mixed_manifest_verifies_independent_crcs_and_joined_blake3() {
    let server = server(|req| {
        let body = match req.path() {
            "/bucket/one" => b"abc",
            "/bucket/two" => b"xyz",
            _ => return None,
        };
        Some(object(req, body, 17, Crc32c::of(body)))
    })
    .await;
    server.put("/http", "url", Some("\"http\""));
    let fetcher = reader(&server);
    let dir = tempfile::tempdir().unwrap();
    let manifest=Manifest::parse(&json!({
        "version":1,"files":[
            {"source":"gs://bucket/one","rel_path":"one"},
            {"source":server.url("/http?X-Goog-Signature=SECRET"),"rel_path":"http"},
            {"source":"gs://bucket/two","rel_path":"two"}
        ],"assemble":[{"rel_path":"joined","parts":["one","http","two"],"blake3":Blake3Hex::digest(b"abcurlxyz").to_string()}]
    }).to_string()).unwrap();
    let resolver = SourceResolver::default();
    let plan = manifest.plan(&resolver, true).unwrap();
    assert!(plan.files[1].object.gcs().is_none());
    assert!(!format!("{:?}", plan.files[1].object).contains("SECRET"));
    let result = run_bulk(&fetcher, plan, dir.path(), BulkOptions::default())
        .await
        .unwrap();
    assert_eq!(result.files[0].sources, 3);
    assert_eq!(fs::read(dir.path().join("joined")).unwrap(), b"abcurlxyz");
    for req in server.requests().iter().filter(|r| r.path() == "/http") {
        assert!(!req.headers.contains_key("x-goog-if-generation-match"));
        assert!(!req.headers.contains_key("accept-encoding"));
    }
}

#[test]
fn https_and_forced_grpc_stay_separate() {
    let source: ObjectSource = "https://storage.googleapis.com/bucket/key?X-Goog-Signature=SECRET"
        .parse()
        .unwrap();
    let resolved = SourceResolver::default().resolve(&source).unwrap();
    assert!(resolved.gcs().is_none());
    assert_eq!(resolved.coding(), StoredCoding::Identity);
    assert!(!format!("{resolved:?}").contains("SECRET"));
    let mut config = transport_config();
    config.gcs_transport = "grpc".parse().unwrap();
    assert_eq!(config.gcs_transport, GcsTransportMode::Grpc);
    for mode in ["grpc", "grpc-tls", "grpc-bidi"] {
        config.gcs_transport = mode.parse().unwrap();
        let result = Transport::new(config);
        if cfg!(feature = "gcs-grpc") {
            assert!(result.is_ok());
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("--features gcs-grpc")
            );
        }
    }
}

#[tokio::test]
async fn whole_retry_discards_the_short_body_and_its_crc() {
    let attempts = AtomicU64::new(0);
    let server = server(move |req| {
        let mut reply = object(req, b"good", 17, Crc32c::of(b"good"));
        if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            reply.body = "bad".into();
            reply = reply.header("Content-Length", "4");
        }
        Some(reply)
    })
    .await;
    let fetcher = Fetcher::with_transport(
        reader(&server).transport().clone(),
        config(),
        blob_beam::engine::silent(),
    );
    let dir = tempfile::tempdir().unwrap();
    let job = job("retry", &dir.path().join("file"), Some(4));
    let report = fetcher.download(&job).await.unwrap();
    assert_eq!(report.retries, 1);
    assert_eq!(fs::read(job.dest).unwrap(), b"good");
}

#[tokio::test]
async fn listing_checksum_binds_the_body_and_in_memory_reads_verify_crc() {
    let server = server(|req| {
        Some(match req.path() {
            "/storage/v1/b/bucket/o" => Reply::new(
                200,
                json!({"kind":"storage#objects","items":[item("a",b"abc")]}).to_string(),
            ),
            "/bucket/a" => object(req, b"xyz", 17, Crc32c::of(b"xyz")),
            _ => object(req, b"xyz", 17, Crc32c::of(b"abc")),
        })
    })
    .await;
    let fetcher = reader(&server);
    let dir = tempfile::tempdir().unwrap();
    let target = "gs://bucket".parse().unwrap();
    let filter = SyncFilter::default();
    let resolver = SourceResolver::default();
    let entries = list_objects(&fetcher, &resolver, &target, &filter)
        .await
        .unwrap();
    let plan = plan_sync(&resolver, &target, entries, &filter).unwrap();
    let err = run_bulk(&fetcher, plan, dir.path(), BulkOptions::default())
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("disagrees with listing"),
        "{err:#}"
    );
    assert!(!dir.path().join("a").exists());
    let object = job("bad", &dir.path().join("unused"), None).object;
    let err = fetcher.fetch_bytes(&object, 10).await.unwrap_err();
    assert!(err.to_string().contains("CRC32C"));
}

#[tokio::test]
async fn unknown_size_keys_keep_the_probed_generation() {
    let server = server(|req| {
        Some(object(
            req,
            b"abc",
            if req.method == "HEAD" { 17 } else { 18 },
            Crc32c::of(b"abc"),
        ))
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let keys = dir.path().join("keys");
    fs::write(&keys, "data/key\n").unwrap();
    let plan = plan_sync(
        &SourceResolver::default(),
        &"gs://bucket/data".parse().unwrap(),
        read_keys_file(&keys).unwrap(),
        &SyncFilter::default(),
    )
    .unwrap();
    let err = run_bulk(&reader(&server), plan, dir.path(), BulkOptions::default())
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("generation changed"));
    assert_eq!(
        server.requests()[1].headers["x-goog-if-generation-match"],
        "17"
    );
    assert!(!dir.path().join("key").exists());
}

#[tokio::test]
async fn pinned_generation_downloads_retained_older_version() {
    let old_small = b"older-version".to_vec();
    let live_small = b"newer-live-version".to_vec();
    let old_large = data(2 * CHUNK as usize + 17, 71);
    let live_large = data(2 * CHUNK as usize + 17, 72);

    let os = old_small.clone();
    let ls = live_small.clone();
    let ol = old_large.clone();
    let ll = live_large.clone();
    let server = server(move |req| {
        // GCS evaluates x-goog-if-generation-match against the live version (18)
        if req
            .headers
            .get("x-goog-if-generation-match")
            .is_some_and(|v| v != "18")
        {
            return Some(Reply::new(412, ""));
        }
        let is_large = req.path() == "/bucket/large";
        let (old, live) = if is_large { (&ol, &ll) } else { (&os, &ls) };
        match req.target.split_once('?').map(|(_, q)| q) {
            Some("generation=17") => Some(object(req, old, 17, Crc32c::of(old))),
            None => Some(object(req, live, 18, Crc32c::of(live))),
            _ => Some(Reply::new(404, "")),
        }
    })
    .await;

    let fetcher = reader(&server);
    let resolver = SourceResolver::default();
    let dir = tempfile::tempdir().unwrap();

    // small whole-object pinned read of retained generation 17
    let mut small_job = job(
        "small",
        &dir.path().join("small-17"),
        Some(old_small.len() as u64),
    );
    let identity = small_job.object.gcs().unwrap().0.clone();
    small_job.object = resolver
        .resolve_gcs(&identity, GcsSelection::Pinned("17".parse().unwrap()))
        .unwrap();
    fetcher.download(&small_job).await.unwrap();
    assert_eq!(fs::read(&small_job.dest).unwrap(), old_small);

    // large ranged pinned read of retained generation 17 (HEAD + 206 ranges)
    let mut large_job = job("large", &dir.path().join("large-17"), None);
    let large_id = large_job.object.gcs().unwrap().0.clone();
    large_job.object = resolver
        .resolve_gcs(&large_id, GcsSelection::Pinned("17".parse().unwrap()))
        .unwrap();
    fetcher.download(&large_job).await.unwrap();
    assert_eq!(fs::read(&large_job.dest).unwrap(), old_large);

    let pinned_requests = server.requests();
    assert!(pinned_requests.len() >= 4);
    assert!(pinned_requests.iter().all(|req| {
        req.target.ends_with("?generation=17")
            && !req.headers.contains_key("x-goog-if-generation-match")
    }));

    // current read still gets the live generation 18 without a generation query parameter
    let live_job = job(
        "small",
        &dir.path().join("small-live"),
        Some(live_small.len() as u64),
    );
    fetcher.download(&live_job).await.unwrap();
    assert_eq!(fs::read(&live_job.dest).unwrap(), live_small);
    let last = server.requests().pop().unwrap();
    assert_eq!(last.target, "/bucket/small");
    assert!(!last.headers.contains_key("x-goog-if-generation-match"));
}

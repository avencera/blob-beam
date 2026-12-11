//! S3 tests: SigV4 on the wire, path-style custom endpoints, redirects, `sync`, and the global
//! connection budget

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use blob_beam::bulk::{BulkOptions, run_bulk};
use blob_beam::engine::{DownloadJob, Verification};
use blob_beam::sigv4::{
    AmzDate, AwsCredentials, CanonicalRequest, S3Signer, Secret, authorization, canonical_query,
};
use blob_beam::source::{Addressing, ObjectSource, S3Auth, S3Endpoint, SourceResolver};
use blob_beam::sync::{S3PrefixUrl, SyncFilter, list_objects, plan_sync, read_keys_file};

use crate::server::{Logged, Reply, TestServer};
use crate::support::{CHUNK, DEADLOCK_GUARD, config, data, fetcher, fetcher_on, transport_config};

fn credentials() -> AwsCredentials {
    AwsCredentials {
        access_key_id: "AKIDTEST".into(),
        secret_access_key: Secret::new("TESTSECRETKEY"),
        session_token: Some(Secret::new("SESSIONTOKEN")),
    }
}

fn resolver(server: &TestServer, signed: bool) -> SourceResolver {
    SourceResolver {
        s3_endpoint: S3Endpoint::new(Some(&server.base()), "us-east-1", Addressing::Auto).unwrap(),
        s3_auth: if signed {
            S3Auth::SigV4(Arc::new(S3Signer::new(credentials(), "us-east-1")))
        } else {
            S3Auth::Unsigned
        },
        gcs_auth: blob_beam::gcs_auth::GcsAuth::Unsigned,
    }
}

/// Recomputes the SigV4 signature from what actually arrived on the wire
fn assert_signed(request: &Logged) {
    let header = |name: &str| {
        request
            .headers
            .get(name)
            .cloned()
            .unwrap_or_else(|| panic!("missing {name}"))
    };
    let date_time = header("x-amz-date");
    let time = AmzDate {
        date: date_time[..8].to_string(),
        date_time: date_time.clone(),
    };
    let (path, query) = request
        .target
        .split_once('?')
        .map_or((request.target.as_str(), None), |(p, q)| (p, Some(q)));
    let canonical = CanonicalRequest {
        method: request.method.clone(),
        path: path.to_string(),
        query: canonical_query(query),
        headers: BTreeMap::from([
            ("host".to_string(), header("host")),
            (
                "x-amz-content-sha256".to_string(),
                header("x-amz-content-sha256"),
            ),
            ("x-amz-date".to_string(), date_time),
            (
                "x-amz-security-token".to_string(),
                header("x-amz-security-token"),
            ),
        ]),
        payload_hash: "UNSIGNED-PAYLOAD".into(),
    };
    assert_eq!(header("x-amz-content-sha256"), "UNSIGNED-PAYLOAD");
    assert_eq!(
        header("authorization"),
        authorization(&canonical, &credentials(), "us-east-1", "s3", &time)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigv4_signed_path_style_requests_verify_on_the_wire() {
    let server = TestServer::start().await;
    let body = data(4 * CHUNK as usize + 3, 20);
    server.put("/bucket/dir/a%20b%2Bc.bin", body.clone(), Some("\"e\""));
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    let resolver = resolver(&server, true);
    let source: ObjectSource = "s3://bucket/dir/a b+c.bin".parse().unwrap();
    let object = resolver.resolve(&source).unwrap();
    assert_eq!(
        object.url.to_string(),
        format!("{}/bucket/dir/a%20b%2Bc.bin", server.base())
    );

    let job = DownloadJob {
        object,
        dest: dir.path().join("a.bin"),
        verification: Verification::None,
        size: None,
        force: false,
    };
    fetcher.download(&job).await.unwrap();
    assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), body);
    let requests = server.requests();
    assert!(requests.len() >= 5);
    for request in &requests {
        assert_signed(request);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_origin_redirect_drops_signing_headers() {
    let origin = TestServer::start().await;
    let other = TestServer::start().await;
    let body = data(3 * CHUNK as usize, 21);
    other.put("/elsewhere/obj", body.clone(), Some("\"e\""));
    let target = other.url("/elsewhere/obj?versionId=v1");
    origin.state.lock().unwrap().custom = Some(Arc::new(move |_| {
        Some(Reply::new(307, "").header("Location", &target))
    }));
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    let object = resolver(&origin, true)
        .resolve(&"s3://bucket/obj".parse().unwrap())
        .unwrap();
    let dest = dir.path().join("obj");
    let job = DownloadJob {
        object,
        dest: dest.clone(),
        verification: Verification::None,
        size: None,
        force: false,
    };
    fetcher.download(&job).await.unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);

    assert!(
        origin
            .requests()
            .iter()
            .all(|req| req.headers.contains_key("authorization"))
    );
    let redirected = other.requests();
    assert!(!redirected.is_empty());
    for request in redirected {
        assert_eq!(request.target, "/elsewhere/obj?versionId=v1");
        for header in [
            "authorization",
            "x-amz-security-token",
            "x-amz-date",
            "x-amz-content-sha256",
        ] {
            assert!(
                !request.headers.contains_key(header),
                "{header} leaked across origins"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redirect_carrying_a_signature_to_another_origin_is_refused() {
    let origin = TestServer::start().await;
    let other = TestServer::start().await;
    other.put("/elsewhere/obj", data(1000, 24), Some("\"e\""));
    let target = other.url("/elsewhere/obj?Policy=P&Signature=SECRETSIG&Key-Pair-Id=K");
    origin.state.lock().unwrap().custom = Some(Arc::new(move |_| {
        Some(Reply::new(307, "").header("Location", &target))
    }));
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    let job = crate::support::job(
        &origin.url("/obj?Policy=P&Signature=SECRETSIG&Key-Pair-Id=K"),
        &dir.path().join("obj"),
        Verification::None,
    );
    let err = fetcher.download(&job).await.unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("refusing to pass a signature on"),
        "{message}"
    );
    assert!(!message.contains("SECRETSIG"), "{message}");
    assert!(
        other.requests().is_empty(),
        "the signature reached another origin"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listing_that_cycles_through_tokens_fails_and_max_files_stops_early() {
    let server = TestServer::start().await;
    let page = |key: &str, token: &str| list_page(&[(key, 1)], Some(token));
    // t1 -> t2 -> t1 again: no token repeats back to back, but the listing would never end
    let (first, second, third) = (
        page("data/a", "t1"),
        page("data/b", "t2"),
        page("data/c", "t1"),
    );
    server.state.lock().unwrap().custom = Some(Arc::new(move |req| {
        let query = req
            .target
            .split_once('?')
            .map(|(_, q)| q)
            .unwrap_or_default();
        Some(match query {
            "list-type=2&prefix=data%2F" => Reply::new(200, first.clone()),
            "continuation-token=t1&list-type=2&prefix=data%2F" => Reply::new(200, second.clone()),
            "continuation-token=t2&list-type=2&prefix=data%2F" => Reply::new(200, third.clone()),
            other => Reply::new(400, format!("unexpected query {other}")),
        })
    }));
    let (fetcher, _) = fetcher(config());
    let resolver = resolver(&server, false);
    let target: S3PrefixUrl = "s3://bucket/data/".parse().unwrap();
    let err = tokio::time::timeout(
        DEADLOCK_GUARD,
        list_objects(&fetcher, &resolver, &target, &SyncFilter::default()),
    )
    .await
    .expect("the listing loop ended")
    .unwrap_err();
    assert!(format!("{err:#}").contains("continuation token"), "{err:#}");
    assert_eq!(server.requests().len(), 3);

    // with --max-files, listing stops once enough kept keys are in
    server.clear_log();
    let filter = SyncFilter {
        suffix: None,
        max_files: Some(2),
    };
    let listed = list_objects(&fetcher, &resolver, &target, &filter)
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(server.requests().len(), 2);
}

fn list_page(keys: &[(&str, usize)], token: Option<&str>) -> String {
    let contents: String = keys
        .iter()
        .map(|(key, size)| {
            format!(
                "<Contents><Key>{key}</Key><Size>{size}</Size><ETag>&quot;x&quot;</ETag></Contents>"
            )
        })
        .collect();
    let tail = match token {
        Some(token) => format!(
            "<IsTruncated>true</IsTruncated><NextContinuationToken>{token}</NextContinuationToken>"
        ),
        None => "<IsTruncated>false</IsTruncated>".to_string(),
    };
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name>{contents}{tail}</ListBucketResult>"#
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_lists_paginated_prefix_and_downloads_everything() {
    let server = TestServer::start().await;
    let files = [
        ("data/a.bin", data(3 * CHUNK as usize, 22)),
        ("data/sub/b.bin", data(1000, 23)),
        ("data/c.bin", data(0, 0)),
    ];
    for (key, body) in &files {
        server.put(&format!("/bucket/{key}"), body.clone(), Some("\"e\""));
    }
    let page1 = list_page(
        &[("data/a.bin", files[0].1.len()), ("data/sub/b.bin", 1000)],
        Some("tok/2+="),
    );
    let page2 = list_page(&[("data/c.bin", 0), ("data/dir/", 0)], None);
    server.state.lock().unwrap().custom = Some(Arc::new(move |req| {
        if req.path() != "/bucket" {
            return None;
        }
        let query = req
            .target
            .split_once('?')
            .map(|(_, q)| q)
            .unwrap_or_default();
        Some(if query == "list-type=2&prefix=data%2F" {
            Reply::new(200, page1.clone())
        } else if query == "continuation-token=tok%2F2%2B%3D&list-type=2&prefix=data%2F" {
            Reply::new(200, page2.clone())
        } else {
            Reply::new(400, format!("unexpected query {query}"))
        })
    }));

    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    let resolver = resolver(&server, true);
    let target: S3PrefixUrl = "s3://bucket/data/".parse().unwrap();
    let listed = list_objects(&fetcher, &resolver, &target, &SyncFilter::default())
        .await
        .unwrap();
    assert_eq!(listed.len(), 4);
    let plan = plan_sync(&resolver, &target, listed, &SyncFilter::default()).unwrap();
    let options = BulkOptions {
        file_concurrency: NonZeroUsize::new(2).unwrap(),
        small_streams: NonZeroUsize::new(64).unwrap(),
        keep_parts: false,
        force: false,
    };
    let report = run_bulk(&fetcher, plan, dir.path(), options).await.unwrap();
    assert_eq!(report.files.len(), 3);
    for (key, body) in &files {
        let rel = key.strip_prefix("data/").unwrap();
        assert_eq!(&std::fs::read(dir.path().join(rel)).unwrap(), body, "{key}");
    }
    assert!(
        server
            .requests()
            .iter()
            .filter(|req| req.path() == "/bucket")
            .all(assert_signed_ok)
    );

    // --keys-file picks just the named keys
    let keys = dir.path().join("keys.txt");
    std::fs::write(&keys, "data/a.bin\n# comment\n\ndata/c.bin\n").unwrap();
    let out = dir.path().join("from-keys");
    let plan = plan_sync(
        &resolver,
        &target,
        read_keys_file(&keys).unwrap(),
        &SyncFilter::default(),
    )
    .unwrap();
    let report = run_bulk(&fetcher, plan, &out, options).await.unwrap();
    assert_eq!(report.files.len(), 2);
    assert_eq!(std::fs::read(out.join("a.bin")).unwrap(), files[0].1);
    assert!(!out.join("sub").exists());
}

fn assert_signed_ok(request: &Logged) -> bool {
    assert_signed(request);
    true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bulk_downloads_share_one_connection_budget() {
    let server = TestServer::start().await;
    let mut plan = blob_beam::bulk::BulkPlan::default();
    let resolver = resolver(&server, false);
    for index in 0..6 {
        let key = format!("f{index}.bin");
        server.put(
            &format!("/bucket/{key}"),
            data(4 * CHUNK as usize, index),
            Some("\"e\""),
        );
        plan.files.push(blob_beam::bulk::BulkFile {
            object: resolver
                .resolve(&format!("s3://bucket/{key}").parse().unwrap())
                .unwrap(),
            rel_path: key.parse().unwrap(),
            verification: Verification::None,
            size: None,
        });
    }
    let mut transport = transport_config();
    transport.connections = NonZeroUsize::new(3).unwrap();
    let (fetcher, _) = fetcher_on(transport, config());
    let dir = tempfile::tempdir().unwrap();
    let options = BulkOptions {
        file_concurrency: NonZeroUsize::new(3).unwrap(),
        small_streams: NonZeroUsize::new(64).unwrap(),
        keep_parts: false,
        force: false,
    };
    let report = run_bulk(&fetcher, plan, dir.path(), options).await.unwrap();
    assert_eq!(report.files.len(), 6);
    let max = server.state.lock().unwrap().max_inflight;
    assert!(
        (1..=3).contains(&max),
        "{max} requests in flight with a budget of 3"
    );
    assert!(
        server
            .requests()
            .iter()
            .all(|req| !req.headers.contains_key("authorization")),
        "unsigned"
    );
}

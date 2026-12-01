//! Engine tests: parallel ranges, resume, faults, verification and probe fallbacks

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use blob_beam::engine::{DownloadOutcome, Verification};
use blob_beam::state::ResumeState;
use blob_beam::types::{Blake3Hex, ExpectedDigest, Sha256Hex};

use crate::server::{Fault, Logged, TestServer};
use crate::support::{CHUNK, config, data, fetcher, fetcher_on, job, part_paths, transport_config};

const OBJ: &str = "/bucket/data.bin";
const ETAG: &str = "\"v1\"";

fn sha(bytes: &[u8]) -> Verification {
    Verification::Digest(ExpectedDigest::Sha256(Sha256Hex::digest(bytes)))
}

fn blake(bytes: &[u8]) -> Verification {
    Verification::Digest(ExpectedDigest::Blake3(Blake3Hex::digest(bytes)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_ranges_match_bytes_and_sha256() {
    let server = TestServer::start().await;
    let body = data(16 * CHUNK as usize + 123, 1);
    server.put(OBJ, body.clone(), Some(ETAG));
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("out/data.bin");
    let (fetcher, _) = fetcher(config());

    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.outcome, DownloadOutcome::Downloaded);
    assert_eq!(report.chunks_total, 17);
    assert_eq!(report.fetched_bytes, body.len() as u64);
    let (part, state) = part_paths(&dest);
    assert!(!part.exists() && !state.exists());

    // no HEAD: the opening GET of chunk 0 brought the size and ETag, then every other chunk
    // went out pinned to that ETag
    let requests = server.requests();
    assert!(requests.iter().all(|req| req.method == "GET"));
    assert_eq!(requests[0].range(), Some((0, CHUNK - 1)));
    assert!(!requests[0].headers.contains_key("if-match"));
    let gets = server.gets(OBJ);
    let starts: BTreeSet<u64> = gets.iter().map(|req| req.range().unwrap().0).collect();
    let expected: BTreeSet<u64> = (0..17).map(|index| index * CHUNK).collect();
    assert_eq!(starts, expected);
    assert_eq!(gets.len(), 17, "each chunk fetched once");
    assert!(
        gets.iter()
            .filter(|req| req.range() != Some((0, CHUNK - 1)))
            .all(|req| req.headers.get("if-match").map(String::as_str) == Some(ETAG))
    );
    assert!(server.state.lock().unwrap().max_inflight <= 8);

    // a second run finds the finished file and fetches nothing
    server.clear_log();
    let again = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&body)))
        .await
        .unwrap();
    assert_eq!(again.outcome, DownloadOutcome::AlreadyPresent);
    assert!(server.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blake3_verifies_and_fails_closed() {
    let server = TestServer::start().await;
    let body = data(6 * CHUNK as usize + 7, 2);
    server.put(OBJ, body.clone(), Some(ETAG));
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());

    let good = dir.path().join("good.bin");
    let report = fetcher
        .download(&job(&server.url(OBJ), &good, blake(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&good).unwrap(), body);
    assert_eq!(
        report.verified,
        Some(format!("blake3:{}", Blake3Hex::digest(&body)))
    );

    let bad = dir.path().join("bad.bin");
    let err = fetcher
        .download(&job(&server.url(OBJ), &bad, blake(b"other")))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("does not match its blake3"),
        "{err:#}"
    );
    let (part, state) = part_paths(&bad);
    assert!(!bad.exists() && !part.exists() && !state.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sha256_mismatch_fails_closed() {
    let server = TestServer::start().await;
    let body = data(5 * CHUNK as usize, 3);
    server.put(OBJ, body, Some(ETAG));
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("x.bin");
    let (fetcher, _) = fetcher(config());

    let err = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(b"not it")))
        .await
        .unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("does not match its sha256") && message.contains("removed"),
        "{message}"
    );
    let (part, state) = part_paths(&dest);
    assert!(!dest.exists(), "corrupt data must never reach dest");
    assert!(!part.exists() && !state.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_download_resumes_only_unfinished_chunks() {
    let server = TestServer::start().await;
    let body = data(10 * CHUNK as usize + 5, 4);
    server.put(OBJ, body.clone(), Some(ETAG));
    // a permanent error on chunk 5 stops a one-worker run after chunks 0-4
    server.fault(
        OBJ,
        Some(5 * CHUNK),
        Fault::Status {
            status: 403,
            retry_after: None,
        },
        1,
    );
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("r.bin");
    let mut one_worker = config();
    one_worker.concurrency = NonZeroUsize::new(1).unwrap();
    let (fetcher, events) = fetcher(one_worker);

    assert!(
        fetcher
            .download(&job(&server.url(OBJ), &dest, sha(&body)))
            .await
            .is_err()
    );
    let (part, state_path) = part_paths(&dest);
    assert!(part.exists() && !dest.exists());
    let state = ResumeState::load(&state_path).unwrap();
    assert_eq!(state.completed, vec![[0, 4]]);
    assert_eq!(state.total_size, body.len() as u64);
    assert_eq!(state.validator.etag.as_deref(), Some(ETAG));

    server.clear_log();
    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.chunks_resumed, 5);
    assert_eq!(report.chunks_total, 11);
    let starts: Vec<u64> = server
        .gets(OBJ)
        .iter()
        .map(|req| req.range().unwrap().0)
        .collect();
    assert_eq!(
        starts,
        (5..11).map(|index| index * CHUNK).collect::<Vec<_>>(),
        "finished chunks are not fetched again"
    );
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.contains("5/11 chunks already on disk"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changed_etag_discards_stale_resume_state() {
    let server = TestServer::start().await;
    let old = data(8 * CHUNK as usize, 5);
    server.put(OBJ, old, Some(ETAG));
    server.fault(
        OBJ,
        Some(4 * CHUNK),
        Fault::Status {
            status: 404,
            retry_after: None,
        },
        1,
    );
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("s.bin");
    let mut one_worker = config();
    one_worker.concurrency = NonZeroUsize::new(1).unwrap();
    let (fetcher, events) = fetcher(one_worker);
    assert!(
        fetcher
            .download(&job(&server.url(OBJ), &dest, Verification::None))
            .await
            .is_err()
    );

    let new = data(8 * CHUNK as usize, 6);
    server.put(OBJ, new.clone(), Some("\"v2\""));
    server.clear_log();
    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&new)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), new);
    assert_eq!(report.chunks_resumed, 0);
    assert!(
        server
            .gets(OBJ)
            .iter()
            .any(|req| req.range() == Some((0, CHUNK - 1)))
    );
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.contains("restarting") && event.contains("ETag"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn etag_change_mid_download_fails_closed() {
    let server = TestServer::start().await;
    let body = data(8 * CHUNK as usize, 7);
    server.put(OBJ, body, Some(ETAG));
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("m.bin");
    let mut one_worker = config();
    one_worker.concurrency = NonZeroUsize::new(1).unwrap();
    let (fetcher, _) = fetcher(one_worker);
    // the object changes after the probe: If-Match fails every range with 412
    server.state.lock().unwrap().custom = Some(std::sync::Arc::new(|req| {
        (req.method == "GET" && req.headers.contains_key("if-match"))
            .then(|| crate::server::Reply::new(412, "changed"))
    }));
    let err = fetcher
        .download(&job(&server.url(OBJ), &dest, Verification::None))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("changed while downloading"),
        "{err:#}"
    );
    assert!(!dest.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mid_chunk_drop_and_retry_after_resume_sub_ranges() {
    let server = TestServer::start().await;
    let body = data(8 * CHUNK as usize + 99, 8);
    server.put(OBJ, body.clone(), Some(ETAG));
    server.fault(OBJ, Some(3 * CHUNK), Fault::DropAfter(10_000), 1);
    server.fault(
        OBJ,
        Some(6 * CHUNK),
        Fault::Status {
            status: 503,
            retry_after: Some("1"),
        },
        1,
    );
    server.fault(
        OBJ,
        Some(6 * CHUNK),
        Fault::Status {
            status: 429,
            retry_after: Some("0"),
        },
        1,
    );
    server.fault(
        OBJ,
        Some(7 * CHUNK),
        Fault::StallAfter {
            bytes: 5_000,
            pause: Duration::from_secs(2),
        },
        1,
    );
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("d.bin");
    let mut transport = transport_config();
    transport.stall_timeout = Duration::from_millis(300);
    let (fetcher, events) = fetcher_on(transport, config());

    let started = Instant::now();
    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "Retry-After: 1 was honored"
    );
    assert!(report.retries >= 4, "{report:?}");

    let ranges: Vec<(u64, u64)> = server.gets(OBJ).iter().filter_map(Logged::range).collect();
    let chunk3 = (3 * CHUNK, 4 * CHUNK - 1);
    assert!(
        ranges.iter().any(|(start, end)| *start > chunk3.0
            && *start <= chunk3.0 + 10_000
            && *end == chunk3.1),
        "the dropped chunk resumed mid-way: {ranges:?}"
    );
    let chunk7 = (7 * CHUNK, 8 * CHUNK - 1);
    assert!(
        ranges
            .iter()
            .any(|(start, end)| *start > chunk7.0 && *end == chunk7.1),
        "stalled chunk resumed: {ranges:?}"
    );
    assert_eq!(
        ranges
            .iter()
            .filter(|(start, _)| *start == 6 * CHUNK)
            .count(),
        3
    );
    let events = events.lock().unwrap();
    assert!(
        events.iter().any(|event| event.contains("503")),
        "{events:?}"
    );
    assert!(
        events.iter().any(|event| event.contains("stalled")),
        "{events:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn head_403_falls_back_to_ranged_get() {
    let server = TestServer::start().await;
    let body = data(5 * CHUNK as usize + 1, 9);
    server.put(OBJ, body.clone(), Some(ETAG));
    server
        .state
        .lock()
        .unwrap()
        .head_status
        .insert(OBJ.into(), 403);
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("h.bin");
    let (fetcher, _) = fetcher(config());

    // only a download that may resume probes with HEAD; an unreadable state file is enough to
    // make it ask, and is then thrown away
    let (_, state) = part_paths(&dest);
    std::fs::write(&state, b"not a resume state").unwrap();
    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.chunks_total, 6);
    let requests = server.requests();
    assert_eq!(requests[0].method, "HEAD");
    assert_eq!(
        requests[1].headers.get("range").map(String::as_str),
        Some("bytes=0-0")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_probe_answered_with_200_streams_that_response() {
    let server = TestServer::start().await;
    let body = data(5 * CHUNK as usize, 10);
    server.put(OBJ, body.clone(), None);
    server
        .state
        .lock()
        .unwrap()
        .head_status
        .insert(OBJ.into(), 405);
    server.state.lock().unwrap().ignore_range.insert(OBJ.into());
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("p.bin");
    let (fetcher, _) = fetcher(config());

    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.chunks_total, 0);
    assert_eq!(
        server.gets(OBJ).len(),
        1,
        "the probe's own 200 body is used, not a second request"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_range_support_streams_and_retries_from_zero() {
    let server = TestServer::start().await;
    let body = data(3 * CHUNK as usize, 11);
    server.put(OBJ, body.clone(), None);
    server.state.lock().unwrap().ignore_range.insert(OBJ.into());
    server.fault(OBJ, None, Fault::DropAfter(1000), 1);
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("n.bin");
    let (fetcher, _) = fetcher(config());

    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, Verification::None))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.retries, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_byte_objects() {
    let server = TestServer::start().await;
    server.put("/empty-head", Vec::<u8>::new(), Some(ETAG));
    server.put("/empty-416", Vec::<u8>::new(), Some(ETAG));
    server
        .state
        .lock()
        .unwrap()
        .head_status
        .insert("/empty-416".into(), 403);
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());

    for (path, verification) in [("/empty-head", sha(b"")), ("/empty-416", blake(b""))] {
        let dest = dir.path().join(path.trim_start_matches('/'));
        let report = fetcher
            .download(&job(&server.url(path), &dest, verification))
            .await
            .unwrap();
        assert_eq!(report.size, 0);
        assert_eq!(std::fs::metadata(&dest).unwrap().len(), 0);
        let (part, state) = part_paths(&dest);
        assert!(!part.exists() && !state.exists());
    }
    let probe = server.gets("/empty-416");
    assert_eq!(probe.len(), 1);
    let opening = format!("bytes=0-{}", CHUNK - 1);
    assert_eq!(
        probe[0].headers.get("range").map(String::as_str),
        Some(opening.as_str())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_files_use_one_range() {
    let server = TestServer::start().await;
    let small = data(10_000, 12);
    server.put("/small", small.clone(), Some(ETAG));
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());
    let report = fetcher
        .download(&job(
            &server.url("/small"),
            &dir.path().join("small"),
            sha(&small),
        ))
        .await
        .unwrap();
    // the opening request asks for up to one chunk and gets the whole file
    assert_eq!(report.chunks_total, 1);
    let gets = server.gets("/small");
    assert_eq!(gets.len(), 1);
    assert_eq!(gets[0].range(), Some((0, CHUNK - 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_download_of_another_source_is_not_resumed() {
    let server = TestServer::start().await;
    let first = data(8 * CHUNK as usize, 13);
    let second = data(8 * CHUNK as usize, 14);
    // same size and validators: only the source tells the two objects apart
    server.put("/a/one.bin", first, Some(ETAG));
    server.put("/b/two.bin", second.clone(), Some(ETAG));
    server.fault(
        "/a/one.bin",
        Some(4 * CHUNK),
        Fault::Status {
            status: 404,
            retry_after: None,
        },
        1,
    );
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("same.bin");
    let mut one_worker = config();
    one_worker.concurrency = NonZeroUsize::new(1).unwrap();
    let (fetcher, events) = fetcher(one_worker);
    assert!(
        fetcher
            .download(&job(&server.url("/a/one.bin"), &dest, Verification::None))
            .await
            .is_err()
    );

    let report = fetcher
        .download(&job(&server.url("/b/two.bin"), &dest, Verification::None))
        .await
        .unwrap();
    assert_eq!(report.chunks_resumed, 0);
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        second,
        "bytes of two objects were mixed"
    );
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.contains("another source"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_strong_etag_or_digest_one_whole_body_get_is_used() {
    let server = TestServer::start().await;
    let body = data(8 * CHUNK as usize + 3, 15);
    // a weak ETag can not go in If-Match, and nothing hashes the result
    server.put("/weak.bin", body.clone(), Some("W/\"v1\""));
    server.put("/none.bin", body.clone(), None);
    // the opening GET and then the first whole-body GET are cut short
    server.fault("/weak.bin", None, Fault::DropAfter(3 * CHUNK as usize), 2);
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());

    for path in ["/weak.bin", "/none.bin"] {
        let dest = dir.path().join(path.trim_start_matches('/'));
        let report = fetcher
            .download(&job(&server.url(path), &dest, Verification::None))
            .await
            .unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), body, "{path}");
        assert_eq!(report.chunks_total, 0, "{path}");
        // only the opening GET asks for a range, and its body is not used
        let gets = server.gets(path);
        assert_eq!(gets[0].range(), Some((0, CHUNK - 1)), "{path}");
        assert!(
            gets[1..].iter().all(|req| req.range().is_none()),
            "{path} was fetched in ranges: {gets:?}"
        );
        let (part, state) = part_paths(&dest);
        assert!(!part.exists() && !state.exists());
    }
    // the dropped whole-body GET started again from byte 0
    assert_eq!(server.gets("/weak.bin").len(), 3);
    assert_eq!(server.gets("/none.bin").len(), 2);

    // a weak file the opening GET holds whole needs no second request
    server.clear_log();
    let tiny = data(100, 15);
    server.put("/tiny.bin", tiny.clone(), Some("W/\"v1\""));
    let dest = dir.path().join("tiny.bin");
    fetcher
        .download(&job(&server.url("/tiny.bin"), &dest, Verification::None))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), tiny);
    assert_eq!(server.gets("/tiny.bin").len(), 1);

    // a digest makes ranges safe again, even with a weak ETag
    server.clear_log();
    let dest = dir.path().join("weak-hashed.bin");
    let report = fetcher
        .download(&job(&server.url("/weak.bin"), &dest, sha(&body)))
        .await
        .unwrap();
    assert_eq!(report.chunks_total, 9);
    assert!(
        server
            .gets("/weak.bin")
            .iter()
            .all(|req| req.range().is_some() && !req.headers.contains_key("if-match"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn complete_chunk_with_broken_body_is_fetched_again() {
    let server = TestServer::start().await;
    let body = data(4 * CHUNK as usize, 16);
    server.put(OBJ, body.clone(), Some(ETAG));
    // every byte of chunk 2 arrives, then the chunked body breaks before its last chunk
    server.fault(OBJ, Some(2 * CHUNK), Fault::UnterminatedChunked, 1);
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("c.bin");
    let (fetcher, _) = fetcher(config());

    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.retries, 1);
    let chunk2: Vec<(u64, u64)> = server
        .gets(OBJ)
        .iter()
        .filter_map(Logged::range)
        .filter(|(start, _)| (2 * CHUNK..3 * CHUNK).contains(start))
        .collect();
    assert_eq!(
        chunk2,
        vec![(2 * CHUNK, 3 * CHUNK - 1); 2],
        "the chunk was fetched again from its start"
    );

    // a server that always breaks after the last byte runs out of retries instead of looping
    server.fault(OBJ, Some(CHUNK), Fault::UnterminatedChunked, usize::MAX);
    let err = fetcher
        .download(&job(
            &server.url(OBJ),
            &dir.path().join("c2.bin"),
            sha(&body),
        ))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("gave up"), "{err:#}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_follows_the_object_not_the_signature() {
    let server = TestServer::start().await;
    let body = data(8 * CHUNK as usize, 17);
    server.put("/download", body.clone(), Some(ETAG));
    let stop_at_chunk_4 = |server: &TestServer| {
        server.fault(
            "/download",
            Some(4 * CHUNK),
            Fault::Status {
                status: 404,
                retry_after: None,
            },
            1,
        );
    };
    let dir = tempfile::tempdir().unwrap();
    let mut one_worker = config();
    one_worker.concurrency = NonZeroUsize::new(1).unwrap();
    let (fetcher, events) = fetcher(one_worker);

    // re-signing keeps the object: the second run resumes
    let dest = dir.path().join("signed.bin");
    stop_at_chunk_4(&server);
    let signed = |sig: &str| server.url(&format!("/download?id=1&Expires=9&Signature={sig}"));
    assert!(
        fetcher
            .download(&job(&signed("SECRETONE"), &dest, Verification::None))
            .await
            .is_err()
    );
    let (_, state_path) = part_paths(&dest);
    let state_text = std::fs::read_to_string(&state_path).unwrap();
    assert!(
        !state_text.contains("SECRETONE") && !state_text.contains("id=1"),
        "{state_text}"
    );
    let report = fetcher
        .download(&job(&signed("SECRETTWO"), &dest, Verification::None))
        .await
        .unwrap();
    assert_eq!(report.chunks_resumed, 4);
    assert_eq!(std::fs::read(&dest).unwrap(), body);

    // a different id is another object, even though the redacted label is the same
    let dest = dir.path().join("ids.bin");
    stop_at_chunk_4(&server);
    assert!(
        fetcher
            .download(&job(
                &server.url("/download?id=1"),
                &dest,
                Verification::None
            ))
            .await
            .is_err()
    );
    let report = fetcher
        .download(&job(
            &server.url("/download?id=2"),
            &dest,
            Verification::None,
        ))
        .await
        .unwrap();
    assert_eq!(report.chunks_resumed, 0);
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.contains("another source"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_download_of_the_same_file_is_refused_while_the_first_runs() {
    let server = TestServer::start().await;
    let body = data(4 * CHUNK as usize, 18);
    server.put(OBJ, body.clone(), Some(ETAG));
    server.fault(
        OBJ,
        Some(0),
        Fault::StallAfter {
            bytes: 100,
            pause: Duration::from_millis(1500),
        },
        1,
    );
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("busy.bin");
    let (fetcher, _) = fetcher(config());
    let first = {
        let fetcher = fetcher.clone();
        let job = job(&server.url(OBJ), &dest, sha(&body));
        tokio::spawn(async move { fetcher.download(&job).await })
    };
    let (part, _) = part_paths(&dest);
    let waited = Instant::now();
    while !part.exists() {
        assert!(waited.elapsed() < Duration::from_secs(5), "no part file");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let err = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&body)))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("locked"), "{err:#}");
    first.await.unwrap().unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_symlinked_part_file_is_never_written_through() {
    let server = TestServer::start().await;
    let body = data(2 * CHUNK as usize, 19);
    server.put(OBJ, body.clone(), Some(ETAG));
    let dir = tempfile::tempdir().unwrap();
    let precious = dir.path().join("precious");
    std::fs::write(&precious, b"keep me").unwrap();
    let dest = dir.path().join("l.bin");
    let (part, _) = part_paths(&dest);
    std::os::unix::fs::symlink(&precious, &part).unwrap();
    let (fetcher, _) = fetcher(config());

    assert!(
        fetcher
            .download(&job(&server.url(OBJ), &dest, sha(&body)))
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&precious).unwrap(), b"keep me");
    assert!(!dest.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stored_gzip_coding_is_requested_only_when_asked() {
    use blob_beam::source::{RemoteObject, StoredCoding};
    use blob_beam::types::RedactedUrl;

    let server = TestServer::start().await;
    let body = data(3 * CHUNK as usize, 20);
    server.put(OBJ, body.clone(), Some(ETAG));
    let dir = tempfile::tempdir().unwrap();
    let (fetcher, _) = fetcher(config());

    let mut gzip = job(&server.url(OBJ), &dir.path().join("g.bin"), sha(&body));
    gzip.object = RemoteObject {
        coding: StoredCoding::AcceptGzip,
        ..RemoteObject::plain(RedactedUrl::parse(&server.url(OBJ)).unwrap())
    };
    fetcher.download(&gzip).await.unwrap();
    let requests = server.requests();
    assert!(requests.len() > 2);
    assert!(
        requests
            .iter()
            .all(|req| req.headers.get("accept-encoding").map(String::as_str) == Some("gzip")),
        "{requests:?}"
    );

    server.clear_log();
    fetcher
        .download(&job(
            &server.url(OBJ),
            &dir.path().join("i.bin"),
            sha(&body),
        ))
        .await
        .unwrap();
    assert!(
        server
            .requests()
            .iter()
            .all(|req| !req.headers.contains_key("accept-encoding"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_opening_shorter_than_chunk_zero_is_continued() {
    const MIB: u64 = 1 << 20;
    let server = TestServer::start().await;
    let body = data(9 * MIB as usize + 5, 21);
    server.put(OBJ, body.clone(), Some(ETAG));
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("o.bin");
    // 4 MiB chunks: the 2 MiB opening is half of chunk 0
    let mut big_chunks = config();
    big_chunks.chunk_size = std::num::NonZeroU64::new(4 * MIB).unwrap();
    big_chunks.concurrency = NonZeroUsize::new(2).unwrap();
    let (fetcher, _) = fetcher(big_chunks);

    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, sha(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.chunks_total, 3);
    assert_eq!(report.fetched_bytes, body.len() as u64);
    let gets = server.gets(OBJ);
    let ranges: BTreeSet<(u64, u64)> = gets.iter().map(|req| req.range().unwrap()).collect();
    let expected: BTreeSet<(u64, u64)> = [
        (0, 2 * MIB - 1),
        (2 * MIB, 4 * MIB - 1),
        (4 * MIB, 8 * MIB - 1),
        (8 * MIB, 9 * MIB + 4),
    ]
    .into();
    assert_eq!(ranges, expected);
    assert_eq!(gets.len(), 4);
    // the rest of chunk 0 is pinned to the ETag the opening brought
    let rest = gets
        .iter()
        .find(|req| req.range() == Some((2 * MIB, 4 * MIB - 1)))
        .unwrap();
    assert_eq!(rest.headers.get("if-match").map(String::as_str), Some(ETAG));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unpinned_ranges_fall_back_to_one_get_within_one_connection() {
    let server = TestServer::start().await;
    let body = data(3 * CHUNK as usize, 12);
    // no ETag and no digest: ranges cannot be stitched, so the body comes from one GET
    server.put(OBJ, body.clone(), None);
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("one.bin");
    let mut transport = transport_config();
    transport.connections = NonZeroUsize::new(1).unwrap();
    let (fetcher, _) = fetcher_on(transport, config());

    let report = tokio::time::timeout(
        Duration::from_secs(10),
        fetcher.download(&job(&server.url(OBJ), &dest, Verification::None)),
    )
    .await
    .expect("the opening response must release the only connection")
    .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.chunks_total, 0);
    assert_eq!(
        server.gets(OBJ).len(),
        2,
        "the opening range, then one whole GET"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_object_with_a_bare_416_is_sized_by_head() {
    let server = TestServer::start().await;
    server.put(OBJ, Vec::<u8>::new(), Some(ETAG));
    // a 416 that does not say the object is empty
    server.state.lock().unwrap().custom = Some(std::sync::Arc::new(|req: &Logged| {
        (req.method == "GET" && req.range().is_some()).then(|| crate::server::Reply::new(416, ""))
    }));
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("empty.bin");
    let (fetcher, _) = fetcher(config());

    let report = fetcher
        .download(&job(&server.url(OBJ), &dest, Verification::None))
        .await
        .unwrap();
    assert_eq!(report.outcome, DownloadOutcome::Downloaded);
    assert_eq!(report.size, 0);
    assert_eq!(std::fs::read(&dest).unwrap(), Vec::<u8>::new());
    assert!(server.requests().iter().any(|req| req.method == "HEAD"));
}

//! Downloads into memory sinks: parallel ranges, whole bodies, retries and rewinds, BLAKE3 and
//! GCS checks, and many downloads sharing one fetcher

use std::collections::BTreeSet;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use blob_beam::checksum::Crc32c;
use blob_beam::engine::{
    BytesSink, ObjectLen, RangeSink, SinkJob, SinkReport, SinkVerification, Verification,
};
use blob_beam::gcs::GcsSelection;
use blob_beam::source::RemoteObject;
use blob_beam::types::{Blake3Hex, ExpectedDigest, RedactedUrl, Sha256Hex};
use blob_beam::{Fetcher, SourceResolver};
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::mock_gcs;
use crate::server::{Fault, Logged, TestServer};
use crate::support::{CHUNK, config, data, fetcher, fetcher_on, transport_config};

const OBJ: &str = "/bucket/weights.bin";
const ETAG: &str = "\"v1\"";

fn job(url: &str, verification: SinkVerification) -> SinkJob {
    SinkJob {
        object: RemoteObject::plain(RedactedUrl::parse(url).unwrap()),
        verification,
        size: None,
    }
}

fn blake(bytes: &[u8]) -> SinkVerification {
    SinkVerification::Blake3(Blake3Hex::digest(bytes))
}

/// What a [`RecordingSink`] saw
#[derive(Default)]
struct Recorded {
    prepared: Vec<ObjectLen>,
    writes: Vec<(u64, usize)>,
    in_flight: usize,
    max_in_flight: usize,
}

/// A [`BytesSink`] that logs every call and can take its time over each write, like a sink
/// copying into device memory
struct RecordingSink {
    bytes: BytesSink,
    log: Mutex<Recorded>,
    delay: Duration,
}

impl RecordingSink {
    fn new(delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            bytes: BytesSink::new(1 << 30),
            log: Mutex::default(),
            delay,
        })
    }

    fn prepared(&self) -> Vec<ObjectLen> {
        self.log.lock().unwrap().prepared.clone()
    }

    fn writes_at(&self, offset: u64) -> usize {
        let log = self.log.lock().unwrap();
        log.writes.iter().filter(|(at, _)| *at == offset).count()
    }
}

impl RangeSink for RecordingSink {
    async fn prepare(&self, len: ObjectLen) -> io::Result<()> {
        self.log.lock().unwrap().prepared.push(len);
        self.bytes.prepare(len).await
    }

    async fn write_at(&self, offset: u64, data: Bytes) -> io::Result<()> {
        {
            let mut log = self.log.lock().unwrap();
            log.writes.push((offset, data.len()));
            log.in_flight += 1;
            log.max_in_flight = log.max_in_flight.max(log.in_flight);
        }
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let written = self.bytes.write_at(offset, data).await;
        self.log.lock().unwrap().in_flight -= 1;
        written
    }
}

async fn into_bytes(fetcher: &Fetcher, job: &SinkJob) -> eyre::Result<(SinkReport, Bytes)> {
    let sink = Arc::new(BytesSink::new(1 << 30));
    let report = fetcher.download_to_sink(job, sink.clone()).await?;
    Ok((report, sink.take()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_ranges_fill_a_memory_sink_exactly() {
    let server = TestServer::start().await;
    let body = data(16 * CHUNK as usize + 123, 31);
    server.put(OBJ, body.clone(), Some(ETAG));
    let (fetcher, _) = fetcher(config());

    let (report, bytes) = into_bytes(&fetcher, &job(&server.url(OBJ), SinkVerification::None))
        .await
        .unwrap();
    assert_eq!(bytes, body);
    assert_eq!(report.size, body.len() as u64);
    assert_eq!(report.chunks_total, 17);
    assert_eq!(report.retries, 0);
    assert_eq!(report.fetched_bytes, body.len() as u64);
    assert_eq!(report.verified, None);
    assert!(report.gcs.is_none());

    let gets = server.gets(OBJ);
    let starts: BTreeSet<u64> = gets.iter().map(|req| req.range().unwrap().0).collect();
    assert_eq!(starts, (0..17).map(|index| index * CHUNK).collect());
    assert_eq!(gets.len(), 17, "each range fetched once");
    assert!(
        gets.iter()
            .all(|req| req.headers.get("if-match").map(String::as_str) == Some(ETAG)),
        "every range is pinned to the probed ETag"
    );
    assert!(server.state.lock().unwrap().max_inflight <= 8);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blake3_matches_and_a_corrupted_byte_fails_ranged_and_whole() {
    let server = TestServer::start().await;
    let body = data(6 * CHUNK as usize + 7, 32);
    server.put(OBJ, body.clone(), Some(ETAG));
    server.put("/plain.bin", body.clone(), None);
    server
        .state
        .lock()
        .unwrap()
        .ignore_range
        .insert("/plain.bin".into());
    let mut corrupted = body.clone();
    corrupted[4 * CHUNK as usize + 17] ^= 1;
    let (fetcher, _) = fetcher(config());

    for (path, chunks) in [(OBJ, 7), ("/plain.bin", 0)] {
        let (report, bytes) = into_bytes(&fetcher, &job(&server.url(path), blake(&body)))
            .await
            .unwrap();
        assert_eq!(bytes, body, "{path}");
        assert_eq!(report.chunks_total, chunks, "{path}");
        assert_eq!(report.verified, Some(Blake3Hex::digest(&body)), "{path}");

        let err = into_bytes(&fetcher, &job(&server.url(path), blake(&corrupted)))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("does not match its blake3"),
            "{path}: {err:#}"
        );
    }

    // a SHA-256 cannot be checked on bytes that are never read back
    let sha = Verification::Digest(ExpectedDigest::Sha256(Sha256Hex::digest(&body)));
    let err = SinkVerification::try_from(sha).unwrap_err();
    assert!(err.to_string().contains("SHA-256"), "{err}");
    let blake3 = Verification::Digest(ExpectedDigest::Blake3(Blake3Hex::digest(&body)));
    assert_eq!(
        SinkVerification::try_from(blake3).unwrap(),
        blake(&body),
        "a file download's BLAKE3 carries over"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mid_chunk_failures_resume_and_broken_complete_chunks_rewind() {
    let server = TestServer::start().await;
    let body = data(8 * CHUNK as usize + 99, 33);
    server.put(OBJ, body.clone(), Some(ETAG));
    // every byte of chunk 2 arrives, then the chunked body breaks before its last chunk
    server.fault(OBJ, Some(2 * CHUNK), Fault::UnterminatedChunked, 1);
    server.fault(OBJ, Some(3 * CHUNK), Fault::DropAfter(10_000), 1);
    server.fault(
        OBJ,
        Some(6 * CHUNK),
        Fault::Status {
            status: 503,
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
    let mut transport = transport_config();
    transport.stall_timeout = Duration::from_millis(300);
    let (fetcher, events) = fetcher_on(transport, config());
    let sink = RecordingSink::new(Duration::ZERO);

    let report = fetcher
        .download_to_sink(&job(&server.url(OBJ), blake(&body)), sink.clone())
        .await
        .unwrap();
    assert_eq!(sink.bytes.take(), body);
    assert_eq!(report.verified, Some(Blake3Hex::digest(&body)));
    assert_eq!(report.retries, 4, "{report:?}");
    assert_eq!(sink.prepared(), [ObjectLen::Known(body.len() as u64)]);

    let ranges: Vec<(u64, u64)> = server.gets(OBJ).iter().filter_map(Logged::range).collect();
    let chunk3 = (3 * CHUNK, 4 * CHUNK - 1);
    assert!(
        ranges.iter().any(|(start, end)| *start > chunk3.0
            && *start <= chunk3.0 + 10_000
            && *end == chunk3.1),
        "the dropped range resumed mid-way: {ranges:?}"
    );
    assert!(
        ranges
            .iter()
            .any(|(start, end)| *start > 7 * CHUNK && *end == 8 * CHUNK - 1),
        "the stalled range resumed mid-way: {ranges:?}"
    );
    let chunk2: Vec<&(u64, u64)> = ranges
        .iter()
        .filter(|(start, _)| (2 * CHUNK..3 * CHUNK).contains(start))
        .collect();
    assert_eq!(
        chunk2,
        [&(2 * CHUNK, 3 * CHUNK - 1); 2],
        "the broken range was fetched again from its start"
    );
    assert_eq!(
        sink.writes_at(2 * CHUNK),
        2,
        "the rewound range overwrote its own bytes"
    );
    assert_eq!(
        sink.writes_at(3 * CHUNK),
        1,
        "a resumed range is not rewritten"
    );
    assert!(
        events.lock().unwrap().iter().any(|e| e.contains("stalled")),
        "{events:?}"
    );

    // a server that always breaks after the last byte runs out of retries instead of looping
    server.fault(OBJ, Some(CHUNK), Fault::UnterminatedChunked, usize::MAX);
    let err = into_bytes(&fetcher, &job(&server.url(OBJ), SinkVerification::None))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("gave up"), "{err:#}");
}

/// Serves one object with chunked transfer encoding and no length, refusing `HEAD` and
/// ignoring `Range`, so a download can only stream it without knowing its size. When
/// `short_first` is `Some(n)`, the first `GET` cleanly ends after `n` bytes so a caller
/// that supplied the expected size must retry it
async fn unknown_length_server(body: Bytes, short_first: Option<usize>) -> String {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let gets = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let body = body.clone();
            let gets = gets.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                while !request.ends_with(b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }
                if request.starts_with(b"HEAD") {
                    let _ = socket
                        .write_all(b"HTTP/1.1 405 Method Not Allowed\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                        .await;
                    return;
                }
                let attempt = gets.fetch_add(1, Ordering::SeqCst);
                let payload = match short_first {
                    Some(n) if attempt == 0 => &body[..n.min(body.len())],
                    _ => &body[..],
                };
                let mut reply =
                    b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n"
                        .to_vec();
                for piece in payload.chunks(7_000) {
                    reply.extend_from_slice(format!("{:x}\r\n", piece.len()).as_bytes());
                    reply.extend_from_slice(piece);
                    reply.extend_from_slice(b"\r\n");
                }
                reply.extend_from_slice(b"0\r\n\r\n");
                let _ = socket.write_all(&reply).await;
            });
        }
    });
    format!("http://{addr}/stream.bin")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whole_bodies_stream_into_the_sink() {
    let server = TestServer::start().await;
    let (fetcher, _) = fetcher(config());

    // a small object of known size is one GET without a probe or a range
    let small = data(10_000, 34);
    server.put("/small.bin", small.clone(), Some(ETAG));
    let sink = RecordingSink::new(Duration::ZERO);
    let mut small_job = job(&server.url("/small.bin"), blake(&small));
    small_job.size = Some(small.len() as u64);
    let report = fetcher
        .download_to_sink(&small_job, sink.clone())
        .await
        .unwrap();
    assert_eq!(sink.bytes.take(), small);
    assert_eq!(report.chunks_total, 0);
    assert_eq!(sink.prepared(), [ObjectLen::Known(10_000)]);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert!(requests[0].range().is_none());

    // a server without ranges streams the body, and a dropped body starts over from byte 0
    let body = data(3 * CHUNK as usize, 35);
    server.put("/norange.bin", body.clone(), None);
    server
        .state
        .lock()
        .unwrap()
        .ignore_range
        .insert("/norange.bin".into());
    server.fault("/norange.bin", None, Fault::DropAfter(1000), 1);
    let sink = RecordingSink::new(Duration::ZERO);
    let report = fetcher
        .download_to_sink(
            &job(&server.url("/norange.bin"), SinkVerification::None),
            sink.clone(),
        )
        .await
        .unwrap();
    assert_eq!(sink.bytes.take(), body);
    assert_eq!(report.retries, 1);
    assert_eq!(report.chunks_total, 0);
    let len = ObjectLen::Known(body.len() as u64);
    assert_eq!(sink.prepared(), [len, len], "the restart prepared again");
    assert_eq!(sink.writes_at(0), 2);
    // the range probe's 200 is streamed, then its retry asks for the whole body
    let gets = server.gets("/norange.bin");
    assert_eq!(gets.len(), 2);
    assert_eq!(gets[0].range(), Some((0, 0)));
    assert!(gets[1].range().is_none());

    // a body of unknown length arrives in order and its length comes back in the report
    let streamed = data(50_001, 36);
    let url = unknown_length_server(streamed.clone().into(), None).await;
    let sink = RecordingSink::new(Duration::ZERO);
    let report = fetcher
        .download_to_sink(&job(&url, blake(&streamed)), sink.clone())
        .await
        .unwrap();
    assert_eq!(sink.bytes.take(), streamed);
    assert_eq!(report.size, streamed.len() as u64);
    assert_eq!(report.verified, Some(Blake3Hex::digest(&streamed)));
    assert_eq!(sink.prepared(), [ObjectLen::Unknown]);

    // when the caller supplies the size of a large chunked body with no Content-Length, the sink
    // still sees Known(size) and a cleanly ended short first response is retried inside the loop
    let sized = data(2 * CHUNK as usize + 513, 37);
    let url = unknown_length_server(sized.clone().into(), Some(12_345)).await;
    let sink = RecordingSink::new(Duration::ZERO);
    let mut sized_job = job(&url, blake(&sized));
    sized_job.size = Some(sized.len() as u64);
    let report = fetcher
        .download_to_sink(&sized_job, sink.clone())
        .await
        .unwrap();
    assert_eq!(sink.bytes.take(), sized);
    assert_eq!(report.size, sized.len() as u64);
    assert_eq!(report.retries, 1);
    assert_eq!(report.verified, Some(Blake3Hex::digest(&sized)));
    let known = ObjectLen::Known(sized.len() as u64);
    assert_eq!(sink.prepared(), [known, known]);

    // an empty object prepares for nothing and still checks its digest
    server.put("/empty.bin", Vec::<u8>::new(), Some(ETAG));
    let sink = RecordingSink::new(Duration::ZERO);
    let report = fetcher
        .download_to_sink(&job(&server.url("/empty.bin"), blake(b"")), sink.clone())
        .await
        .unwrap();
    assert_eq!(report.size, 0);
    assert_eq!(sink.prepared(), [ObjectLen::Known(0)]);
    assert!(
        fetcher
            .download_to_sink(&job(&server.url("/empty.bin"), blake(b"x")), sink)
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_over_the_sink_limit_is_refused_before_any_byte_is_fetched() {
    let server = TestServer::start().await;
    server.put(OBJ, data(8 * CHUNK as usize, 37), Some(ETAG));
    let (fetcher, _) = fetcher(config());
    let sink = Arc::new(BytesSink::new(CHUNK));

    let err = fetcher
        .download_to_sink(&job(&server.url(OBJ), SinkVerification::None), sink)
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("limit"), "{err:#}");
    assert!(server.gets(OBJ).is_empty(), "only the HEAD probe was sent");
}

/// A generation-17 object pinned by its generation
fn pinned(key: &str) -> RemoteObject {
    let object = mock_gcs::job(key, Path::new("unused"), None).object;
    let identity = object.gcs().unwrap().0.clone();
    SourceResolver::default()
        .resolve_gcs(&identity, GcsSelection::Pinned("17".parse().unwrap()))
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gcs_generation_pinned_reads_check_the_whole_objects_crc32c() {
    let good = data(3 * CHUNK as usize + 7, 38);
    let other = data(good.len(), 39);
    let small = b"small-object".to_vec();
    let (good_body, small_body) = (good.clone(), small.clone());
    let server = mock_gcs::server(move |req| {
        if req.target.split_once('?').map(|(_, query)| query) != Some("generation=17") {
            return Some(crate::server::Reply::new(404, ""));
        }
        Some(match req.path() {
            "/bucket/good" => mock_gcs::object(req, &good_body, 17, Crc32c::of(&good_body)),
            // the stored checksum belongs to other bytes
            "/bucket/bad" => mock_gcs::object(req, &good_body, 17, Crc32c::of(&other)),
            "/bucket/small" => mock_gcs::object(req, &small_body, 17, Crc32c::of(&small_body)),
            _ => mock_gcs::object(req, &small_body, 17, Crc32c::of(b"not it")),
        })
    })
    .await;
    // the mock reader's transport with the parallel test settings
    let fetcher = Fetcher::with_transport(
        mock_gcs::reader(&server).transport().clone(),
        config(),
        blob_beam::engine::silent(),
    );

    let sink_job = |key: &str, size: Option<u64>| SinkJob {
        object: pinned(key),
        verification: SinkVerification::None,
        size,
    };
    let (report, bytes) = into_bytes(&fetcher, &sink_job("good", None)).await.unwrap();
    assert_eq!(bytes, good);
    assert_eq!(report.chunks_total, 4);
    let snapshot = report.gcs.expect("GCS evidence");
    assert_eq!(snapshot.generation().to_string(), "17");
    assert_eq!(snapshot.crc32c(), Crc32c::of(&good));
    let ranged = server
        .requests()
        .into_iter()
        .filter(|req| req.method == "GET" && req.range().is_some())
        .count();
    assert_eq!(ranged, 4);

    let err = into_bytes(&fetcher, &sink_job("bad", None))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("CRC32C mismatch"), "{err:#}");

    // a small object of known size is one pinned GET, checked the same way
    let (report, bytes) = into_bytes(&fetcher, &sink_job("small", Some(small.len() as u64)))
        .await
        .unwrap();
    assert_eq!(bytes, small);
    assert_eq!(report.chunks_total, 0);
    assert!(report.gcs.is_some());
    let err = into_bytes(&fetcher, &sink_job("small-bad", Some(small.len() as u64)))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("CRC32C"), "{err:#}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_downloads_share_one_budget_with_sink_backpressure() {
    let server = TestServer::start().await;
    let bodies: Vec<Vec<u8>> = (0..6)
        .map(|i| data(8 * CHUNK as usize + i * 1_001, 40 + i as u64))
        .collect();
    for (i, body) in bodies.iter().enumerate() {
        server.put(&format!("/many/{i}.bin"), body.clone(), Some(ETAG));
    }
    let (fetcher, _) = fetcher(config());

    let runs = bodies.iter().enumerate().map(|(i, body)| {
        let fetcher = fetcher.clone();
        let url = server.url(&format!("/many/{i}.bin"));
        let verification = blake(body);
        async move {
            // a slow sink, as one copying into device memory would be
            let sink = RecordingSink::new(Duration::from_millis(2));
            let report = fetcher
                .download_to_sink(&job(&url, verification), sink.clone())
                .await
                .unwrap();
            (report, sink)
        }
    });
    let done = futures::future::join_all(runs).await;
    for ((report, sink), body) in done.iter().zip(&bodies) {
        assert_eq!(sink.bytes.take(), *body);
        assert_eq!(report.chunks_total, (body.len() as u64).div_ceil(CHUNK));
        assert_eq!(report.retries, 0);
        // each worker waits for its write before reading on, so writes never outnumber workers
        let max = sink.log.lock().unwrap().max_in_flight;
        assert!((1..=4).contains(&max), "{max} writes in flight");
    }
    assert!(
        server.state.lock().unwrap().max_inflight <= 8,
        "every download shares the transport's 8 connections"
    );
    assert_eq!(
        server
            .requests()
            .iter()
            .filter(|req| req.method == "GET")
            .count(),
        bodies
            .iter()
            .map(|body| (body.len() as u64).div_ceil(CHUNK) as usize)
            .sum::<usize>(),
        "every range of every object fetched once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_megabyte_ranges_overlap_blake3_batches_and_recover_from_a_mid_range_drop() {
    let server = TestServer::start().await;
    // BLAKE3 range sizes must be powers of two; 4 MiB spans four 1 MiB hash batches per range
    let range_size = 4u64 << 20;
    let body = data((2 * range_size + 77_777) as usize, 49);
    server.put(OBJ, body.clone(), Some(ETAG));
    // drop range 0 after more than one 1 MiB hash batch so HashLane waits on a busy batch and
    // resumes cleanly mid-range
    server.fault(OBJ, Some(0), Fault::DropAfter((1 << 20) + 250_000), 1);

    let mut cfg = config();
    cfg.chunk_size = std::num::NonZeroU64::new(range_size).unwrap();
    cfg.concurrency = std::num::NonZeroUsize::new(2).unwrap();
    let (fetcher, _) = fetcher(cfg);

    let (report, bytes) = into_bytes(&fetcher, &job(&server.url(OBJ), blake(&body)))
        .await
        .unwrap();
    assert_eq!(bytes, body);
    assert_eq!(report.chunks_total, 3);
    assert_eq!(report.retries, 1);
    assert_eq!(report.verified, Some(Blake3Hex::digest(&body)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_write_cancels_siblings_without_retrying_or_calling_after_return() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct FailingSink {
        entered: Arc<AtomicUsize>,
        dropped_pending: Arc<AtomicUsize>,
        failed_once: AtomicBool,
        closed: AtomicBool,
        after_close: AtomicUsize,
        gate: tokio::sync::Notify,
    }

    struct DropCounter(Arc<AtomicUsize>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl RangeSink for FailingSink {
        async fn prepare(&self, _len: ObjectLen) -> io::Result<()> {
            if self.closed.load(Ordering::SeqCst) {
                self.after_close.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }

        async fn write_at(&self, _offset: u64, _data: Bytes) -> io::Result<()> {
            if self.closed.load(Ordering::SeqCst) {
                self.after_close.fetch_add(1, Ordering::SeqCst);
            }
            let n = self.entered.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // wait until at least one sibling is parked inside write_at, then fail
                self.gate.notified().await;
                self.failed_once.store(true, Ordering::SeqCst);
                return Err(io::Error::other("device buffer fault"));
            }
            self.gate.notify_one();
            let _dropped = DropCounter(self.dropped_pending.clone());
            std::future::pending::<io::Result<()>>().await
        }
    }

    let server = TestServer::start().await;
    let body = data(12 * CHUNK as usize, 50);
    server.put(OBJ, body, Some(ETAG));
    let (fetcher, _) = fetcher(config());

    let sink = Arc::new(FailingSink {
        entered: Arc::new(AtomicUsize::new(0)),
        dropped_pending: Arc::new(AtomicUsize::new(0)),
        failed_once: AtomicBool::new(false),
        closed: AtomicBool::new(false),
        after_close: AtomicUsize::new(0),
        gate: tokio::sync::Notify::new(),
    });

    let err = fetcher
        .download_to_sink(&job(&server.url(OBJ), SinkVerification::None), sink.clone())
        .await
        .unwrap_err();
    sink.closed.store(true, Ordering::SeqCst);
    assert!(
        format!("{err:#}").contains("device buffer fault"),
        "{err:#}"
    );
    assert!(sink.failed_once.load(Ordering::SeqCst));
    assert!(
        sink.dropped_pending.load(Ordering::SeqCst) >= 1,
        "at least one waiting sibling write_at future must be cancelled before return"
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        sink.after_close.load(Ordering::SeqCst),
        0,
        "no sink calls may occur after download_to_sink returns"
    );
    assert!(
        server.gets(OBJ).len() <= 12,
        "sink write error must not be retried"
    );
}

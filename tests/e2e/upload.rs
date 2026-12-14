//! `Uploader` against the mock S3: assembled bytes and checksum headers, single PUT and
//! multipart thresholds, ranges, a source changed mid-upload, write faults, ambiguous replies
//! proved with HEAD, conditional writes, the 409 restart, the `InvalidPart` reconcile, budget
//! refusals and abort on fatal errors

use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use blob_beam::checksum::Crc64Nvme;
use blob_beam::retry::RetryPolicy;
use blob_beam::s3proto::ChecksumType;
use blob_beam::source::{Addressing, S3Auth, S3Endpoint};
use blob_beam::transport::{Transport, TransportConfig};
use blob_beam::upload::{
    ChecksumMode, Confirmation, ContentDigest, LocalRange, ObjectMetadata, Overwrite, PartSize,
    PayloadSigning, PreparedUpload, ReadMode, S3ObjectTarget, S3Provider, SinglePutMax, StateDir,
    UploadBudget, UploadConfig, UploadJob, UploadLeftOpen, UploadMethod, UploadOutcome,
    UploadReport, UploadSource, Uploader,
};

use crate::crc64::{crc64nvme, to_header};
use crate::mock_s3::{Fault, MockS3, Op};
use crate::support::{data, transport_config};
use crate::write::{REGION, credentials, signer};
use sha2::{Digest, Sha256};

pub const MIB: u64 = 1 << 20;

/// S3's minimum part, so multipart tests use a few of them
pub const PART: u64 = 5 * MIB;

/// A journal directory shared by tests that never look at their journals; every source lives
/// in its own temporary directory, so no two uploads share a journal
pub fn shared_state_dir() -> StateDir {
    StateDir::new(Path::new(env!("CARGO_TARGET_TMPDIR")).join("upload-journals")).unwrap()
}

pub fn target(mock: &MockS3, key: &str) -> S3ObjectTarget {
    S3ObjectTarget {
        endpoint: S3Endpoint::new(Some(&mock.base()), REGION, Addressing::PathStyle).unwrap(),
        bucket: "bucket".parse().unwrap(),
        key: key.parse().unwrap(),
        auth: S3Auth::SigV4(signer()),
        provider: S3Provider::Aws,
    }
}

pub fn config(memory: u64, single_put_max: u64) -> UploadConfig {
    config_in(shared_state_dir(), memory, single_put_max)
}

/// [`config`] with journals in `state_dir` and checkpoints every 20 ms
pub fn config_in(state_dir: StateDir, memory: u64, single_put_max: u64) -> UploadConfig {
    UploadConfig {
        budget: UploadBudget::new(memory, PartSize::new(PART).unwrap()).unwrap(),
        single_put_max: SinglePutMax::new(single_put_max).unwrap(),
        checksum: None,
        retry: RetryPolicy {
            max_retries: 4,
            base_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(50),
        },
        drop_page_cache: true,
        checkpoint_interval: Duration::from_millis(20),
        ..UploadConfig::new(state_dir)
    }
}

pub type Events = Arc<Mutex<Vec<String>>>;

pub fn uploader_on(transport: TransportConfig, config: UploadConfig) -> (Uploader, Events) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = events.clone();
    let uploader = Uploader::with_transport(
        Transport::new(transport).unwrap(),
        config,
        Arc::new(move |event| sink.lock().unwrap().push(event.to_string())),
    );
    (uploader, events)
}

/// Four 5 MiB buffers and a 1 MiB single-PUT limit
fn uploader() -> (Uploader, Events) {
    uploader_on(transport_config(), config(4 * PART, MIB))
}

pub fn source(dir: &Path, name: &str, len: u64, seed: u64) -> (PathBuf, Vec<u8>) {
    let path = dir.join(name);
    let bytes = data(usize::try_from(len).unwrap(), seed);
    std::fs::write(&path, &bytes).unwrap();
    (path, bytes)
}

pub fn job(path: &Path, target: S3ObjectTarget, overwrite: Overwrite) -> UploadJob {
    UploadJob {
        source: UploadSource::open(path).unwrap(),
        target: blob_beam::upload::UploadTarget::s3(target, overwrite),
        metadata: ObjectMetadata::new(),
        digest: ContentDigest::None,
    }
}

pub async fn run(uploader: &Uploader, job: UploadJob) -> UploadReport {
    let prepared = uploader.prepare(job).unwrap();
    uploader.upload(&prepared).await.unwrap()
}

pub fn uploaded(report: &UploadReport) -> (&str, Option<Crc64Nvme>, Confirmation) {
    match &report.outcome {
        UploadOutcome::Uploaded {
            etag,
            crc64nvme,
            confirmed_by,
            ..
        } => (etag.as_str(), *crc64nvme, *confirmed_by),
        other => panic!("expected Uploaded, got {other:?}"),
    }
}

pub fn joined(events: &Events) -> String {
    events.lock().unwrap().join("\n")
}

/// What a multipart upload of a file on a disk-backed file system reads with by default
pub const DIRECT_HERE: ReadMode = if cfg!(any(target_os = "linux", target_os = "macos")) {
    ReadMode::Direct
} else {
    ReadMode::Buffered
};

/// A temporary directory under Cargo's target directory rather than `TMPDIR`, which may be a
/// tmpfs that refuses direct reads; tests that expect [`DIRECT_HERE`] keep their files here
pub fn direct_dir() -> tempfile::TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_modes_follow_the_method_the_digest_the_range_and_the_config() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = direct_dir();
    let (path, bytes) = source(dir.path(), "a.bin", 2 * PART + 4_097, 7);
    let (uploader, _) = uploader();
    let prepare = |uploader: &Uploader, job: UploadJob| uploader.prepare(job).unwrap().read_mode();

    // a single PUT reads buffered
    let (small, _) = source(dir.path(), "small.bin", 1000, 8);
    let small = job(&small, target(&mock, "small"), Overwrite::Always);
    assert_eq!(prepare(&uploader, small.clone()), ReadMode::Buffered);
    assert_eq!(
        run(&uploader, small).await.read_mode,
        Some(ReadMode::Buffered)
    );

    // a BLAKE3 metadata digest hashes the file first, so the upload reads what that left
    // in the page cache
    let mut hashed = job(&path, target(&mock, "hashed"), Overwrite::Always);
    hashed.digest = ContentDigest::metadata("blake3").unwrap();
    assert_eq!(prepare(&uploader, hashed), ReadMode::Buffered);

    // a range that starts off the direct-I/O alignment reads buffered on Linux
    let range = LocalRange {
        offset: 1,
        len: 2 * PART,
    };
    let unaligned = UploadJob {
        source: UploadSource::open_range(&path, range).unwrap(),
        ..job(&path, target(&mock, "range"), Overwrite::Always)
    };
    let expected = if cfg!(target_os = "linux") {
        ReadMode::Buffered
    } else {
        DIRECT_HERE
    };
    assert_eq!(prepare(&uploader, unaligned.clone()), expected);
    let report = run(&uploader, unaligned).await;
    assert_eq!(report.read_mode, Some(expected));
    assert_eq!(
        mock.object("/bucket/range").unwrap().data,
        bytes[1..=usize::try_from(2 * PART).unwrap()]
    );

    // a range at an aligned offset ending off the alignment reads directly
    let range = LocalRange {
        offset: PART,
        len: PART + 4_097,
    };
    let aligned = UploadJob {
        source: UploadSource::open_range(&path, range).unwrap(),
        ..job(&path, target(&mock, "aligned"), Overwrite::Always)
    };
    let report = run(&uploader, aligned).await;
    assert_eq!(report.read_mode, Some(DIRECT_HERE));
    assert_eq!(
        mock.object("/bucket/aligned").unwrap().data,
        bytes[usize::try_from(PART).unwrap()..]
    );

    // and a config that asks for buffered reads gets them
    let state = tempfile::tempdir().unwrap();
    let buffered = Uploader::new(
        UploadConfig {
            read_mode: ReadMode::Buffered,
            ..config_in(StateDir::new(state.path()).unwrap(), 4 * PART, MIB)
        },
        blob_beam::upload::silent(),
    )
    .unwrap();
    let whole = job(&path, target(&mock, "whole"), Overwrite::Always);
    assert_eq!(prepare(&buffered, whole.clone()), ReadMode::Buffered);
    assert_eq!(prepare(&uploader, whole), DIRECT_HERE);
}

/// No upload ID ever reaches an event, error or report
pub fn assert_no_upload_id(text: &str) {
    assert!(!text.contains("mock-upload-"), "upload ID leaked: {text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipart_object_equals_the_source_with_exact_crc_headers() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = direct_dir();
    // an uneven last part: 5 MiB + 5 MiB + 123 bytes
    let (path, bytes) = source(dir.path(), "a.bin", 2 * PART + 123, 1);
    // parts 1 and 2 each wait for the other to arrive, so both are on the wire at once
    let part_1 = Arc::new(tokio::sync::Semaphore::new(0));
    let part_2 = Arc::new(tokio::sync::Semaphore::new(0));
    for (number, arrived, gate) in [(1, &part_1, &part_2), (2, &part_2, &part_1)] {
        mock.fault(
            Op::UploadPart,
            Some(number),
            Fault::WaitThen {
                arrived: Some(arrived.clone()),
                gate: gate.clone(),
                then: None,
            },
            1,
        );
    }
    let (uploader, events) = uploader();
    let mut job = job(&path, target(&mock, "dir/a b.bin"), Overwrite::Always);
    job.metadata.insert("Run", "p1 test").unwrap();
    let prepared = uploader.prepare(job).unwrap();
    let UploadMethod::Multipart { plan } = prepared.method() else {
        panic!("expected multipart");
    };
    assert_eq!((plan.count(), plan.part_size()), (3, PART));
    assert_eq!(
        prepared.checksum(),
        blob_beam::upload::UploadChecksum::Crc64Nvme
    );
    // parts read around the page cache, the 123-byte tail as a whole block (on a temporary
    // directory that is not tmpfs)
    assert_eq!(prepared.read_mode(), DIRECT_HERE);
    let report = uploader.upload(&prepared).await.unwrap();
    assert_eq!(report.read_mode, Some(DIRECT_HERE));

    let stored = mock.object("/bucket/dir/a%20b.bin").unwrap();
    assert_eq!(stored.data, bytes, "the assembled object is the source");
    let whole = crc64nvme(&bytes);
    assert_eq!(stored.crc64nvme, Some(whole));
    assert_eq!(stored.checksum_type.as_deref(), Some("FULL_OBJECT"));
    let (etag, crc, confirmed_by) = uploaded(&report);
    assert_eq!(etag, stored.etag);
    assert_eq!(crc.map(Crc64Nvme::value), Some(whole));
    assert_eq!(confirmed_by, Confirmation::Reply);
    let UploadOutcome::Uploaded { version_id, .. } = &report.outcome else {
        unreachable!()
    };
    assert_eq!(version_id.as_ref().unwrap().as_str(), stored.version_id);
    assert_eq!(report.size, bytes.len() as u64);
    assert_eq!(report.sent_bytes, bytes.len() as u64);
    assert_eq!(report.confirmed_bytes, bytes.len() as u64);
    assert_eq!(
        (report.retries, report.restarts, report.resent_parts),
        (0, 0, 0)
    );

    // the exact header set on the wire
    let create = &mock.requests_of(Op::CreateMultipartUpload)[0];
    assert_eq!(create.headers["x-amz-checksum-algorithm"], "CRC64NVME");
    assert_eq!(create.headers["x-amz-checksum-type"], "FULL_OBJECT");
    assert_eq!(create.headers["x-amz-meta-run"], "p1 test");
    let marker = create.headers["x-amz-meta-blob-beam-write"].clone();
    assert_eq!(marker.len(), 36);
    let parts = mock.requests_of(Op::UploadPart);
    assert_eq!(parts.len(), 3);
    for part in &parts {
        let number: usize = part
            .target
            .split("partNumber=")
            .nth(1)
            .unwrap()
            .split('&')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let start = (number - 1) * PART as usize;
        let end = (start + PART as usize).min(bytes.len());
        assert_eq!(
            part.headers["x-amz-checksum-crc64nvme"],
            to_header(crc64nvme(&bytes[start..end])),
            "part {number}"
        );
        assert_eq!(part.headers["x-amz-content-sha256"], "UNSIGNED-PAYLOAD");
        assert!(!part.headers.contains_key("x-amz-sdk-checksum-algorithm"));
    }
    let complete = &mock.requests_of(Op::CompleteMultipartUpload)[0];
    assert_eq!(
        complete.headers["x-amz-checksum-crc64nvme"],
        to_header(whole)
    );
    assert_eq!(complete.headers["x-amz-checksum-type"], "FULL_OBJECT");
    // parts of one object went out together
    assert!(mock.state.lock().unwrap().max_inflight >= 2);

    // HEAD reports the same object, marker included
    let blob_beam::upload::ObjectInfo::S3(info) = uploader
        .head(&blob_beam::upload::ObjectTarget::S3(target(
            &mock,
            "dir/a b.bin",
        )))
        .await
        .unwrap()
        .into_found()
        .unwrap()
    else {
        unreachable!()
    };
    assert_eq!(info.size, bytes.len() as u64);
    assert_eq!(info.etag.as_str(), stored.etag);
    assert_eq!(info.crc64nvme.map(Crc64Nvme::value), Some(whole));
    assert_eq!(info.checksum_type, Some(ChecksumType::FullObject));
    assert_eq!(info.metadata["run"], "p1 test");
    assert_eq!(info.write_marker().unwrap().as_str(), marker);
    let head = mock.requests_of(Op::HeadObject).pop().unwrap();
    assert_eq!(head.headers["x-amz-checksum-mode"], "ENABLED");
    assert!(
        uploader
            .head(&blob_beam::upload::ObjectTarget::S3(target(
                &mock, "missing"
            )))
            .await
            .unwrap()
            .into_option()
            .unwrap()
            .is_none()
    );
    assert!(events.lock().unwrap().is_empty(), "{}", joined(&events));
    assert_no_upload_id(&serde_json::to_string(&report).unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_put_and_multipart_follow_the_thresholds_and_the_budget() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let limit = 6 * MIB;
    let (uploader, _) = uploader_on(transport_config(), config(4 * PART, limit));
    let method = |prepared: &PreparedUpload| match prepared.method() {
        UploadMethod::Single => 1,
        UploadMethod::Sharded { .. }
        | UploadMethod::Resumable { .. }
        | UploadMethod::Composed { .. } => {
            panic!("unexpected GCS job")
        }
        UploadMethod::Multipart { plan } => u32::from(plan.count()),
    };

    // exactly the limit: one PutObject with the CRC and no checksum type
    let (at, at_bytes) = source(dir.path(), "at.bin", limit, 2);
    let prepared = uploader
        .prepare(job(&at, target(&mock, "at"), Overwrite::Always))
        .unwrap();
    assert_eq!(method(&prepared), 1);
    let report = uploader.upload(&prepared).await.unwrap();
    assert_eq!(mock.object("/bucket/at").unwrap().data, at_bytes);
    assert_eq!(uploaded(&report).1.unwrap().value(), crc64nvme(&at_bytes));
    let put = mock.requests_of(Op::PutObject).pop().unwrap();
    assert_eq!(
        put.headers["x-amz-checksum-crc64nvme"],
        to_header(crc64nvme(&at_bytes))
    );
    assert!(!put.headers.contains_key("x-amz-checksum-type"));
    assert!(put.headers.contains_key("x-amz-meta-blob-beam-write"));
    assert!(mock.requests_of(Op::CreateMultipartUpload).is_empty());

    // one byte over: two parts
    let (over, over_bytes) = source(dir.path(), "over.bin", limit + 1, 3);
    let prepared = uploader
        .prepare(job(&over, target(&mock, "over"), Overwrite::Always))
        .unwrap();
    assert_eq!(method(&prepared), 2);
    uploader.upload(&prepared).await.unwrap();
    assert_eq!(mock.object("/bucket/over").unwrap().data, over_bytes);

    // an empty file is one empty PutObject
    let (empty, _) = source(dir.path(), "empty.bin", 0, 4);
    let report = run(
        &uploader,
        job(&empty, target(&mock, "empty"), Overwrite::Always),
    )
    .await;
    assert!(mock.object("/bucket/empty").unwrap().data.is_empty());
    assert_eq!(uploaded(&report).1.unwrap().value(), 0);

    // under the PUT limit but over the memory budget: multipart instead of waiting forever
    let (tight, _) = uploader_on(transport_config(), config(PART, limit));
    let prepared = tight
        .prepare(job(&at, target(&mock, "tight"), Overwrite::Always))
        .unwrap();
    assert_eq!(method(&prepared), 2);
    assert_eq!(prepared.workers(), 1);
    tight.upload(&prepared).await.unwrap();
    assert_eq!(mock.object("/bucket/tight").unwrap().data, at_bytes);

    // checksums off: no checksum header anywhere
    let mut plain_config = config(4 * PART, limit);
    plain_config.checksum = Some(ChecksumMode::None);
    let (plain, _) = uploader_on(transport_config(), plain_config);
    let report = run(
        &plain,
        job(&over, target(&mock, "plain"), Overwrite::Always),
    )
    .await;
    assert_eq!(uploaded(&report).1, None);
    assert_eq!(mock.object("/bucket/plain").unwrap().data, over_bytes);
    for request in mock
        .requests()
        .iter()
        .filter(|r| r.target.contains("/plain"))
    {
        assert!(
            !request
                .headers
                .keys()
                .any(|name| name.starts_with("x-amz-checksum")),
            "{request:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_source_uploads_only_its_bytes() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "big.bin", 4 * PART, 5);
    let (uploader, _) = uploader();
    let range = LocalRange {
        offset: 3 * MIB + 7,
        len: 2 * PART + 11,
    };
    let job = UploadJob {
        source: UploadSource::open_range(&path, range).unwrap(),
        target: blob_beam::upload::UploadTarget::s3(
            target(&mock, "range.part-0002"),
            Overwrite::Always,
        ),
        metadata: ObjectMetadata::new(),
        digest: ContentDigest::None,
    };
    let report = run(&uploader, job).await;
    let slice = &bytes[3 * MIB as usize + 7..][..(2 * PART + 11) as usize];
    let stored = mock.object("/bucket/range.part-0002").unwrap();
    assert_eq!(stored.data, slice);
    assert_eq!(stored.crc64nvme, Some(crc64nvme(slice)));
    assert_eq!((report.offset, report.size), (3 * MIB + 7, 2 * PART + 11));

    let past = LocalRange {
        offset: 4 * PART - 10,
        len: 11,
    };
    let err = UploadSource::open_range(&path, past).unwrap_err();
    assert!(format!("{err:#}").contains("past the end"), "{err:#}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_changed_mid_upload_is_fatal_and_aborts() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, _) = source(dir.path(), "changing.bin", 2 * PART + 5, 6);
    // part 1 is held up while the file is rewritten in place, same size
    mock.fault(
        Op::UploadPart,
        Some(1),
        Fault::DelayResponse(Duration::from_millis(800)),
        1,
    );
    let (uploader, _) = uploader();
    let prepared = uploader
        .prepare(job(&path, target(&mock, "changing"), Overwrite::Always))
        .unwrap();
    let writer = path.clone();
    let rewrite = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&writer)
            .unwrap();
        file.write_all_at(b"changed", 1000).unwrap();
    });
    let err = uploader.upload(&prepared).await.unwrap_err();
    rewrite.await.unwrap();
    let message = format!("{err:#}");
    assert!(message.contains("changed during the upload"), "{message}");
    assert!(message.contains("aborted"), "{message}");
    assert_no_upload_id(&message);
    assert!(mock.requests_of(Op::CompleteMultipartUpload).is_empty());
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert_eq!(mock.open_uploads(), 0);
    assert!(mock.object("/bucket/changing").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_dropped_mid_part_is_retried_and_the_object_is_exact() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "drop.bin", 2 * PART + 77, 7);
    mock.fault(Op::UploadPart, Some(2), Fault::DropMidBody(1 << 20), 1);
    let (uploader, events) = uploader();
    let report = run(
        &uploader,
        job(&path, target(&mock, "drop"), Overwrite::Always),
    )
    .await;
    assert_eq!(mock.object("/bucket/drop").unwrap().data, bytes);
    assert_eq!(report.retries, 1);
    assert!(report.sent_bytes > bytes.len() as u64);
    assert_eq!(report.confirmed_bytes, bytes.len() as u64);
    let events = joined(&events);
    assert!(events.contains("UploadPart 2"), "{events}");
    assert_no_upload_id(&events);
    assert_eq!(mock.requests_of(Op::UploadPart).len(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_part_is_retried() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "stall.bin", PART + 9, 8);
    // the stall timeout covers every request of the upload, so it stays long enough that no
    // request answered normally reaches it on a loaded machine; at about thirteen runnable
    // threads per core, 5 s also retried slow but healthy requests
    let transport = TransportConfig {
        stall_timeout: Duration::from_secs(20),
        ..transport_config()
    };
    let pause = 12 * transport.stall_timeout;
    mock.fault(
        Op::UploadPart,
        Some(1),
        Fault::StallBody {
            after: 256 * 1024,
            pause,
        },
        1,
    );
    let (uploader, events) = uploader_on(transport, config(4 * PART, MIB));
    let report = run(
        &uploader,
        job(&path, target(&mock, "stall"), Overwrite::Always),
    )
    .await;
    assert_eq!(mock.object("/bucket/stall").unwrap().data, bytes);
    assert_eq!(report.retries, 1);
    let part_1 = mock
        .requests_of(Op::UploadPart)
        .into_iter()
        .filter(|request| request.target.contains("partNumber=1&"))
        .count();
    assert_eq!(part_1, 2, "the stalled part was sent again once");
    let events = joined(&events);
    assert!(events.contains("stalled"), "{events}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_down_waits_for_retry_after() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "slow.bin", PART + 3, 9);
    mock.fault(
        Op::UploadPart,
        Some(2),
        Fault::Reply {
            status: 503,
            headers: vec![("Retry-After".into(), "1".into())],
            body: "<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>".into(),
        },
        1,
    );
    let (uploader, events) = uploader();
    let started = Instant::now();
    let report = run(
        &uploader,
        job(&path, target(&mock, "slow"), Overwrite::Always),
    )
    .await;
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(mock.object("/bucket/slow").unwrap().data, bytes);
    assert_eq!(report.retries, 1);
    let events = joined(&events);
    assert!(events.contains("retry 1 in 1.0s"), "{events}");
    assert!(events.contains("SlowDown"), "{events}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn complete_answering_200_with_internal_error_is_retried() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "c.bin", PART + 1, 10);
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::Reply {
            status: 200,
            headers: Vec::new(),
            body: format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n{}<Error><Code>InternalError</Code><Message>We encountered an internal error.</Message><RequestId>R1</RequestId></Error>",
                " \n".repeat(50)
            ),
        },
        1,
    );
    let (uploader, events) = uploader();
    let report = run(&uploader, job(&path, target(&mock, "c"), Overwrite::Always)).await;
    let (etag, _, confirmed_by) = uploaded(&report);
    let stored = mock.object("/bucket/c").unwrap();
    assert_eq!(stored.data, bytes);
    assert_eq!(etag, stored.etag);
    assert_eq!(confirmed_by, Confirmation::Reply);
    assert_eq!(mock.requests_of(Op::CompleteMultipartUpload).len(), 2);
    assert!(joined(&events).contains("InternalError"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_complete_reply_is_proved_with_head() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "lost.bin", PART + 2, 11);
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::LoseResponse { clobber: false },
        1,
    );
    let (uploader, events) = uploader();
    let report = run(
        &uploader,
        job(&path, target(&mock, "lost"), Overwrite::Always),
    )
    .await;
    let (etag, crc, confirmed_by) = uploaded(&report);
    let stored = mock.object("/bucket/lost").unwrap();
    assert_eq!(stored.data, bytes);
    assert_eq!(etag, stored.etag);
    assert_eq!(crc.unwrap().value(), crc64nvme(&bytes));
    assert_eq!(confirmed_by, Confirmation::Head);
    // the retry met NoSuchUpload, then HEAD in checksum mode settled it
    assert_eq!(mock.requests_of(Op::CompleteMultipartUpload).len(), 2);
    let head = mock.requests_of(Op::HeadObject).pop().unwrap();
    assert_eq!(head.headers["x-amz-checksum-mode"], "ENABLED");
    let events = joined(&events);
    assert!(events.contains("checking"), "{events}");
    assert_no_upload_id(&events);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_complete_reply_with_another_writers_marker_is_unknown() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, _) = source(dir.path(), "clobber.bin", PART + 2, 12);
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::LoseResponse { clobber: true },
        1,
    );
    let (uploader, _) = uploader();
    let report = run(
        &uploader,
        job(&path, target(&mock, "clobber"), Overwrite::Always),
    )
    .await;
    let UploadOutcome::Unknown { reason } = &report.outcome else {
        panic!("expected Unknown, got {:?}", report.outcome);
    };
    assert!(reason.contains("another write's marker"), "{reason}");
    assert_no_upload_id(reason);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_conditional_put_reply_is_proved_with_head() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "small.bin", 4096, 13);
    mock.fault(
        Op::PutObject,
        None,
        Fault::LoseResponse { clobber: false },
        1,
    );
    let (uploader, _) = uploader();
    let report = run(
        &uploader,
        job(&path, target(&mock, "small"), Overwrite::IfAbsent),
    )
    .await;
    // the retry got 412 from its own first attempt; HEAD shows the marker, size and CRC
    let (etag, _, confirmed_by) = uploaded(&report);
    assert_eq!(confirmed_by, Confirmation::Head);
    let stored = mock.object("/bucket/small").unwrap();
    assert_eq!(
        (stored.data.as_ref(), etag),
        (&bytes[..], stored.etag.as_str())
    );
    let puts = mock.requests_of(Op::PutObject);
    assert_eq!(puts.len(), 2);
    assert!(puts.iter().all(|put| put.headers["if-none-match"] == "*"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditions_on_an_existing_key() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let existing = mock.put_object("/bucket/taken", b"theirs");
    let (small, small_bytes) = source(dir.path(), "small.bin", 100, 14);
    let (large, _) = source(dir.path(), "large.bin", PART + 5, 15);
    let (uploader, _) = uploader();

    // if-absent: a conflict for one PUT and for multipart, which also aborts its upload
    let report = run(
        &uploader,
        job(&small, target(&mock, "taken"), Overwrite::IfAbsent),
    )
    .await;
    assert_eq!(report.outcome, UploadOutcome::Conflict);
    let report = run(
        &uploader,
        job(&large, target(&mock, "taken"), Overwrite::IfAbsent),
    )
    .await;
    assert_eq!(report.outcome, UploadOutcome::Conflict);
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert_eq!(mock.open_uploads(), 0);
    assert_eq!(mock.object("/bucket/taken").unwrap().data, &b"theirs"[..]);
    // the condition rides only on PutObject and Complete, never on Create
    let create = &mock.requests_of(Op::CreateMultipartUpload)[0];
    assert!(!create.headers.contains_key("if-none-match"));
    assert_eq!(
        mock.requests_of(Op::CompleteMultipartUpload)[0].headers["if-none-match"],
        "*"
    );

    // if-match: the wrong ETag and a missing key are conflicts, the right one replaces
    let wrong = Overwrite::IfMatch("\"nope\"".parse().unwrap());
    let report = run(
        &uploader,
        job(&small, target(&mock, "taken"), wrong.clone()),
    )
    .await;
    assert_eq!(report.outcome, UploadOutcome::Conflict);
    let report = run(&uploader, job(&small, target(&mock, "absent"), wrong)).await;
    assert_eq!(report.outcome, UploadOutcome::Conflict);
    let right = Overwrite::IfMatch(existing.etag.parse().unwrap());
    let report = run(&uploader, job(&small, target(&mock, "taken"), right)).await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/taken").unwrap().data, small_bytes);

    // a provider without known conditional writes is refused before anything is sent
    let mut other = target(&mock, "other");
    other.provider = S3Provider::Other;
    let err = uploader
        .prepare(job(&small, other, Overwrite::IfAbsent))
        .unwrap_err();
    assert!(format!("{err:#}").contains("conditional writes"), "{err:#}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_409_on_complete_restarts_with_a_new_upload() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "r.bin", PART + 8, 16);
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::Reply {
            status: 409,
            headers: Vec::new(),
            body: "<Error><Code>ConditionalRequestConflict</Code><Message>A conflicting operation occurred.</Message></Error>".into(),
        },
        1,
    );
    // a writer without s3:ListBucket gets 403 for HEAD of a missing key; the restart goes on
    // and the condition on the next Complete decides
    mock.fault(
        Op::HeadObject,
        None,
        Fault::Reply {
            status: 403,
            headers: Vec::new(),
            body: String::new(),
        },
        1,
    );
    let (uploader, events) = uploader();
    let report = run(
        &uploader,
        job(&path, target(&mock, "r"), Overwrite::IfAbsent),
    )
    .await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/r").unwrap().data, bytes);
    assert_eq!(report.restarts, 1);
    assert_eq!(mock.requests_of(Op::HeadObject).len(), 1);
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 2);
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert_eq!(mock.requests_of(Op::UploadPart).len(), 4);
    assert_eq!(mock.open_uploads(), 0);
    let events = joined(&events);
    assert!(events.contains("restarting"), "{events}");
    assert_no_upload_id(&events);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_part_is_reconciled_with_list_parts() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "ip.bin", 2 * PART + 1, 17);
    // part 2 lands, but its reply names another ETag, so Complete says InvalidPart
    mock.fault(Op::UploadPart, Some(2), Fault::WrongETag, 1);
    // a store whose error message quotes the upload ID
    mock.fault(
        Op::ListParts,
        None,
        Fault::Reply {
            status: 503,
            headers: Vec::new(),
            body: "<Error><Code>ServiceUnavailable</Code><Message>Upload mock-upload-1.x_y is busy</Message></Error>".into(),
        },
        1,
    );
    let (uploader, events) = uploader();
    let report = run(
        &uploader,
        job(&path, target(&mock, "ip"), Overwrite::Always),
    )
    .await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/ip").unwrap().data, bytes);
    assert_eq!(report.resent_parts, 1);
    assert_eq!(mock.requests_of(Op::ListParts).len(), 2);
    let resent: Vec<_> = mock
        .requests_of(Op::UploadPart)
        .into_iter()
        .filter(|part| part.target.contains("partNumber=2&"))
        .collect();
    assert_eq!(resent.len(), 2);
    assert_eq!(mock.requests_of(Op::CompleteMultipartUpload).len(), 2);
    let events = joined(&events);
    assert!(events.contains("resending 1 parts"), "{events}");
    assert!(events.contains("Upload <upload-id> is busy"), "{events}");
    assert_no_upload_id(&events);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn infeasible_plans_are_refused_at_prepare() {
    let mock = MockS3::start(None, REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let err = UploadBudget::new(4 * MIB, PartSize::new(PART).unwrap()).unwrap_err();
    assert!(format!("{err:#}").contains("cannot hold one"), "{err:#}");
    assert!(PartSize::new(PART - 1).is_err());

    // 10,000 parts of 5 MiB plus one byte needs 6 MiB parts, more than a 5 MiB budget
    let path = dir.path().join("sparse.bin");
    let file = std::fs::File::create(&path).unwrap();
    file.set_len(10_000 * PART + 1).unwrap();
    let (uploader, _) = uploader_on(transport_config(), config(PART, MIB));
    let err = uploader
        .prepare(job(&path, target(&mock, "huge"), Overwrite::Always))
        .unwrap_err();
    assert!(format!("{err:#}").contains("memory budget"), "{err:#}");
    // with room for the larger part it plans 8,334 parts of 6 MiB
    let (roomy, _) = uploader_on(transport_config(), config(2 * PART, MIB));
    let prepared = roomy
        .prepare(job(&path, target(&mock, "huge"), Overwrite::Always))
        .unwrap();
    let UploadMethod::Multipart { plan } = prepared.method() else {
        panic!("expected multipart");
    };
    assert_eq!((plan.count(), plan.part_size()), (8334, 6 * MIB));
    assert!(mock.requests().is_empty(), "prepare sends nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fatal_part_error_aborts_the_upload() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, _) = source(dir.path(), "denied.bin", 3 * PART, 18);
    // guarantee part 1 is already on the wire before part 2 returns 403, so abort must wait
    // out part 1's 400ms response delay instead of racing it
    let part1_on_wire = Arc::new(tokio::sync::Semaphore::new(0));
    let open = Arc::new(tokio::sync::Semaphore::new(1));
    mock.fault(
        Op::UploadPart,
        Some(1),
        Fault::WaitThen {
            arrived: Some(part1_on_wire.clone()),
            gate: open,
            then: Some(Box::new(Fault::DelayResponse(Duration::from_millis(400)))),
        },
        1,
    );
    mock.fault(
        Op::UploadPart,
        Some(2),
        Fault::WaitThen {
            arrived: None,
            gate: part1_on_wire,
            then: Some(Box::new(Fault::Reply {
                status: 403,
                headers: Vec::new(),
                body: "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
                    .into(),
            })),
        },
        10,
    );
    mock.fault(
        Op::UploadPart,
        Some(3),
        Fault::DelayResponse(Duration::from_millis(400)),
        1,
    );
    let (uploader, _) = uploader();
    let prepared = uploader
        .prepare(job(&path, target(&mock, "denied"), Overwrite::Always))
        .unwrap();
    let started = Instant::now();
    let err = uploader.upload(&prepared).await.unwrap_err();
    // S3 may keep a part still in progress at abort time, so the abort waits for parts 1 and 3
    assert!(
        started.elapsed() >= Duration::from_millis(400),
        "the abort raced parts still in flight"
    );
    let message = format!("{err:#}");
    assert!(message.contains("AccessDenied"), "{message}");
    assert!(message.contains("aborted"), "{message}");
    assert_no_upload_id(&message);
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert!(mock.requests_of(Op::CompleteMultipartUpload).is_empty());
    assert_eq!(mock.open_uploads(), 0);
    assert!(mock.object("/bucket/denied").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_that_cannot_be_aborted_is_reported_with_its_id() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, _) = source(dir.path(), "stuck.bin", PART + 1, 19);
    let denied = |code: &str| Fault::Reply {
        status: 403,
        headers: Vec::new(),
        body: format!("<Error><Code>{code}</Code></Error>"),
    };
    mock.fault(Op::UploadPart, Some(2), denied("AccessDenied"), 10);
    mock.fault(Op::AbortMultipartUpload, None, denied("AccessDenied"), 10);
    let (uploader, _) = uploader();
    let prepared = uploader
        .prepare(job(&path, target(&mock, "stuck"), Overwrite::Always))
        .unwrap();
    let err = uploader.upload(&prepared).await.unwrap_err();
    let open = err
        .downcast_ref::<UploadLeftOpen>()
        .expect("an UploadLeftOpen under the context");
    assert_eq!(open.target(), "s3://bucket/stuck");
    assert_eq!(open.upload_id().as_str(), "mock-upload-1.x_y");
    assert_eq!(mock.open_uploads(), 1);
    let message = format!("{err:#} {err:?} {open:?}");
    assert!(message.contains("lifecycle rule"), "{message}");
    assert_no_upload_id(&message);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_replies_are_proved_even_with_no_retries_left() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let mut no_retries = config(4 * PART, MIB);
    no_retries.retry.max_retries = 0;
    let (uploader, _) = uploader_on(transport_config(), no_retries);

    // a single PutObject that landed but whose reply was lost
    let (small, small_bytes) = source(dir.path(), "small.bin", 1000, 30);
    mock.fault(
        Op::PutObject,
        None,
        Fault::LoseResponse { clobber: false },
        1,
    );
    let report = run(
        &uploader,
        job(&small, target(&mock, "small"), Overwrite::Always),
    )
    .await;
    assert_eq!(uploaded(&report).2, Confirmation::Head);
    assert_eq!(mock.object("/bucket/small").unwrap().data, small_bytes);
    assert_eq!(mock.requests_of(Op::PutObject).len(), 1);

    // a Complete that landed but whose reply was lost, on an endpoint that denies Abort: HEAD
    // settles it before any abort is tried
    let (big, big_bytes) = source(dir.path(), "big.bin", PART + 3, 31);
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::LoseResponse { clobber: false },
        1,
    );
    mock.fault(
        Op::AbortMultipartUpload,
        None,
        Fault::Reply {
            status: 403,
            headers: Vec::new(),
            body: "<Error><Code>AccessDenied</Code></Error>".into(),
        },
        1,
    );
    let report = run(
        &uploader,
        job(&big, target(&mock, "big"), Overwrite::Always),
    )
    .await;
    assert_eq!(uploaded(&report).2, Confirmation::Head);
    assert_eq!(mock.object("/bucket/big").unwrap().data, big_bytes);
    assert!(mock.requests_of(Op::AbortMultipartUpload).is_empty());

    // a PutObject that never reached the store stays a failure
    mock.fault(
        Op::PutObject,
        None,
        Fault::Reply {
            status: 503,
            headers: Vec::new(),
            body: "<Error><Code>ServiceUnavailable</Code></Error>".into(),
        },
        1,
    );
    let err = uploader
        .upload(
            &uploader
                .prepare(job(&small, target(&mock, "never"), Overwrite::Always))
                .unwrap(),
        )
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("no object from this write"),
        "{err:#}"
    );
    assert!(mock.object("/bucket/never").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_payloads_carry_each_bodys_sha256() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let mut signed = config(4 * PART, MIB);
    signed.payload = PayloadSigning::Sha256;
    let (uploader, _) = uploader_on(transport_config(), signed);
    let (small, small_bytes) = source(dir.path(), "small.bin", 1000, 32);
    let (big, big_bytes) = source(dir.path(), "big.bin", PART + 9, 33);
    for (path, key) in [(&small, "small"), (&big, "big")] {
        uploaded(&run(&uploader, job(path, target(&mock, key), Overwrite::Always)).await);
    }
    assert_eq!(mock.object("/bucket/small").unwrap().data, small_bytes);
    assert_eq!(mock.object("/bucket/big").unwrap().data, big_bytes);
    let sha = |bytes: &[u8]| hex::encode(Sha256::digest(bytes));
    let put = &mock.requests_of(Op::PutObject)[0];
    assert_eq!(put.headers["x-amz-content-sha256"], sha(&small_bytes));
    let mut parts = mock.requests_of(Op::UploadPart);
    parts.sort_by(|a, b| a.target.cmp(&b.target));
    let part = PART as usize;
    assert_eq!(
        parts[0].headers["x-amz-content-sha256"],
        sha(&big_bytes[..part])
    );
    assert_eq!(
        parts[1].headers["x-amz-content-sha256"],
        sha(&big_bytes[part..])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_changed_after_prepare_sends_nothing() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, _) = source(dir.path(), "edited.bin", 2 * PART, 34);
    let (uploader, _) = uploader();
    let prepared = uploader
        .prepare(job(&path, target(&mock, "edited"), Overwrite::Always))
        .unwrap();
    // same size, new bytes: only the change times give it away
    std::thread::sleep(Duration::from_millis(20));
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all_at(b"edited", 0)
        .unwrap();
    let err = uploader.upload(&prepared).await.unwrap_err();
    assert!(format!("{err:#}").contains("changed"), "{err:#}");
    assert!(mock.requests().is_empty(), "nothing was sent");
}

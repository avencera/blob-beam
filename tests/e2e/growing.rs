//! Growing files against the mock S3: uploads that overlap their producer, parts sent before
//! the final length, a growing job inside a plan, and the producer mistakes that must abort
//! (a sender gone without `Final`, a `Final` shorter than what was read, a replaced file)

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::sync::{Semaphore, watch};

use blob_beam::transport::TransportConfig;
use blob_beam::upload::{
    BulkUploadOptions, GrowingFile, GrowingJob, GrowingLen, ObjectMetadata, Overwrite,
    StreamDigest, UploadMethod, UploadPlan, UploadReport, Uploader,
};

use crate::crc64::crc64nvme;
use crate::mock_s3::{Fault, MockS3, Op};
use crate::stream_upload::{eventually, part_number};
use crate::support::{DEADLOCK_GUARD, data, transport_config};
use crate::upload::{
    MIB, PART, assert_no_upload_id, config, job, source, target, uploaded, uploader_on,
};
use crate::write::{REGION, credentials};

/// The power of two 5 MiB parts round up to for BLAKE3 reports
const POW2_PART: u64 = 8 * MIB;

fn uploader() -> Uploader {
    let transport = TransportConfig {
        connections: NonZeroUsize::new(8).unwrap(),
        ..transport_config()
    };
    uploader_on(transport, config(8 * PART, MIB)).0
}

/// The writing side of a growing file: appends, flushes and reports each length
struct Producer {
    file: File,
    len: u64,
    progress: watch::Sender<GrowingLen>,
}

impl Producer {
    /// Creates an empty file at `path` and the [`GrowingFile`] that follows it
    fn start(path: &Path) -> (Self, GrowingFile) {
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(path)
            .unwrap();
        let (progress, follow) = watch::channel(GrowingLen::Committed(0));
        let growing = GrowingFile::open(path, follow).unwrap();
        (
            Self {
                file,
                len: 0,
                progress,
            },
            growing,
        )
    }

    fn append(&mut self, bytes: &[u8]) {
        self.file.write_all(bytes).unwrap();
        self.file.flush().unwrap();
        self.len += bytes.len() as u64;
        self.progress.send_replace(GrowingLen::Committed(self.len));
    }

    fn finish(self) {
        self.progress.send_replace(GrowingLen::Final(self.len));
    }
}

fn growing_job(
    mock: &MockS3,
    key: &str,
    source: GrowingFile,
    digest: StreamDigest,
    expected_len: u64,
) -> GrowingJob {
    GrowingJob {
        source,
        target: blob_beam::upload::UploadTarget::s3(target(mock, key), Overwrite::Always),
        metadata: ObjectMetadata::new(),
        digest,
        expected_len,
    }
}

/// Starts uploading `job` alone in the background
fn spawn_upload(
    uploader: &Uploader,
    job: GrowingJob,
) -> tokio::task::JoinHandle<eyre::Result<UploadReport>> {
    let prepared = uploader.prepare_growing(job).unwrap();
    let uploader = uploader.clone();
    tokio::spawn(async move { uploader.upload_growing(&prepared).await })
}

/// The multipart upload failed and was aborted, leaving no object at `key`
fn assert_aborted(mock: &MockS3, key: &str, error: &eyre::Report, says: &str) {
    let message = format!("{error:#}");
    assert!(message.contains(says), "{message}");
    assert!(message.contains("aborted"), "{message}");
    assert_no_upload_id(&message);
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert!(mock.requests_of(Op::CompleteMultipartUpload).is_empty());
    assert_eq!(mock.open_uploads(), 0);
    assert!(mock.object(&format!("/bucket/{key}")).is_none());
}

fn growing_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(name)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_uploaded_while_it_grows_equals_its_bytes() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let uploader = uploader();

    // multipart with a BLAKE3 report: 8 MiB parts, an uneven last one
    let path = growing_path(dir.path(), "grows.bin");
    let bytes = data(usize::try_from(3 * POW2_PART + 11).unwrap(), 21);
    let (mut producer, growing) = Producer::start(&path);
    let upload = spawn_upload(
        &uploader,
        growing_job(&mock, "grows", growing, StreamDigest::Report, 3 * POW2_PART),
    );
    for chunk in bytes.chunks((1 << 20) + 3) {
        producer.append(chunk);
        tokio::task::yield_now().await;
    }
    producer.finish();
    let report = upload.await.unwrap().unwrap();
    let (etag, crc, _) = uploaded(&report);
    let stored = mock.object("/bucket/grows").unwrap();
    assert_eq!(stored.data, bytes);
    assert_eq!(etag, stored.etag);
    assert_eq!(crc.unwrap().value(), crc64nvme(&bytes));
    assert!(matches!(report.method, UploadMethod::Multipart { .. }));
    assert_eq!(report.source.as_deref(), Some(path.as_path()));
    assert_eq!(
        report.blake3.unwrap().as_bytes(),
        blake3::hash(&bytes).as_bytes()
    );
    let mut sizes: Vec<usize> = mock
        .requests_of(Op::UploadPart)
        .iter()
        .map(|request| request.body_len)
        .collect();
    sizes.sort_unstable();
    assert_eq!(
        sizes,
        vec![
            11,
            POW2_PART as usize,
            POW2_PART as usize,
            POW2_PART as usize
        ]
    );

    // a file that ends within one part is one PUT, even when it was expected to be larger
    for (key, len) in [("small", 70_000), ("empty", 0)] {
        let path = growing_path(dir.path(), key);
        let bytes = data(len, 22);
        let (mut producer, growing) = Producer::start(&path);
        let upload = spawn_upload(
            &uploader,
            growing_job(&mock, key, growing, StreamDigest::Report, 3 * PART),
        );
        producer.append(&bytes);
        producer.finish();
        let report = upload.await.unwrap().unwrap();
        uploaded(&report);
        assert_eq!(report.method, UploadMethod::Single);
        assert_eq!(mock.object(&format!("/bucket/{key}")).unwrap().data, bytes);
        assert_eq!(
            report.blake3.unwrap().as_bytes(),
            blake3::hash(&bytes).as_bytes()
        );
    }
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_parts_are_sent_before_the_final_length() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let uploader = uploader();
    let part_1_arrived = Arc::new(Semaphore::new(0));
    mock.fault(
        Op::UploadPart,
        Some(1),
        Fault::WaitThen {
            arrived: Some(part_1_arrived.clone()),
            gate: Arc::new(Semaphore::new(1)),
            then: None,
        },
        1,
    );
    let path = growing_path(dir.path(), "early.tar.zst");
    let bytes = data(usize::try_from(3 * PART + 5).unwrap(), 23);
    let (mut producer, growing) = Producer::start(&path);
    let upload = spawn_upload(
        &uploader,
        growing_job(&mock, "early", growing, StreamDigest::None, 4 * PART),
    );
    // two parts' worth committed; the rest and Final only once part 1 reached the store
    let first = usize::try_from(2 * PART + 1).unwrap();
    producer.append(&bytes[..first]);
    tokio::time::timeout(DEADLOCK_GUARD, part_1_arrived.acquire())
        .await
        .expect("part 1 was sent before the final length")
        .unwrap()
        .forget();
    assert!(mock.requests_of(Op::CompleteMultipartUpload).is_empty());
    producer.append(&bytes[first..]);
    producer.finish();
    let report = upload.await.unwrap().unwrap();
    uploaded(&report);
    assert_eq!(mock.object("/bucket/early").unwrap().data, bytes);
    // the request log shows the order too: part 1 went before part 4, the one Final made ready
    let parts: Vec<u16> = mock
        .requests_of(Op::UploadPart)
        .iter()
        .map(|request| part_number(&request.target))
        .collect();
    let at = |number: u16| parts.iter().position(|&sent| sent == number).unwrap();
    assert!(at(1) < at(4), "{parts:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_growing_job_lets_the_rest_of_its_plan_finish() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let uploader = uploader();
    let (a, a_bytes) = source(dir.path(), "a.bin", 2 * PART + 3, 24);
    let (b, b_bytes) = source(dir.path(), "b.bin", 2 * PART + 4, 25);
    let path = growing_path(dir.path(), "bundle.tar.zst");
    let grown = data(usize::try_from(3 * PART + 6).unwrap(), 26);
    let (mut producer, growing) = Producer::start(&path);
    producer.append(&grown[..usize::try_from(PART + 1).unwrap()]);
    let plan = UploadPlan {
        jobs: vec![
            job(&a, target(&mock, "a"), Overwrite::Always),
            job(&b, target(&mock, "b"), Overwrite::Always),
        ],
        whole_files: Vec::new(),
        // the largest expected length, so it is ordered first and takes a slot first
        growing: vec![growing_job(
            &mock,
            "bundle",
            growing,
            StreamDigest::None,
            8 * PART,
        )],
    };
    let options = BulkUploadOptions {
        max_open_uploads: NonZeroUsize::new(2).unwrap(),
        ..BulkUploadOptions::default()
    };
    let run = tokio::spawn({
        let uploader = uploader.clone();
        async move { uploader.upload_plan(&plan, options).await }
    });
    // the two files share the one slot the growing job leaves, and both complete while it waits
    eventually("both files are uploaded", || {
        mock.object("/bucket/a").is_some() && mock.object("/bucket/b").is_some()
    })
    .await;
    assert!(mock.object("/bucket/bundle").is_none());
    producer.append(&grown[usize::try_from(PART + 1).unwrap()..]);
    producer.finish();
    let report = run.await.unwrap().unwrap();
    assert_eq!(report.objects.len(), 3);
    for object in &report.objects {
        uploaded(object);
    }
    assert_eq!(report.objects[2].source.as_deref(), Some(path.as_path()));
    assert_eq!(mock.object("/bucket/a").unwrap().data, a_bytes);
    assert_eq!(mock.object("/bucket/b").unwrap().data, b_bytes);
    assert_eq!(mock.object("/bucket/bundle").unwrap().data, grown);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producer_gone_without_final_aborts_the_upload() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let uploader = uploader();
    let path = growing_path(dir.path(), "gone.bin");
    let (mut producer, growing) = Producer::start(&path);
    let upload = spawn_upload(
        &uploader,
        growing_job(&mock, "gone", growing, StreamDigest::None, 4 * PART),
    );
    producer.append(&data(usize::try_from(PART + 5).unwrap(), 27));
    eventually("part 1 is stored", || {
        mock.requests_of(Op::UploadPart).len() == 1
    })
    .await;
    drop(producer);
    let error = upload.await.unwrap().unwrap_err();
    assert_aborted(
        &mock,
        "gone",
        &error,
        "went away without sending its final length",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_final_length_shorter_than_what_was_read_aborts_the_upload() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let uploader = uploader();
    let path = growing_path(dir.path(), "short.bin");
    let (mut producer, growing) = Producer::start(&path);
    let upload = spawn_upload(
        &uploader,
        growing_job(&mock, "short", growing, StreamDigest::None, 4 * PART),
    );
    producer.append(&data(usize::try_from(2 * PART + 1).unwrap(), 28));
    eventually("parts 1 and 2 are stored", || {
        mock.requests_of(Op::UploadPart).len() == 2
    })
    .await;
    producer.progress.send_replace(GrowingLen::Final(PART));
    let error = upload.await.unwrap().unwrap_err();
    assert_aborted(&mock, "short", &error, "shorter than");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_replaced_under_its_path_aborts_the_upload() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let uploader = uploader();
    let path = growing_path(dir.path(), "swapped.bin");
    let bytes = data(usize::try_from(PART + 5).unwrap(), 29);
    let (mut producer, growing) = Producer::start(&path);
    let upload = spawn_upload(
        &uploader,
        growing_job(&mock, "swapped", growing, StreamDigest::None, 4 * PART),
    );
    producer.append(&bytes);
    eventually("part 1 is stored", || {
        mock.requests_of(Op::UploadPart).len() == 1
    })
    .await;
    // another file with the same bytes is renamed over the path; the next report notices
    let other = dir.path().join("other.bin");
    std::fs::write(&other, &bytes).unwrap();
    std::fs::rename(&other, &path).unwrap();
    producer.append(b"more");
    let error = upload.await.unwrap().unwrap_err();
    assert_aborted(&mock, "swapped", &error, "replaced by another file");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_a_growing_upload_aborts_its_multipart_upload() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let uploader = uploader();
    let path = growing_path(dir.path(), "dropped.bin");
    let (mut producer, growing) = Producer::start(&path);
    let upload = spawn_upload(
        &uploader,
        growing_job(&mock, "dropped", growing, StreamDigest::None, 4 * PART),
    );
    producer.append(&data(usize::try_from(PART + 5).unwrap(), 30));
    eventually("part 1 is stored", || {
        mock.requests_of(Op::UploadPart).len() == 1
    })
    .await;
    // the caller gives up on the upload future while the producer is still writing
    upload.abort();
    assert!(upload.await.unwrap_err().is_cancelled());
    eventually("the upload is aborted", || mock.open_uploads() == 0).await;
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert!(mock.requests_of(Op::CompleteMultipartUpload).is_empty());
    assert!(mock.object("/bucket/dropped").is_none());
    drop(producer);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fifo_is_refused_without_blocking() {
    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("pipe");
    let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    // SAFETY: mkfifo reads a valid NUL-terminated path
    assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
    let (_progress, follow) = watch::channel(GrowingLen::Committed(0));
    // no writer ever opens the FIFO, so a blocking open would never return; it runs on its own
    // thread, since the runtime waits for its blocking pool on shutdown and a stuck open there
    // would hang the test instead of failing it
    let (sender, opened) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = sender.send(GrowingFile::open(&fifo, follow).unwrap_err());
    });
    let error = tokio::time::timeout(DEADLOCK_GUARD, opened)
        .await
        .expect("opening a FIFO did not block")
        .unwrap();
    assert!(
        format!("{error:#}").contains("not a regular file"),
        "{error:#}"
    );
}

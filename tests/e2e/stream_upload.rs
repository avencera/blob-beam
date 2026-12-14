//! `UploadWriter` against the mock S3: multipart and single-PUT streams with exact bytes and
//! CRC headers, empty streams, mixed write sizes, backpressure inside the memory budget, drop
//! and part failures aborting the upload, conditional writes, a lost Complete reply proved by
//! HEAD, BLAKE3 reports and the part cap

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;

use blob_beam::transport::TransportConfig;
use blob_beam::upload::{
    Confirmation, ObjectMetadata, Overwrite, PartSize, S3Provider, StreamDigest, StreamPartSize,
    UploadMethod, UploadOutcome, UploadWriter, Uploader, WriterJob,
};

use crate::crc64::crc64nvme;
use crate::mock_s3::{Fault, MockS3, Op};
use crate::support::{DEADLOCK_GUARD, data, transport_config};
use crate::upload::{
    Events, MIB, PART, assert_no_upload_id, config, target, uploaded, uploader_on,
};
use crate::write::{REGION, credentials};

/// The power of two 5 MiB parts round up to for BLAKE3 reports
const POW2_PART: u64 = 8 * MIB;

/// A budget of `buffers` 5 MiB parts and `connections` connections
fn uploader(buffers: u64, connections: usize) -> (Uploader, Events) {
    let transport = TransportConfig {
        connections: NonZeroUsize::new(connections).unwrap(),
        ..transport_config()
    };
    uploader_on(transport, config(buffers * PART, MIB))
}

pub fn writer_job(mock: &MockS3, key: &str, overwrite: Overwrite) -> WriterJob {
    WriterJob {
        target: blob_beam::upload::UploadTarget::s3(target(mock, key), overwrite),
        metadata: ObjectMetadata::new(),
        digest: StreamDigest::None,
        part_size: StreamPartSize::Default,
    }
}

/// Waits until `done` holds, checking every few milliseconds, for at most [`DEADLOCK_GUARD`]
pub async fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + DEADLOCK_GUARD;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Writes `bytes` in chunks cycling through `sizes`
async fn write_in(writer: &mut UploadWriter, bytes: &[u8], sizes: &[usize]) {
    let mut at = 0;
    for size in sizes.iter().cycle() {
        if at == bytes.len() {
            break;
        }
        let end = (at + size).min(bytes.len());
        writer.write_all(&bytes[at..end]).await.unwrap();
        at = end;
    }
}

/// The part number a logged `UploadPart` request names
pub fn part_number(target: &str) -> u16 {
    let (_, query) = target.split_once("partNumber=").unwrap();
    query.split('&').next().unwrap().parse().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_multipart_stream_equals_its_bytes_with_exact_crc() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let (uploader, events) = uploader(4, 8);
    // an uneven last part: 5 MiB + 5 MiB + 123 bytes, written in sizes that straddle parts
    let bytes = data(usize::try_from(2 * PART + 123).unwrap(), 1);
    let mut writer = uploader
        .writer(writer_job(&mock, "multi", Overwrite::Always))
        .unwrap();
    assert_eq!(writer.layout().part_size(), PART);
    write_in(
        &mut writer,
        &bytes,
        &[1, 7, 1 << 20, 3 * (1 << 20) + 5, 64 << 10],
    )
    .await;
    assert_eq!(writer.written(), bytes.len() as u64);
    let report = writer.finish().await.unwrap();

    let (etag, crc, confirmed_by) = uploaded(&report);
    let stored = mock.object("/bucket/multi").unwrap();
    assert_eq!(stored.data, bytes);
    assert_eq!(etag, stored.etag);
    assert_eq!(crc.unwrap().value(), crc64nvme(&bytes));
    assert_eq!(stored.crc64nvme, Some(crc64nvme(&bytes)));
    assert_eq!(stored.checksum_type.as_deref(), Some("FULL_OBJECT"));
    assert_eq!(confirmed_by, Confirmation::Reply);
    assert!(matches!(report.method, UploadMethod::Multipart { .. }));
    assert_eq!(
        report.checksum,
        blob_beam::upload::UploadChecksum::Crc64Nvme
    );
    assert_eq!(
        (report.source.as_deref(), report.size),
        (None, bytes.len() as u64)
    );
    // three parts of exactly 5 MiB, 5 MiB and 123 bytes, each with its own CRC header
    let mut parts: Vec<(u16, usize)> = mock
        .requests_of(Op::UploadPart)
        .iter()
        .map(|request| {
            assert!(request.headers.contains_key("x-amz-checksum-crc64nvme"));
            (part_number(&request.target), request.body_len)
        })
        .collect();
    parts.sort_unstable();
    assert_eq!(
        parts,
        vec![(1, PART as usize), (2, PART as usize), (3, 123)]
    );
    assert!(mock.requests_of(Op::PutObject).is_empty());
    assert_eq!(mock.open_uploads(), 0);
    assert_no_upload_id(&crate::upload::joined(&events));
    // every buffer went back to the pool
    assert_eq!(uploader.counters().buffered_bytes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_within_one_part_is_one_put_and_an_empty_stream_too() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let (uploader, _) = uploader(4, 8);

    // exactly one part, written a byte at a time and then in one go
    let bytes = data(usize::try_from(PART).unwrap(), 2);
    let mut writer = uploader
        .writer(writer_job(&mock, "one", Overwrite::Always))
        .unwrap();
    write_in(&mut writer, &bytes[..4096], &[1]).await;
    writer.write_all(&bytes[4096..]).await.unwrap();
    let report = writer.finish().await.unwrap();
    uploaded(&report);
    assert_eq!(report.method, UploadMethod::Single);
    assert_eq!(mock.object("/bucket/one").unwrap().data, bytes);

    // a few bytes
    let mut writer = uploader
        .writer(writer_job(&mock, "few", Overwrite::Always))
        .unwrap();
    writer.write_all(b"just a few bytes").await.unwrap();
    let report = writer.finish().await.unwrap();
    uploaded(&report);
    assert_eq!(report.size, 16);
    let stored = mock.object("/bucket/few").unwrap();
    assert_eq!(stored.data, &b"just a few bytes"[..]);
    assert_eq!(stored.crc64nvme, Some(crc64nvme(b"just a few bytes")));

    // nothing at all
    let writer = uploader
        .writer(writer_job(&mock, "empty", Overwrite::Always))
        .unwrap();
    let report = writer.finish().await.unwrap();
    uploaded(&report);
    assert_eq!((report.size, report.method), (0, UploadMethod::Single));
    assert!(mock.object("/bucket/empty").unwrap().data.is_empty());

    // three single PUTs and no multipart upload at all
    let puts = mock.requests_of(Op::PutObject);
    assert_eq!(
        puts.iter().map(|put| put.body_len).collect::<Vec<_>>(),
        vec![PART as usize, 16, 0]
    );
    assert!(mock.requests_of(Op::CreateMultipartUpload).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fast_writer_waits_for_parts_on_the_wire_within_the_budget() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    // two part buffers, plenty of connections: the budget is the only limit
    let (uploader, _) = uploader(2, 8);
    let arrived = Arc::new(Semaphore::new(0));
    let gate = Arc::new(Semaphore::new(0));
    mock.fault(
        Op::UploadPart,
        None,
        Fault::WaitThen {
            arrived: Some(arrived.clone()),
            gate: gate.clone(),
            then: None,
        },
        usize::MAX,
    );
    let bytes = Arc::new(data(usize::try_from(6 * PART + 9).unwrap(), 3));
    let mut writer = uploader
        .writer(writer_job(&mock, "pressure", Overwrite::Always))
        .unwrap();
    assert_eq!(writer.max_in_flight(), 2);
    let accepted = Arc::new(AtomicU64::new(0));
    let mut producer = tokio::spawn({
        let bytes = bytes.clone();
        let accepted = accepted.clone();
        async move {
            for chunk in bytes.chunks(256 << 10) {
                writer.write_all(chunk).await.unwrap();
                accepted.fetch_add(chunk.len() as u64, Ordering::SeqCst);
            }
            writer
        }
    });
    // both buffers are on the wire, held by the mock: part 1, then part 2 once part 3's first
    // byte came
    let held = tokio::time::timeout(DEADLOCK_GUARD, arrived.acquire_many(2))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "only {} of 2 parts reached the store",
                mock.requests_of(Op::UploadPart).len()
            )
        })
        .unwrap();
    held.forget();
    // the producer cannot get a third buffer, so it stops
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut producer)
            .await
            .is_err(),
        "the writer accepted bytes with no buffer to put them in"
    );
    let counters = uploader.counters();
    assert_eq!(counters.buffered_bytes, 2 * PART);
    assert!(counters.peak_buffered_bytes <= 2 * PART);
    assert!(accepted.load(Ordering::SeqCst) <= 2 * PART);
    assert_eq!(mock.requests_of(Op::UploadPart).len(), 2);

    gate.add_permits(1000);
    let writer = producer.await.unwrap();
    let report = writer.finish().await.unwrap();
    uploaded(&report);
    assert_eq!(mock.object("/bucket/pressure").unwrap().data, *bytes);
    let counters = uploader.counters();
    assert_eq!(counters.buffered_bytes, 0);
    assert!(counters.peak_buffered_bytes <= 2 * PART);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_a_writer_aborts_its_upload() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let (uploader, _) = uploader(4, 8);
    let bytes = data(usize::try_from(2 * PART + 1).unwrap(), 4);
    let mut writer = uploader
        .writer(writer_job(&mock, "dropped", Overwrite::Always))
        .unwrap();
    writer.write_all(&bytes).await.unwrap();
    // parts 1 and 2 are dispatched; wait until both are stored so the upload is really open
    eventually("parts 1 and 2 are stored", || {
        mock.requests_of(Op::UploadPart).len() == 2 && mock.open_uploads() == 1
    })
    .await;
    drop(writer);
    eventually("the upload is aborted", || mock.open_uploads() == 0).await;
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert!(mock.requests_of(Op::CompleteMultipartUpload).is_empty());
    assert!(mock.object("/bucket/dropped").is_none());
    eventually("every buffer is back", || {
        uploader.counters().buffered_bytes == 0
    })
    .await;

    // abort() does the same, and waits for it
    let mut writer = uploader
        .writer(writer_job(&mock, "abandoned", Overwrite::Always))
        .unwrap();
    writer.write_all(&bytes).await.unwrap();
    writer.abort().await.unwrap();
    assert_eq!(mock.open_uploads(), 0);
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 2);
    assert!(mock.object("/bucket/abandoned").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_part_aborts_the_upload_and_fails_every_later_call() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let (uploader, _) = uploader(2, 8);
    mock.fault(
        Op::UploadPart,
        Some(2),
        Fault::Reply {
            status: 403,
            headers: Vec::new(),
            body: "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>".into(),
        },
        10,
    );
    let mut writer = uploader
        .writer(writer_job(&mock, "denied", Overwrite::Always))
        .unwrap();
    let chunk = data(1 << 20, 5);
    // with two buffers, the writer must wait on part 2's slot, and so sees its failure
    let mut failure = None;
    for _ in 0..40 {
        if let Err(error) = writer.write_all(&chunk).await {
            failure = Some(error.to_string());
            break;
        }
    }
    let failure = failure.expect("a write failed after part 2 was refused");
    assert!(failure.contains("AccessDenied"), "{failure}");
    assert_no_upload_id(&failure);
    // later writes and flushes return the same failure
    let again = writer.write_all(b"more").await.unwrap_err().to_string();
    assert_eq!(again, failure);
    assert!(writer.flush().await.is_err());
    let error = format!("{:#}", writer.finish().await.unwrap_err());
    assert!(error.contains("AccessDenied"), "{error}");
    assert!(error.contains("aborted"), "{error}");
    assert_no_upload_id(&error);
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert!(mock.requests_of(Op::CompleteMultipartUpload).is_empty());
    assert_eq!(mock.open_uploads(), 0);
    assert!(mock.object("/bucket/denied").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn if_absent_streams_conflict_with_an_existing_key() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    mock.put_object("/bucket/taken", b"theirs");
    let (uploader, _) = uploader(4, 8);

    // as one PUT
    let mut writer = uploader
        .writer(writer_job(&mock, "taken", Overwrite::IfAbsent))
        .unwrap();
    writer.write_all(b"mine").await.unwrap();
    let report = writer.finish().await.unwrap();
    assert_eq!(report.outcome, UploadOutcome::Conflict);
    assert_eq!(
        mock.requests_of(Op::PutObject)[0].headers["if-none-match"],
        "*"
    );

    // as a multipart upload, which is then aborted
    let mut writer = uploader
        .writer(writer_job(&mock, "taken", Overwrite::IfAbsent))
        .unwrap();
    writer
        .write_all(&data(usize::try_from(PART + 5).unwrap(), 6))
        .await
        .unwrap();
    let report = writer.finish().await.unwrap();
    assert_eq!(report.outcome, UploadOutcome::Conflict);
    assert_eq!(
        mock.requests_of(Op::CompleteMultipartUpload)[0].headers["if-none-match"],
        "*"
    );
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert_eq!(mock.open_uploads(), 0);
    assert_eq!(mock.object("/bucket/taken").unwrap().data, &b"theirs"[..]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_complete_reply_is_proved_with_head() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::LoseResponse { clobber: false },
        1,
    );
    let (uploader, _) = uploader(4, 8);
    let bytes = data(usize::try_from(PART + 2).unwrap(), 7);
    let mut writer = uploader
        .writer(writer_job(&mock, "lost", Overwrite::Always))
        .unwrap();
    writer.write_all(&bytes).await.unwrap();
    let report = writer.finish().await.unwrap();
    let (etag, crc, confirmed_by) = uploaded(&report);
    let stored = mock.object("/bucket/lost").unwrap();
    assert_eq!(stored.data, bytes);
    assert_eq!(etag, stored.etag);
    assert_eq!(crc.unwrap().value(), crc64nvme(&bytes));
    assert_eq!(confirmed_by, Confirmation::Head);
    assert_eq!(mock.requests_of(Op::CompleteMultipartUpload).len(), 2);
    let head = mock.requests_of(Op::HeadObject).pop().unwrap();
    assert_eq!(head.headers["x-amz-checksum-mode"], "ENABLED");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reported_blake3_equals_the_hash_of_the_bytes() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let (uploader, _) = uploader(8, 8);
    let report_job = |key: &str| WriterJob {
        digest: StreamDigest::Report,
        ..writer_job(&mock, key, Overwrite::Always)
    };

    // multipart: 5 MiB rounds up to 8 MiB parts, the last one uneven
    let bytes = data(usize::try_from(2 * POW2_PART + 77).unwrap(), 8);
    let mut writer = uploader.writer(report_job("hashed")).unwrap();
    assert_eq!(writer.layout().part_size(), POW2_PART);
    write_in(&mut writer, &bytes, &[3 << 20, 1, 999_999]).await;
    let report = writer.finish().await.unwrap();
    uploaded(&report);
    assert!(matches!(report.method, UploadMethod::Multipart { .. }));
    assert_eq!(
        report.blake3.unwrap().as_bytes(),
        blake3::hash(&bytes).as_bytes()
    );
    assert_eq!(mock.object("/bucket/hashed").unwrap().data, bytes);

    // one PUT, and an empty stream
    for (key, bytes) in [
        ("hashed-small", data(70_000, 9)),
        ("hashed-empty", Vec::new()),
    ] {
        let mut writer = uploader.writer(report_job(key)).unwrap();
        writer.write_all(&bytes).await.unwrap();
        let report = writer.finish().await.unwrap();
        assert_eq!(report.method, UploadMethod::Single);
        assert_eq!(
            report.blake3.unwrap().as_bytes(),
            blake3::hash(&bytes).as_bytes()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_past_the_part_cap_fails_before_the_next_part_is_sent() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let (uploader, _) = uploader(4, 8);

    // exactly the cap fits
    let bytes = data(usize::try_from(2 * PART).unwrap(), 10);
    let mut writer = uploader
        .writer_with_max_parts(writer_job(&mock, "full", Overwrite::Always), 2)
        .unwrap();
    assert_eq!(writer.layout().max_len(), 2 * PART);
    writer.write_all(&bytes).await.unwrap();
    uploaded(&writer.finish().await.unwrap());
    assert_eq!(mock.object("/bucket/full").unwrap().data, bytes);
    let mark = mock.mark();

    // one byte more fails, and part 3 never leaves
    let mut writer = uploader
        .writer_with_max_parts(writer_job(&mock, "over", Overwrite::Always), 2)
        .unwrap();
    writer.write_all(&bytes).await.unwrap();
    let failure = writer.write_all(b"!").await.unwrap_err().to_string();
    assert!(failure.contains("outgrew"), "{failure}");
    assert!(failure.contains("2 parts"), "{failure}");
    let error = format!("{:#}", writer.finish().await.unwrap_err());
    assert!(error.contains("outgrew"), "{error}");
    let sent = mock.part_requests_since(mark);
    assert!(sent.keys().all(|&number| number <= 2), "{sent:?}");
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert_eq!(mock.open_uploads(), 0);
    assert!(mock.object("/bucket/over").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn infeasible_writers_are_refused_before_anything_is_sent() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let (uploader, _) = uploader(2, 8);
    let refused = |job: WriterJob| format!("{:#}", uploader.writer(job).unwrap_err());

    // a BLAKE3 report needs power-of-two parts
    let error = refused(WriterJob {
        digest: StreamDigest::Report,
        part_size: StreamPartSize::Exact(PartSize::new(6 * MIB).unwrap()),
        ..writer_job(&mock, "k", Overwrite::Always)
    });
    assert!(error.contains("power-of-two"), "{error}");
    // parts larger than the 10 MiB budget
    let error = refused(WriterJob {
        part_size: StreamPartSize::Exact(PartSize::new(16 * MIB).unwrap()),
        ..writer_job(&mock, "k", Overwrite::Always)
    });
    assert!(error.contains("memory budget"), "{error}");
    // a stream larger than R2 stores
    let mut r2 = writer_job(&mock, "k", Overwrite::Always);
    let blob_beam::upload::UploadTarget::S3(target, _) = &mut r2.target else {
        unreachable!()
    };
    target.provider = S3Provider::R2;
    let error = refused(WriterJob {
        part_size: StreamPartSize::SizeHint(6 << 40),
        ..r2
    });
    assert!(error.contains("larger than"), "{error}");
    // a condition the provider may not honor
    let mut other = writer_job(&mock, "k", Overwrite::IfAbsent);
    let blob_beam::upload::UploadTarget::S3(target, _) = &mut other.target else {
        unreachable!()
    };
    target.provider = S3Provider::Other;
    let error = refused(other);
    assert!(error.contains("conditional writes"), "{error}");
    // a size hint grows the part size until 10,000 parts cover it
    let writer = uploader
        .writer(WriterJob {
            part_size: StreamPartSize::SizeHint(60_000 * MIB),
            ..writer_job(&mock, "k", Overwrite::Always)
        })
        .unwrap();
    assert_eq!(writer.layout().part_size(), 6 * MIB);
    // and dropped before a byte was written, it has nothing to abort
    drop(writer);
    assert!(mock.requests().is_empty(), "nothing was sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_made_by_a_lost_create_is_aborted_when_create_then_fails() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    // the first Create takes effect but its reply is lost; the retry is denied
    mock.fault(
        Op::CreateMultipartUpload,
        None,
        Fault::LoseResponse { clobber: false },
        1,
    );
    mock.fault(
        Op::CreateMultipartUpload,
        None,
        Fault::Reply {
            status: 403,
            headers: Vec::new(),
            body: "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>".into(),
        },
        10,
    );
    let (uploader, _) = uploader(4, 8);
    let mut writer = uploader
        .writer(writer_job(&mock, "orphan", Overwrite::Always))
        .unwrap();
    // a write may or may not see the failure first; finish always does
    let _ = writer
        .write_all(&data(usize::try_from(2 * PART + 1).unwrap(), 11))
        .await;
    let error = format!("{:#}", writer.finish().await.unwrap_err());
    assert!(error.contains("AccessDenied"), "{error}");
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 2);
    // no journal will clean up after the lost reply, so the run itself did
    assert_eq!(mock.requests_of(Op::ListMultipartUploads).len(), 1);
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert_eq!(mock.open_uploads(), 0);
    assert!(mock.object("/bucket/orphan").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_write_takes_no_bytes_and_the_stream_still_finishes() {
    use futures::FutureExt;

    let mock = MockS3::start(Some(credentials()), REGION).await;
    // a budget of one part buffer: 5 MiB parts, or 8 MiB ones with a BLAKE3 report in 10 MiB
    for (key, digest, buffers) in [
        ("plain", StreamDigest::None, 1),
        ("hashed", StreamDigest::Report, 2),
    ] {
        let (uploader, _) = uploader(buffers, 8);
        let mut writer = uploader
            .writer(WriterJob {
                digest,
                ..writer_job(&mock, key, Overwrite::Always)
            })
            .unwrap();
        let part = writer.layout().part_size();
        // the part goes out and is held at the store, so no buffer frees up
        let gate = Arc::new(Semaphore::new(0));
        mock.fault(
            Op::UploadPart,
            Some(1),
            Fault::WaitThen {
                arrived: None,
                gate: gate.clone(),
                then: None,
            },
            1,
        );
        let mut bytes = data(usize::try_from(part).unwrap(), 12);
        writer.write_all(&bytes).await.unwrap();
        // the byte after a full part is taken by the write that sends the part
        assert_eq!(writer.write(b"!").now_or_never().unwrap().unwrap(), 1);
        bytes.push(b'!');
        // the next write waits for a buffer without taking anything, and is given up on
        assert!(writer.write(b"?").now_or_never().is_none());
        assert_eq!(writer.written(), part + 1);
        gate.add_permits(1);
        let report = writer.finish().await.unwrap();
        uploaded(&report);
        assert!(matches!(report.method, UploadMethod::Multipart { .. }));
        assert_eq!(mock.object(&format!("/bucket/{key}")).unwrap().data, bytes);
        if digest == StreamDigest::Report {
            assert_eq!(
                report.blake3.unwrap().as_bytes(),
                blake3::hash(&bytes).as_bytes()
            );
        }
        assert_eq!(uploader.counters().buffered_bytes, 0);
    }
    assert_eq!(mock.requests_of(Op::UploadPart).len(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_part_on_a_stream_completes_when_list_parts_matches_and_aborts_when_not() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let (uploader, _) = uploader(4, 8);
    let bytes = data(usize::try_from(PART + 5).unwrap(), 13);

    // Complete says InvalidPart, but ListParts shows every part as sent: Complete again
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::Reply {
            status: 400,
            headers: Vec::new(),
            body: "<Error><Code>InvalidPart</Code><Message>One or more parts could not be found</Message></Error>".into(),
        },
        1,
    );
    let mut writer = uploader
        .writer(writer_job(&mock, "listed", Overwrite::Always))
        .unwrap();
    writer.write_all(&bytes).await.unwrap();
    uploaded(&writer.finish().await.unwrap());
    assert_eq!(mock.object("/bucket/listed").unwrap().data, bytes);
    assert_eq!(mock.requests_of(Op::ListParts).len(), 1);
    assert_eq!(mock.requests_of(Op::CompleteMultipartUpload).len(), 2);
    assert_eq!(mock.requests_of(Op::UploadPart).len(), 2);

    // part 2's reply names another ETag, so it would need sending again: abort
    mock.fault(Op::UploadPart, Some(2), Fault::WrongETag, 1);
    let mut writer = uploader
        .writer(writer_job(&mock, "stale", Overwrite::Always))
        .unwrap();
    writer.write_all(&bytes).await.unwrap();
    let error = format!("{:#}", writer.finish().await.unwrap_err());
    assert!(error.contains("need sending again"), "{error}");
    assert_no_upload_id(&error);
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert_eq!(mock.open_uploads(), 0);
    assert!(mock.object("/bucket/stale").is_none());
}

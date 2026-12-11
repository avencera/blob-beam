//! `Overwrite::IfChecksumDiffers` against the mock S3: no `HeadObject` with any other mode, an
//! upload without a comparison read when the stored object is missing, hidden by a `403`,
//! another size, without a full-object CRC-64/NVME or without this upload's metadata, a skip
//! with exact BLAKE3 reports (whole-file groups of skipped and uploaded ranges included) when
//! the CRCs match, no comparison read when a metadata digest's hash took the CRC, the new bytes
//! when they differ, and streams refused

use blob_beam::checksum::Crc64Nvme;
use blob_beam::upload::{
    BulkUploadOptions, ChecksumMode, ContentDigest, GrowingFile, GrowingJob, GrowingLen,
    LocalRange, ObjectMetadata, Overwrite, StreamDigest, StreamPartSize, UploadConfig, UploadJob,
    UploadMethod, UploadOutcome, UploadPlan, UploadReport, UploadSource, Uploader, WholeFileDigest,
    WholeFileDigestMode, WriterJob,
};
use tokio::sync::watch;

use crate::crc64::crc64nvme;
use crate::mock_s3::{Fault, MockS3, Op};
use crate::support::transport_config;
use crate::upload::{
    DIRECT_HERE, Events, MIB, PART, config, direct_dir, job, joined, run, source, target, uploaded,
    uploader_on,
};
use crate::write::{REGION, credentials};

/// The part size a BLAKE3 report rounds 5 MiB up to
const POW2_PART: u64 = 8 * MIB;

/// Four 5 MiB buffers and a 1 MiB single-PUT limit
fn uploader() -> (Uploader, Events) {
    uploader_on(transport_config(), config(4 * PART, MIB))
}

/// [`uploader`], sending no checksum
fn unchecksummed_uploader() -> (Uploader, Events) {
    let config = UploadConfig {
        checksum: Some(ChecksumMode::None),
        ..config(4 * PART, MIB)
    };
    uploader_on(transport_config(), config)
}

fn skip_job(path: &std::path::Path, mock: &MockS3, key: &str, digest: ContentDigest) -> UploadJob {
    UploadJob {
        digest,
        ..job(path, target(mock, key), Overwrite::IfChecksumDiffers)
    }
}

fn skipped(report: &UploadReport) -> (&str, Crc64Nvme) {
    match &report.outcome {
        UploadOutcome::Skipped {
            etag, crc64nvme, ..
        } => (etag.as_str(), *crc64nvme),
        other => panic!("expected Skipped, got {other:?}"),
    }
}

/// Requests that write an object or one of its parts
fn writes(mock: &MockS3) -> usize {
    [
        Op::PutObject,
        Op::CreateMultipartUpload,
        Op::UploadPart,
        Op::CompleteMultipartUpload,
    ]
    .into_iter()
    .map(|op| mock.requests_of(op).len())
    .sum()
}

/// How many comparison reads the uploader announced
fn comparisons(events: &Events) -> usize {
    events
        .lock()
        .unwrap()
        .iter()
        .filter(|event| event.starts_with("comparing "))
        .count()
}

fn hex(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_default_overwrite_sends_no_head() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (small, small_bytes) = source(dir.path(), "small.bin", 100, 1);
    let (large, large_bytes) = source(dir.path(), "large.bin", 2 * PART + 7, 2);
    // the store already holds both, byte for byte
    mock.put_object("/bucket/small", &small_bytes);
    mock.put_object("/bucket/large", &large_bytes);
    let (uploader, events) = uploader();

    for (path, key) in [(&small, "small"), (&large, "large")] {
        let report = run(&uploader, job(path, target(&mock, key), Overwrite::Always)).await;
        uploaded(&report);
    }
    assert!(mock.requests_of(Op::HeadObject).is_empty());
    assert_eq!(mock.requests_of(Op::PutObject).len(), 1);
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 1);
    assert_eq!(mock.requests_of(Op::UploadPart).len(), 3);
    assert_eq!(comparisons(&events), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_or_hidden_object_uploads_without_a_comparison_read() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (small, small_bytes) = source(dir.path(), "small.bin", 100, 3);
    let (large, large_bytes) = source(dir.path(), "large.bin", 2 * PART + 7, 4);
    let (uploader, events) = uploader();

    // 404: one HEAD in checksum mode, then the normal upload
    let report = run(
        &uploader,
        skip_job(&small, &mock, "small", ContentDigest::None),
    )
    .await;
    uploaded(&report);
    let report = run(
        &uploader,
        skip_job(&large, &mock, "large", ContentDigest::None),
    )
    .await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/small").unwrap().data, small_bytes);
    assert_eq!(mock.object("/bucket/large").unwrap().data, large_bytes);
    let heads = mock.requests_of(Op::HeadObject);
    assert_eq!(heads.len(), 2);
    assert!(
        heads
            .iter()
            .all(|head| head.headers["x-amz-checksum-mode"] == "ENABLED")
    );
    // each HEAD goes before the request that creates its object
    let ops: Vec<Op> = mock.requests().iter().filter_map(|r| r.op).collect();
    assert_eq!(&ops[..3], [Op::HeadObject, Op::PutObject, Op::HeadObject]);
    assert_eq!(ops[3], Op::CreateMultipartUpload);
    assert_eq!(mock.requests_of(Op::UploadPart).len(), 3);

    // a 403 (a caller without s3:ListBucket) hides whether the key exists: upload, quietly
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
    let report = run(
        &uploader,
        skip_job(&small, &mock, "hidden", ContentDigest::None),
    )
    .await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/hidden").unwrap().data, small_bytes);
    assert_eq!(mock.requests_of(Op::HeadObject).len(), 3);
    assert_eq!(comparisons(&events), 0);
    assert!(joined(&events).is_empty(), "{}", joined(&events));

    // a HEAD that fails once is retried, and the report counts the retry
    mock.fault(
        Op::HeadObject,
        None,
        Fault::Reply {
            status: 503,
            headers: Vec::new(),
            body: String::new(),
        },
        1,
    );
    let report = run(
        &uploader,
        skip_job(&small, &mock, "hidden", ContentDigest::None),
    )
    .await;
    skipped(&report);
    assert_eq!(report.retries, 1);
    assert_eq!(mock.requests_of(Op::HeadObject).len(), 5);
    assert_eq!(mock.requests_of(Op::PutObject).len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_size_uploads_without_a_comparison_read() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (small, small_bytes) = source(dir.path(), "small.bin", 100, 5);
    let (large, large_bytes) = source(dir.path(), "large.bin", 2 * PART + 7, 6);
    // the same bytes one short: the CRCs differ too, but only the sizes are compared
    mock.put_object("/bucket/small", &small_bytes[..99]);
    mock.put_object("/bucket/large", &large_bytes[..large_bytes.len() - 1]);
    let (uploader, events) = uploader();

    let report = run(
        &uploader,
        skip_job(&small, &mock, "small", ContentDigest::Report),
    )
    .await;
    uploaded(&report);
    assert_eq!(report.blake3.unwrap().to_string(), hex(&small_bytes));
    let report = run(
        &uploader,
        skip_job(&large, &mock, "large", ContentDigest::Report),
    )
    .await;
    uploaded(&report);
    assert_eq!(report.blake3.unwrap().to_string(), hex(&large_bytes));
    assert_eq!(mock.object("/bucket/small").unwrap().data, small_bytes);
    assert_eq!(mock.object("/bucket/large").unwrap().data, large_bytes);
    assert_eq!(mock.requests_of(Op::HeadObject).len(), 2);
    assert_eq!(comparisons(&events), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_without_a_full_object_crc_uploads_without_a_comparison_read() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (small, small_bytes) = source(dir.path(), "small.bin", 100, 7);
    let (large, large_bytes) = source(dir.path(), "large.bin", 2 * PART + 7, 8);
    // identical bytes on a store that keeps no CRC-64/NVME (R2, MinIO), and one whose checksum
    // is composite, which covers part checksums rather than the bytes
    mock.put_object("/bucket/small", &small_bytes);
    mock.put_object("/bucket/large", &large_bytes);
    mock.put_object("/bucket/composite", &small_bytes);
    {
        let mut state = mock.state.lock().unwrap();
        for path in ["/bucket/small", "/bucket/large"] {
            state.objects.get_mut(path).unwrap().crc64nvme = None;
        }
        state
            .objects
            .get_mut("/bucket/composite")
            .unwrap()
            .checksum_type = Some("COMPOSITE".into());
    }
    let (uploader, events) = uploader();

    for (path, key) in [(&small, "small"), (&large, "large"), (&small, "composite")] {
        let report = run(&uploader, skip_job(path, &mock, key, ContentDigest::None)).await;
        uploaded(&report);
    }
    assert_eq!(mock.requests_of(Op::HeadObject).len(), 3);
    assert_eq!(mock.requests_of(Op::PutObject).len(), 2);
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 1);
    // the uploads stored a full-object CRC this time
    assert_eq!(
        mock.object("/bucket/large").unwrap().crc64nvme,
        Some(crc64nvme(&large_bytes))
    );
    assert_eq!(comparisons(&events), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn matching_bytes_are_skipped_with_exact_blake3() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = direct_dir();
    let (small, small_bytes) = source(dir.path(), "small.bin", 100, 9);
    // three power-of-two parts, the last one short
    let (large, large_bytes) = source(dir.path(), "large.bin", 2 * POW2_PART + 3 * MIB + 5, 10);
    let stored_small = mock.put_object("/bucket/small", &small_bytes);
    let stored_large = mock.put_object("/bucket/large", &large_bytes);
    let (uploader, events) = uploader();

    let report = run(
        &uploader,
        skip_job(&small, &mock, "small", ContentDigest::Report),
    )
    .await;
    assert_eq!(
        skipped(&report),
        (
            stored_small.etag.as_str(),
            Crc64Nvme::from_u64(crc64nvme(&small_bytes))
        )
    );
    assert_eq!(report.method, UploadMethod::Single);
    assert_eq!(report.blake3.unwrap().to_string(), hex(&small_bytes));
    assert_eq!((report.sent_bytes, report.confirmed_bytes), (0, 0));

    let report = run(
        &uploader,
        skip_job(&large, &mock, "large", ContentDigest::Report),
    )
    .await;
    assert_eq!(
        skipped(&report),
        (
            stored_large.etag.as_str(),
            Crc64Nvme::from_u64(crc64nvme(&large_bytes))
        )
    );
    let UploadMethod::Multipart { plan } = report.method else {
        panic!("expected multipart, got {:?}", report.method);
    };
    assert_eq!((plan.part_size(), plan.count()), (POW2_PART, 3));
    // the comparison read the parts as the upload would have
    assert_eq!(report.read_mode, Some(DIRECT_HERE));
    assert_eq!(report.blake3.unwrap().to_string(), hex(&large_bytes));
    assert_eq!((report.sent_bytes, report.confirmed_bytes), (0, 0));
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(json["status"], "skipped");
    assert_eq!(json["etag"], stored_large.etag.as_str());

    // with no checksum sent, the comparison still computes the CRC, and needs no report
    let (unchecksummed, _) = unchecksummed_uploader();
    for (path, key) in [(&small, "small"), (&large, "large")] {
        let report = run(
            &unchecksummed,
            skip_job(path, &mock, key, ContentDigest::None),
        )
        .await;
        skipped(&report);
        assert_eq!(report.blake3, None);
    }

    assert_eq!(writes(&mock), 0);
    assert_eq!(mock.requests_of(Op::HeadObject).len(), 4);
    assert_eq!(comparisons(&events), 2);
    assert_eq!(
        mock.object("/bucket/large").unwrap().etag,
        stored_large.etag
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_different_crc_uploads_and_replaces_the_object() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (small, small_bytes) = source(dir.path(), "small.bin", 100, 11);
    let (large, large_bytes) = source(dir.path(), "large.bin", 2 * PART + 7, 12);
    // the same sizes, other bytes
    mock.put_object("/bucket/small", &crate::support::data(100, 111));
    mock.put_object(
        "/bucket/large",
        &crate::support::data(large_bytes.len(), 112),
    );
    let (uploader, events) = uploader();

    let report = run(
        &uploader,
        skip_job(&small, &mock, "small", ContentDigest::Report),
    )
    .await;
    let (_, crc, _) = uploaded(&report);
    assert_eq!(crc, Some(Crc64Nvme::from_u64(crc64nvme(&small_bytes))));
    assert_eq!(report.blake3.unwrap().to_string(), hex(&small_bytes));
    let report = run(
        &uploader,
        skip_job(&large, &mock, "large", ContentDigest::Report),
    )
    .await;
    uploaded(&report);
    assert_eq!(report.blake3.unwrap().to_string(), hex(&large_bytes));
    assert_eq!(mock.object("/bucket/small").unwrap().data, small_bytes);
    assert_eq!(mock.object("/bucket/large").unwrap().data, large_bytes);
    assert_eq!(comparisons(&events), 2);
    assert_eq!(mock.requests_of(Op::PutObject).len(), 1);
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 1);

    // without checksums, the CRC computed for the comparison is not sent with the upload
    mock.put_object("/bucket/plain", &crate::support::data(100, 113));
    let (unchecksummed, _) = unchecksummed_uploader();
    let report = run(
        &unchecksummed,
        skip_job(&small, &mock, "plain", ContentDigest::None),
    )
    .await;
    let (_, crc, _) = uploaded(&report);
    assert_eq!(crc, None);
    let put = mock.requests_of(Op::PutObject).pop().unwrap();
    assert!(put.target.ends_with("/plain"), "{}", put.target);
    assert!(!put.headers.contains_key("x-amz-checksum-crc64nvme"));
    let stored = mock.object("/bucket/plain").unwrap();
    assert_eq!((stored.data, stored.crc64nvme), (small_bytes.into(), None));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_stored_object_must_carry_this_uploads_metadata() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, bytes) = source(dir.path(), "m.bin", 100, 13);
    let digest_hex = hex(&bytes);
    mock.put_object("/bucket/m", &bytes);
    let (uploader, events) = uploader();
    let digest = ContentDigest::metadata("blake3").unwrap();

    // the bytes match, but the object lacks the digest this upload attaches: it is uploaded
    let report = run(&uploader, skip_job(&path, &mock, "m", digest.clone())).await;
    uploaded(&report);
    assert_eq!(
        mock.object("/bucket/m").unwrap().metadata["x-amz-meta-blake3"],
        digest_hex
    );
    assert_eq!(comparisons(&events), 0);

    // now it carries it: skipped, reporting the hash-ahead BLAKE3, whose pass also took the CRC
    let report = run(&uploader, skip_job(&path, &mock, "m", digest.clone())).await;
    skipped(&report);
    assert_eq!(report.blake3.unwrap().to_string(), digest_hex);
    assert_eq!(mock.requests_of(Op::PutObject).len(), 1);
    assert_eq!(comparisons(&events), 0);

    // other user metadata is uploaded; metadata only the stored object has is not compared
    let mut metadata = ObjectMetadata::new();
    metadata.insert("run", "2").unwrap();
    let with_run = UploadJob {
        metadata: metadata.clone(),
        ..skip_job(&path, &mock, "m", ContentDigest::None)
    };
    uploaded(&run(&uploader, with_run.clone()).await);
    assert_eq!(mock.requests_of(Op::PutObject).len(), 2);
    let without_run = skip_job(&path, &mock, "m", ContentDigest::None);
    skipped(&run(&uploader, without_run).await);
    skipped(&run(&uploader, with_run).await);
    assert_eq!(mock.requests_of(Op::PutObject).len(), 2);
    assert_eq!(comparisons(&events), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_metadata_digest_compares_the_crc_its_hash_took() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (large, large_bytes) = source(dir.path(), "large.bin", 2 * PART + 7, 15);
    let (uploader, events) = uploader();
    let digest = ContentDigest::metadata("blake3").unwrap();
    let crc = Crc64Nvme::from_u64(crc64nvme(&large_bytes));

    // a multipart upload, then a rerun skipped on the CRC its metadata hash took
    uploaded(&run(&uploader, skip_job(&large, &mock, "large", digest.clone())).await);
    let mark = mock.mark();
    let report = run(&uploader, skip_job(&large, &mock, "large", digest.clone())).await;
    assert_eq!(skipped(&report).1, crc);
    assert_eq!(report.blake3.unwrap().to_string(), hex(&large_bytes));
    let ops: Vec<Op> = mock.requests()[mark..]
        .iter()
        .filter_map(|r| r.op)
        .collect();
    assert_eq!(ops, [Op::HeadObject]);

    // the stored object keeps the digest but not the bytes: the upload replaces it
    mock.state
        .lock()
        .unwrap()
        .objects
        .get_mut("/bucket/large")
        .unwrap()
        .crc64nvme = Some(crc.value() ^ 1);
    uploaded(&run(&uploader, skip_job(&large, &mock, "large", digest.clone())).await);
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 2);
    assert_eq!(
        mock.object("/bucket/large").unwrap().crc64nvme,
        Some(crc.value())
    );

    // a split file with object and whole-file digests: each range's CRC comes from the one
    // hash pass over the file
    let ranges = [
        LocalRange {
            offset: 0,
            len: 2 * PART,
        },
        LocalRange {
            offset: 2 * PART,
            len: 100,
        },
    ];
    let (split, whole) = source(dir.path(), "split.bin", 2 * PART + 100, 16);
    let mut plan = UploadPlan::default();
    for (i, range) in ranges.iter().enumerate() {
        plan.jobs.push(UploadJob {
            source: UploadSource::open_range(&split, *range).unwrap(),
            ..skip_job(&split, &mock, &format!("split.{i}"), digest.clone())
        });
    }
    plan.whole_files.push(WholeFileDigest {
        jobs: vec![0, 1],
        mode: WholeFileDigestMode::metadata("whole-blake3").unwrap(),
    });
    let report = uploader
        .upload_plan(&plan, BulkUploadOptions::default())
        .await
        .unwrap();
    assert_eq!(report.already_stored(), 0);
    let mark = mock.mark();
    let report = uploader
        .upload_plan(&plan, BulkUploadOptions::default())
        .await
        .unwrap();
    assert_eq!(report.already_stored(), 2);
    for (object, range) in report.objects.iter().zip(&ranges) {
        let bytes = &whole[range.offset as usize..][..range.len as usize];
        assert_eq!(skipped(object).1, Crc64Nvme::from_u64(crc64nvme(bytes)));
        assert_eq!(object.blake3.unwrap().to_string(), hex(bytes));
    }
    assert_eq!(
        mock.requests().len() - mark,
        2,
        "two HEADs and nothing else"
    );
    assert_eq!(comparisons(&events), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_file_reports_its_whole_blake3_from_skipped_and_uploaded_ranges() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    // two multipart ranges of two 8 MiB parts and a single-PUT tail
    let ranges = [
        LocalRange {
            offset: 0,
            len: 2 * POW2_PART,
        },
        LocalRange {
            offset: 2 * POW2_PART,
            len: 2 * POW2_PART,
        },
        LocalRange {
            offset: 4 * POW2_PART,
            len: 3 * MIB + 19,
        },
    ];
    let total = ranges.iter().map(|range| range.len).sum();
    let (path, whole) = source(dir.path(), "split.bin", total, 14);
    let slice = |range: &LocalRange| &whole[range.offset as usize..][..range.len as usize];
    // another machine already uploaded the middle range and the tail
    mock.put_object("/bucket/split.part-0001", slice(&ranges[1]));
    mock.put_object("/bucket/split.part-0002", slice(&ranges[2]));

    let mut plan = UploadPlan::default();
    for (i, range) in ranges.iter().enumerate() {
        plan.jobs.push(UploadJob {
            source: UploadSource::open_range(&path, *range).unwrap(),
            ..skip_job(
                &path,
                &mock,
                &format!("split.part-{i:04}"),
                ContentDigest::Report,
            )
        });
    }
    plan.whole_files.push(WholeFileDigest {
        jobs: vec![0, 1, 2],
        mode: WholeFileDigestMode::Report,
    });
    let (uploader, events) = uploader_on(transport_config(), config(4 * POW2_PART, 4 * MIB));

    let report = uploader
        .upload_plan(&plan, BulkUploadOptions::default())
        .await
        .unwrap();
    uploaded(&report.objects[0]);
    skipped(&report.objects[1]);
    skipped(&report.objects[2]);
    assert_eq!(report.objects[2].method, UploadMethod::Single);
    for (object, range) in report.objects.iter().zip(&ranges) {
        assert_eq!(object.blake3.unwrap().to_string(), hex(slice(range)));
    }
    assert_eq!(
        report.whole_files[0].blake3.unwrap().to_string(),
        hex(&whole)
    );
    assert_eq!(
        (report.already_stored(), report.has_unsettled()),
        (2, false)
    );
    assert_eq!(mock.requests_of(Op::HeadObject).len(), 3);
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 1);
    assert_eq!(mock.requests_of(Op::UploadPart).len(), 2);
    assert_eq!(mock.requests_of(Op::PutObject).len(), 0);
    assert_eq!(
        mock.object("/bucket/split.part-0000").unwrap().data,
        slice(&ranges[0])
    );
    assert_eq!(comparisons(&events), 2);

    // run again: every range is stored, including the first one, which starts at offset 0
    let mark = mock.mark();
    let report = uploader
        .upload_plan(&plan, BulkUploadOptions::default())
        .await
        .unwrap();
    assert_eq!(report.already_stored(), 3);
    assert_eq!(
        report.whole_files[0].blake3.unwrap().to_string(),
        hex(&whole)
    );
    assert_eq!(report.sent_bytes(), 0);
    assert_eq!(
        mock.requests().len() - mark,
        3,
        "three HEADs and nothing else"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streams_and_growing_files_cannot_skip() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (path, _) = source(dir.path(), "g.bin", 10, 15);
    let (uploader, _) = uploader();

    let err = uploader
        .writer(WriterJob {
            target: blob_beam::upload::UploadTarget::s3(
                target(&mock, "stream"),
                Overwrite::IfChecksumDiffers,
            ),
            metadata: ObjectMetadata::new(),
            digest: StreamDigest::None,
            part_size: StreamPartSize::Default,
        })
        .expect_err("a stream is refused");
    assert!(
        format!("{err:#}").contains("a stream cannot give"),
        "{err:#}"
    );

    let (_progress, follow) = watch::channel(GrowingLen::Committed(0));
    let err = uploader
        .prepare_growing(GrowingJob {
            source: GrowingFile::open(&path, follow).unwrap(),
            target: blob_beam::upload::UploadTarget::s3(
                target(&mock, "growing"),
                Overwrite::IfChecksumDiffers,
            ),
            metadata: ObjectMetadata::new(),
            digest: StreamDigest::None,
            expected_len: 10,
        })
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("a growing file cannot give"),
        "{err:#}"
    );
    assert!(mock.requests().is_empty());
}

//! Bulk upload scheduler (`Uploader::upload_plan`) end-to-end against the mock S3:
//! up-front plan validation, LPT ordering with `max_open_uploads`, oldest-open-first part
//! scheduling, independent small lane with buffer reservation, split ranges with whole-file
//! BLAKE3 (both single-pass `Report` and hash-ahead `Metadata`), progress events and counters,
//! and fatal-error draining that preserves interrupted multipart journals for resume

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Semaphore;

use blob_beam::transport::{Transport, TransportConfig};
use blob_beam::upload::{
    BulkUploadOptions, ContentDigest, LocalRange, MetadataName, ObjectMetadata, Overwrite,
    StateDir, UploadEvent, UploadJob, UploadMethod, UploadPlan, UploadSource, Uploader,
    WholeFileDigest, WholeFileDigestMode,
};

use crate::mock_s3::{Fault, MockS3, Op};
use crate::support::{DEADLOCK_GUARD, transport_config};
use crate::upload::{MIB, PART, config_in, job, source, target, uploaded};
use crate::write::{REGION, credentials};

/// Power-of-two part size that 5 MiB rounds up to for BLAKE3 reports
const POW2_PART: u64 = 8 * MIB;

/// The suite's transport with `connections` requests
fn with_connections(connections: usize) -> TransportConfig {
    TransportConfig {
        connections: NonZeroUsize::new(connections).unwrap(),
        ..transport_config()
    }
}

fn make_uploader(
    state: &std::path::Path,
    connections: usize,
    memory: u64,
    single_put_max: u64,
) -> (Uploader, Arc<Mutex<Vec<UploadEvent>>>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = events.clone();
    let transport = with_connections(connections);
    let cfg = config_in(StateDir::new(state).unwrap(), memory, single_put_max);
    let uploader = Uploader::with_transport(
        Transport::new(transport).unwrap(),
        cfg,
        Arc::new(move |event| sink.lock().unwrap().push(event.clone())),
    );
    (uploader, events)
}

/// Waits until the `PutObject` `uploader` has on the wire gets its reply; a fatal reply stops
/// the plan in the same step that takes the PUT off the wire, with nothing to wait for in
/// between, so once this returns the stop is raised before any reply released afterwards can
/// reach a session
async fn put_replied(uploader: &Uploader) {
    while uploader.counters().active_puts > 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plan_preparation_refuses_collisions_and_bad_groups_before_sending() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let (a_path, _) = source(dir.path(), "a.bin", 2 * POW2_PART, 101);
    let (b_path, _) = source(dir.path(), "b.bin", POW2_PART, 102);
    let (uploader, _) = make_uploader(&state, 4, 4 * POW2_PART, MIB);

    // colliding targets
    let plan = UploadPlan {
        jobs: vec![
            job(&a_path, target(&mock, "dup"), Overwrite::Always),
            job(&b_path, target(&mock, "dup"), Overwrite::Always),
        ],
        whole_files: Vec::new(),
        growing: Vec::new(),
    };
    let err = uploader
        .upload_plan(&plan, BulkUploadOptions::default())
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("more than once"), "{err:#}");

    // misaligned split offset for WholeFileDigestMode::Report (must be multiple of 8 MiB)
    let misaligned = UploadPlan {
        jobs: vec![
            UploadJob {
                source: UploadSource::open_range(
                    &a_path,
                    LocalRange {
                        offset: 0,
                        len: 5 * MIB,
                    },
                )
                .unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "m.part-0"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::Report,
            },
            UploadJob {
                source: UploadSource::open_range(
                    &a_path,
                    LocalRange {
                        offset: 5 * MIB,
                        len: 2 * POW2_PART - 5 * MIB,
                    },
                )
                .unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "m.part-1"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::Report,
            },
        ],
        whole_files: vec![WholeFileDigest {
            jobs: vec![0, 1],
            mode: WholeFileDigestMode::Report,
        }],
        growing: Vec::new(),
    };
    let err = uploader.prepare_plan(&misaligned).unwrap_err();
    assert!(format!("{err:#}").contains("multiples of"), "{err:#}");

    // non-contiguous group (gap)
    let gap = UploadPlan {
        jobs: vec![UploadJob {
            source: UploadSource::open_range(
                &a_path,
                LocalRange {
                    offset: 0,
                    len: POW2_PART,
                },
            )
            .unwrap(),
            target: blob_beam::upload::UploadTarget::s3(
                target(&mock, "g.part-0"),
                Overwrite::Always,
            ),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::Report,
        }],
        whole_files: vec![WholeFileDigest {
            jobs: vec![0],
            mode: WholeFileDigestMode::Report,
        }],
        growing: Vec::new(),
    };
    let err = uploader.prepare_plan(&gap).unwrap_err();
    assert!(format!("{err:#}").contains("not the whole"), "{err:#}");

    // colliding metadata keys between job digest and whole-file metadata digest
    let meta_clash = UploadPlan {
        jobs: vec![UploadJob {
            source: UploadSource::open(&b_path).unwrap(),
            target: blob_beam::upload::UploadTarget::s3(target(&mock, "clash"), Overwrite::Always),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::metadata("blake3").unwrap(),
        }],
        whole_files: vec![WholeFileDigest {
            jobs: vec![0],
            mode: WholeFileDigestMode::metadata("blake3").unwrap(),
        }],
        growing: Vec::new(),
    };
    let err = uploader.prepare_plan(&meta_clash).unwrap_err();
    assert!(format!("{err:#}").contains("requested twice"), "{err:#}");

    // nothing was sent on any refused plan
    assert!(mock.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_lane_runs_lpt_capped_by_max_open_uploads_and_oldest_session_first() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    // four multipart objects of distinct sizes, submitted smallest-first in the plan
    let sizes = [
        ("s1", PART + 100),
        ("s2", 2 * PART + 100),
        ("s3", 3 * PART + 100),
        ("s4", 4 * PART + 100),
    ];
    let mut plan = UploadPlan::default();
    let mut expected = Vec::new();
    for (i, (name, len)) in sizes.iter().enumerate() {
        let (path, bytes) = source(dir.path(), name, *len, 200 + i as u64);
        expected.push((format!("/bucket/{name}"), bytes));
        plan.jobs
            .push(job(&path, target(&mock, name), Overwrite::Always));
    }

    // each session journals before its Create, so one session can lag the other by a whole
    // upload; these gates keep the request log in the order the scheduler opened them:
    // - the first Create waits until the second arrives, so s4 and s3 both create before
    //   either can finish and free a slot
    // - s3's Complete waits until s2's Create arrives, so the first slot to free is s4's and
    //   the second (s3's, which opens s1) frees only after s2 has created
    let first_create = Arc::new(Semaphore::new(0));
    let second_create = Arc::new(Semaphore::new(0));
    let first_create_gate = Arc::new(Semaphore::new(0));
    let s2_create = Arc::new(Semaphore::new(0));
    let s3_complete_gate = Arc::new(Semaphore::new(0));
    // an open gate: these only report arrival
    let open = || Arc::new(Semaphore::new(1));
    mock.fault(
        Op::CreateMultipartUpload,
        None,
        Fault::WaitThen {
            arrived: Some(first_create.clone()),
            gate: first_create_gate.clone(),
            then: None,
        },
        1,
    );
    mock.fault(
        Op::CreateMultipartUpload,
        None,
        Fault::WaitThen {
            arrived: Some(second_create.clone()),
            gate: open(),
            then: None,
        },
        1,
    );
    mock.fault_at(
        Op::CreateMultipartUpload,
        "/bucket/s2",
        Fault::WaitThen {
            arrived: Some(s2_create.clone()),
            gate: open(),
            then: None,
        },
        1,
    );
    mock.fault_at(
        Op::CompleteMultipartUpload,
        "/bucket/s3",
        Fault::WaitThen {
            arrived: None,
            gate: s3_complete_gate.clone(),
            then: None,
        },
        1,
    );
    let driver = tokio::spawn(async move {
        let _ = first_create.acquire().await;
        let _ = second_create.acquire().await;
        first_create_gate.add_permits(1);
        let _ = s2_create.acquire().await;
        s3_complete_gate.add_permits(1);
    });

    // one buffer makes one part worker, so parts go strictly one at a time in the order the
    // worker pops them; a second connection carries the Creates and Completes held above
    let (uploader, _) = make_uploader(&state, 2, PART, MIB);
    let options = BulkUploadOptions {
        max_open_uploads: NonZeroUsize::new(2).unwrap(),
        ..BulkUploadOptions::default()
    };
    // a scheduler that opened out of LPT order would leave a gate shut
    let report = tokio::time::timeout(DEADLOCK_GUARD, uploader.upload_plan(&plan, options))
        .await
        .expect("the plan opened its uploads out of LPT order")
        .unwrap();
    driver.await.unwrap();
    assert_eq!(report.objects.len(), 4);
    // report preserves original plan order, even though execution ran LPT
    assert!(report.objects[0].target.to_string().ends_with("/s1"));
    assert!(report.objects[3].target.to_string().ends_with("/s4"));
    for (path, bytes) in &expected {
        assert_eq!(mock.object(path).unwrap().data, *bytes);
    }

    // check LPT: s4 and s3 must open before s2, which must open before s1
    let creates: Vec<String> = mock
        .requests_of(Op::CreateMultipartUpload)
        .into_iter()
        .map(|r| r.target.split('?').next().unwrap().to_string())
        .collect();
    assert_eq!(creates.len(), 4);
    let first_two: BTreeSet<&str> = creates[..2].iter().map(String::as_str).collect();
    assert_eq!(first_two, BTreeSet::from(["/bucket/s4", "/bucket/s3"]));
    assert_eq!(creates[2], "/bucket/s2");
    assert_eq!(creates[3], "/bucket/s1");

    // oldest open session first: a session submits all its parts at once, so once the one
    // worker pops s4's first part (open_seq 0), it pops every other s4 part before any part
    // of s3 still queued
    let requests = mock.requests();
    let part_keys: Vec<&str> = requests
        .iter()
        .filter(|r| r.op == Some(Op::UploadPart))
        .map(|r| r.target.split('?').next().unwrap())
        .collect();
    let first_s4 = part_keys.iter().position(|k| *k == "/bucket/s4").unwrap();
    let last_s4 = part_keys.iter().rposition(|k| *k == "/bucket/s4").unwrap();
    assert!(
        part_keys[first_s4..=last_s4]
            .iter()
            .all(|k| *k == "/bucket/s4"),
        "parts of s4 were interleaved with a younger session's: {part_keys:?}"
    );
    // max_open_uploads = 2 was never exceeded; the server's own count, since the request log
    // records a held Create or Complete when it arrives, not when it takes effect
    let peak = mock.peak_open_uploads();
    assert!(peak <= 2, "max open uploads {peak} exceeded cap of 2");
    assert_eq!(mock.open_uploads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_puts_keep_their_share_of_connections_while_parts_hold_the_rest() {
    keep_a_connection_for_small_puts(8).await;
    // one stream finishes each PUT before the next starts, and the share stays held in between
    keep_a_connection_for_small_puts(1).await;
}

async fn keep_a_connection_for_small_puts(small_streams: usize) {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    // six parts, the first three to reach the store held there until a fourth arrives, and 32
    // PUTs of 20 ms each, the first held until those three parts arrive. Parts reach the wire
    // in whatever order their reads finish, so the holds go by arrival, not part number. With
    // three parts held, a fourth goes only once the small lane is idle and has given its
    // connection back, so the held parts keep theirs for as long as the PUTs take, however slow
    // the machine is, and every PUT goes while they hold the rest
    let mut plan = UploadPlan::default();
    let (big_path, big_bytes) = source(dir.path(), "big.bin", 6 * PART, 400);
    plan.jobs
        .push(job(&big_path, target(&mock, "big"), Overwrite::Always));
    let first_parts = Arc::new(Semaphore::new(0));
    let fourth_part = Arc::new(Semaphore::new(0));
    let first_parts_gate = Arc::new(Semaphore::new(0));
    let first_put_gate = Arc::new(Semaphore::new(0));
    mock.fault(
        Op::UploadPart,
        None,
        Fault::WaitThen {
            arrived: Some(first_parts.clone()),
            gate: first_parts_gate.clone(),
            then: None,
        },
        3,
    );
    mock.fault(
        Op::UploadPart,
        None,
        Fault::WaitThen {
            arrived: Some(fourth_part.clone()),
            gate: Arc::new(Semaphore::new(1)),
            then: None,
        },
        1,
    );
    let put_delay = || Fault::DelayResponse(Duration::from_millis(20));
    mock.fault(
        Op::PutObject,
        None,
        Fault::WaitThen {
            arrived: None,
            gate: first_put_gate.clone(),
            then: Some(Box::new(put_delay())),
        },
        1,
    );
    mock.fault(Op::PutObject, None, put_delay(), 31);
    let driver = tokio::spawn(async move {
        let _ = first_parts.acquire_many(3).await;
        first_put_gate.add_permits(1);
        let _ = fourth_part.acquire().await;
        first_parts_gate.add_permits(1);
    });
    let mut small_expected = Vec::new();
    for i in 0..32 {
        let name = format!("small-{i:02}.bin");
        let (path, bytes) = source(dir.path(), &name, 4096 + i, 410 + i);
        small_expected.push((format!("/bucket/{name}"), bytes));
        plan.jobs
            .push(job(&path, target(&mock, &name), Overwrite::Always));
    }

    // four connections: while the small lane has work it keeps min(small_streams, 4 / 4) = 1
    // of them, so parts hold at most three
    let (uploader, _) = make_uploader(&state, 4, 8 * PART, MIB);
    let options = BulkUploadOptions {
        small_streams: NonZeroUsize::new(small_streams).unwrap(),
        ..BulkUploadOptions::default()
    };
    // a small lane without its connection would leave the first PUT, and a large lane never
    // given the fourth connection back the first parts, held
    let report = tokio::time::timeout(DEADLOCK_GUARD, uploader.upload_plan(&plan, options))
        .await
        .expect("the first PUT or the fourth part never went")
        .unwrap();
    driver.await.unwrap();
    assert_eq!(mock.object("/bucket/big").unwrap().data, big_bytes);
    for (path, bytes) in &small_expected {
        assert_eq!(mock.object(path).unwrap().data, *bytes);
    }
    // once the small lane drained, parts had all four: the fourth went while three were held
    assert_eq!(report.peak_active_parts, 4);

    // the PUTs kept a connection while three parts held the rest, so all of them went out
    // before the fourth part; sharing one queue, the PUTs after the first few would
    // wait behind every queued part
    let requests = mock.requests();
    let last_put = requests
        .iter()
        .rposition(|request| request.op == Some(Op::PutObject))
        .unwrap();
    let parts_before = requests[..last_put]
        .iter()
        .filter(|request| request.op == Some(Op::UploadPart))
        .count();
    assert!(
        parts_before <= 3,
        "{parts_before} parts went before the last PUT with {small_streams} small streams"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_lane_makes_progress_with_buffer_reservation_and_tracks_activity() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    let mut plan = UploadPlan::default();
    let (big_path, big_bytes) = source(dir.path(), "big.bin", 3 * PART + 7, 300);
    plan.jobs
        .push(job(&big_path, target(&mock, "big"), Overwrite::Always));

    // hold all 3 parts of `big` briefly so the large lane saturates its capped buffers while
    // small PUTs run concurrently through their reserved buffer space
    for part in 1..=3 {
        mock.fault(
            Op::UploadPart,
            Some(part),
            Fault::DelayResponse(Duration::from_millis(250)),
            1,
        );
    }

    let mut small_expected = Vec::new();
    for i in 0..24 {
        let name = format!("small-{i:02}.bin");
        let (path, bytes) = source(dir.path(), &name, 16 * 1024 + i as u64 * 13, 310 + i as u64);
        small_expected.push((format!("/bucket/{name}"), bytes));
        plan.jobs
            .push(job(&path, target(&mock, &name), Overwrite::Always));
    }

    // 2 parts of memory (10 MiB) + small files: small lane gets reserved buffer headroom while
    // large lane stays capped at <= 1 part until small lane finishes
    let (uploader, events) = make_uploader(&state, 8, 2 * PART, MIB);
    let options = BulkUploadOptions {
        max_open_uploads: NonZeroUsize::new(4).unwrap(),
        small_streams: NonZeroUsize::new(8).unwrap(),
        progress_interval: Some(Duration::from_millis(40)),
        ..BulkUploadOptions::default()
    };
    let report = uploader.upload_plan(&plan, options).await.unwrap();
    assert_eq!(report.objects.len(), 25);
    assert_eq!(mock.object("/bucket/big").unwrap().data, big_bytes);
    for (path, bytes) in &small_expected {
        assert_eq!(mock.object(path).unwrap().data, *bytes);
    }
    assert!(report.peak_active_parts >= 1);
    assert!(report.peak_active_puts >= 1);
    assert_eq!(uploader.counters().active_parts, 0);
    assert_eq!(uploader.counters().active_puts, 0);
    assert_eq!(uploader.counters().bytes_confirmed, report.total_bytes());

    // verify progress events fired during the run
    let progress_count = events
        .lock()
        .unwrap()
        .iter()
        .filter(|e| matches!(e, UploadEvent::Progress { .. }))
        .count();
    assert!(progress_count >= 1, "expected at least one Progress event");

    // verify small PUTs landed BEFORE big's Complete (i.e. small lane was not blocked behind big)
    let requests = mock.requests();
    let big_complete = requests
        .iter()
        .position(|r| r.op == Some(Op::CompleteMultipartUpload))
        .unwrap();
    let puts_before_complete = requests[..big_complete]
        .iter()
        .filter(|r| r.op == Some(Op::PutObject))
        .count();
    assert_eq!(
        puts_before_complete, 24,
        "all 24 small files finished via the independent small lane while big was still uploading"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_ranges_report_exact_object_and_whole_file_blake3_concurrently() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    // one file split into 3 ranges: 16 MiB (2 parts), 16 MiB (2 parts), and 3 MiB + 19 (single
    // PUT tail!) — tests multipart + single-PUT tail + uneven final chunk + concurrent splits
    let r0 = LocalRange {
        offset: 0,
        len: 2 * POW2_PART,
    };
    let r1 = LocalRange {
        offset: 2 * POW2_PART,
        len: 2 * POW2_PART,
    };
    let r2 = LocalRange {
        offset: 4 * POW2_PART,
        len: 3 * MIB + 19,
    };
    let total_len = r0.len + r1.len + r2.len;
    let (file_path, whole_bytes) = source(dir.path(), "split.bin", total_len, 400);

    // hold part 1 of the first upload briefly so range 0 and range 1 upload concurrently
    mock.fault(
        Op::UploadPart,
        Some(1),
        Fault::DelayResponse(Duration::from_millis(200)),
        1,
    );

    let ranges = [r0, r1, r2];
    let mut plan = UploadPlan::default();
    for (i, &range) in ranges.iter().enumerate() {
        plan.jobs.push(UploadJob {
            source: UploadSource::open_range(&file_path, range).unwrap(),
            target: blob_beam::upload::UploadTarget::s3(
                target(&mock, &format!("split.bin.part-{i:04}")),
                Overwrite::Always,
            ),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::Report,
        });
    }
    plan.whole_files.push(WholeFileDigest {
        jobs: vec![0, 1, 2],
        mode: WholeFileDigestMode::Report,
    });

    // single_put_max = 4 MiB so r0/r1 go multipart (8 MiB power-of-two parts) and r2 goes as
    // a single PUT
    let (uploader, _) = make_uploader(&state, 6, 4 * POW2_PART, 4 * MIB);
    let report = uploader
        .upload_plan(&plan, BulkUploadOptions::default())
        .await
        .unwrap();

    assert_eq!(report.objects.len(), 3);
    assert!(matches!(
        report.objects[0].method,
        UploadMethod::Multipart { .. }
    ));
    assert!(matches!(
        report.objects[1].method,
        UploadMethod::Multipart { .. }
    ));
    assert_eq!(report.objects[2].method, UploadMethod::Single);

    // differential check: every object's bytes & BLAKE3 match the slice, and whole-file BLAKE3
    // matches blake3::hash of the whole file
    for (i, &range) in ranges.iter().enumerate() {
        let slice = &whole_bytes[range.offset as usize..][..range.len as usize];
        let stored = mock
            .object(&format!("/bucket/split.bin.part-{i:04}"))
            .unwrap();
        assert_eq!(stored.data, slice);
        uploaded(&report.objects[i]);
        assert_eq!(
            report.objects[i].blake3.unwrap().to_string(),
            blake3::hash(slice).to_hex().as_str(),
            "object {i} BLAKE3 mismatch"
        );
    }
    assert_eq!(report.whole_files.len(), 1);
    assert_eq!(
        report.whole_files[0].blake3.unwrap().to_string(),
        blake3::hash(&whole_bytes).to_hex().as_str(),
        "whole-file BLAKE3 mismatch"
    );
    // verify both multipart split objects overlapped (concurrent split ranges)
    let requests = mock.requests();
    let create_count_before_first_complete = requests
        .iter()
        .take_while(|r| r.op != Some(Op::CompleteMultipartUpload))
        .filter(|r| r.op == Some(Op::CreateMultipartUpload))
        .count();
    assert_eq!(
        create_count_before_first_complete, 2,
        "both multipart split objects opened concurrently"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metadata_hash_ahead_attaches_digest_fields_and_respects_budget() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    // 1 split file (3 ranges) carrying x-amz-meta-blake3, x-amz-meta-whole-blake3,
    // x-amz-meta-whole-parts, plus 1 standalone large file and 3 small files with
    // x-amz-meta-blake3
    let r0 = LocalRange {
        offset: 0,
        len: 2 * PART,
    };
    let r1 = LocalRange {
        offset: 2 * PART,
        len: 2 * PART,
    };
    let r2 = LocalRange {
        offset: 4 * PART,
        len: 500_000,
    };
    let (split_path, split_bytes) = source(dir.path(), "blocks.zst", r0.len + r1.len + r2.len, 500);
    let (standalone_path, standalone_bytes) = source(dir.path(), "index.bin", PART + 1234, 501);

    let mut plan = UploadPlan::default();
    let mut split_meta = ObjectMetadata::new();
    split_meta.insert("whole-parts", "3").unwrap();
    for (i, &range) in [r0, r1, r2].iter().enumerate() {
        plan.jobs.push(UploadJob {
            source: UploadSource::open_range(&split_path, range).unwrap(),
            target: blob_beam::upload::UploadTarget::s3(
                target(&mock, &format!("blocks.zst.part-{i:04}")),
                Overwrite::Always,
            ),
            metadata: split_meta.clone(),
            digest: ContentDigest::metadata("blake3").unwrap(),
        });
    }
    plan.whole_files.push(WholeFileDigest {
        jobs: vec![0, 1, 2],
        mode: WholeFileDigestMode::metadata("whole-blake3").unwrap(),
    });
    plan.jobs.push(UploadJob {
        source: UploadSource::open(&standalone_path).unwrap(),
        target: blob_beam::upload::UploadTarget::s3(target(&mock, "index.bin"), Overwrite::Always),
        metadata: ObjectMetadata::new(),
        digest: ContentDigest::metadata("blake3").unwrap(),
    });

    let mut small_files = Vec::new();
    for i in 0..3 {
        let name = format!("meta-{i}.parquet");
        let (path, bytes) = source(dir.path(), &name, 40_000 + i as u64 * 17, 510 + i as u64);
        small_files.push((name.clone(), bytes));
        plan.jobs.push(UploadJob {
            source: UploadSource::deferred(&path).unwrap(),
            target: blob_beam::upload::UploadTarget::s3(target(&mock, &name), Overwrite::Always),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::metadata("blake3").unwrap(),
        });
    }

    // hash_ahead_bytes smaller than the split file (5 MiB < 20.5 MiB) proves oversized units
    // still run without deadlock
    let (uploader, _) = make_uploader(&state, 6, 4 * PART, MIB);
    let options = BulkUploadOptions {
        hash_ahead_bytes: PART,
        ..BulkUploadOptions::default()
    };
    let report = uploader.upload_plan(&plan, options).await.unwrap();
    assert_eq!(report.objects.len(), 7);

    let whole_hex = blake3::hash(&split_bytes).to_hex().to_string();
    assert_eq!(report.whole_files[0].blake3.unwrap().to_string(), whole_hex);
    for (i, &range) in [r0, r1, r2].iter().enumerate() {
        let slice = &split_bytes[range.offset as usize..][..range.len as usize];
        let slice_hex = blake3::hash(slice).to_hex().to_string();
        let stored = mock
            .object(&format!("/bucket/blocks.zst.part-{i:04}"))
            .unwrap();
        assert_eq!(stored.data, slice);
        assert_eq!(stored.metadata["x-amz-meta-blake3"], slice_hex);
        assert_eq!(stored.metadata["x-amz-meta-whole-blake3"], whole_hex);
        assert_eq!(stored.metadata["x-amz-meta-whole-parts"], "3");
        assert_eq!(report.objects[i].blake3.unwrap().to_string(), slice_hex);
    }

    let standalone_stored = mock.object("/bucket/index.bin").unwrap();
    let standalone_hex = blake3::hash(&standalone_bytes).to_hex().to_string();
    assert_eq!(standalone_stored.data, standalone_bytes);
    assert_eq!(
        standalone_stored.metadata["x-amz-meta-blake3"],
        standalone_hex
    );
    assert_eq!(
        report.objects[3].blake3.unwrap().to_string(),
        standalone_hex
    );

    for (idx, (name, bytes)) in small_files.iter().enumerate() {
        let stored = mock.object(&format!("/bucket/{name}")).unwrap();
        let hex = blake3::hash(bytes).to_hex().to_string();
        assert_eq!(stored.data, *bytes);
        assert_eq!(stored.metadata["x-amz-meta-blake3"], hex);
        assert_eq!(report.objects[4 + idx].blake3.unwrap().to_string(), hex);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fatal_error_drains_and_keeps_interrupted_multipart_journals_for_resume() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    // `keep` (4 parts) is largest so it opens first; parts 3 & 4 block on a gate while part 1
    // lands, then `fail` triggers 403 deterministically before parts 3 & 4 release to drain
    let (keep_path, keep_bytes) = source(dir.path(), "keep.bin", 3 * POW2_PART + 11, 600);
    let (boom_path, boom_bytes) = source(dir.path(), "boom.bin", POW2_PART + 7, 601);
    let (later_path, later_bytes) = source(dir.path(), "later.bin", POW2_PART + 3, 602);
    let (fail_small_path, fail_small_bytes) = source(dir.path(), "fail.bin", 2048, 603);

    let part3_arrived = Arc::new(Semaphore::new(0));
    let part3_gate = Arc::new(Semaphore::new(0));
    let fail_arrived = Arc::new(Semaphore::new(0));
    let fail_gate = Arc::new(Semaphore::new(0));
    mock.fault(
        Op::UploadPart,
        Some(3),
        Fault::WaitThen {
            arrived: Some(part3_arrived.clone()),
            gate: part3_gate.clone(),
            then: None,
        },
        1,
    );
    mock.fault(
        Op::UploadPart,
        Some(4),
        Fault::WaitThen {
            arrived: None,
            gate: part3_gate.clone(),
            then: None,
        },
        1,
    );
    mock.fault(
        Op::PutObject,
        None,
        Fault::WaitThen {
            arrived: Some(fail_arrived.clone()),
            gate: fail_gate.clone(),
            then: Some(Box::new(Fault::Reply {
                status: 403,
                headers: Vec::new(),
                body: "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>".into(),
            })),
        },
        1,
    );

    let plan = UploadPlan {
        jobs: vec![
            UploadJob {
                source: UploadSource::open(&keep_path).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "keep"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::Report,
            },
            UploadJob {
                source: UploadSource::open(&boom_path).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "boom"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::Report,
            },
            UploadJob {
                source: UploadSource::open(&later_path).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "later"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::Report,
            },
            job(&fail_small_path, target(&mock, "fail"), Overwrite::Always),
        ],
        whole_files: Vec::new(),
        growing: Vec::new(),
    };

    let (uploader, _) = make_uploader(&state, 4, 4 * POW2_PART, MIB);
    // release the 403 gate only once `keep` has stored part 1 AND part 3 is held on the wire,
    // then release parts 3 & 4 so in-flight requests drain cleanly
    let mock_state = mock.state.clone();
    let watched = uploader.clone();
    let driver = tokio::spawn(async move {
        let _ = part3_arrived.acquire().await;
        let _ = fail_arrived.acquire().await;
        loop {
            let has_part1 = mock_state
                .lock()
                .unwrap()
                .uploads
                .values()
                .any(|u| u.path == "/bucket/keep" && u.parts.contains_key(&1));
            if has_part1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        fail_gate.add_permits(1);
        // the 403 stops the plan before the held in-flight parts release to drain
        put_replied(&watched).await;
        part3_gate.add_permits(2);
    });
    let options = BulkUploadOptions {
        max_open_uploads: NonZeroUsize::new(1).unwrap(),
        small_streams: NonZeroUsize::new(1).unwrap(),
        ..BulkUploadOptions::default()
    };
    let err = uploader.upload_plan(&plan, options).await.unwrap_err();
    // checked before waiting on the driver, which would wait forever for requests a run that
    // failed early never sent
    assert!(format!("{err:#}").contains("AccessDenied"), "{err:#}");
    driver.await.unwrap();

    // `keep` was interrupted (not failed itself): its multipart upload was NOT aborted and its
    // journal stays on disk for resume
    let keep_uploads = mock.uploads_of("/bucket/keep");
    let journals: Vec<_> = std::fs::read_dir(&state)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "json"))
        .collect();
    assert!(
        !keep_uploads.is_empty() && !journals.is_empty(),
        "interrupted multipart session must keep its open upload ({keep_uploads:?}) and journal ({journals:?})"
    );
    assert!(mock.object("/bucket/later").is_none());

    // now rerun the exact same plan (faults already consumed): `keep` resumes from its journal
    // instead of resending already-acknowledged parts, and every object completes with exact
    // bytes and BLAKE3
    let (uploader2, _) = make_uploader(&state, 4, 4 * POW2_PART, MIB);
    let report = uploader2.upload_plan(&plan, options).await.unwrap();
    assert_eq!(report.objects.len(), 4);
    assert!(
        report.objects[0].parts_resumed >= 1,
        "expected keep to resume journaled parts, got {:?}",
        report.objects[0].parts_resumed
    );
    assert_eq!(mock.object("/bucket/keep").unwrap().data, keep_bytes);
    assert_eq!(mock.object("/bucket/boom").unwrap().data, boom_bytes);
    assert_eq!(mock.object("/bucket/later").unwrap().data, later_bytes);
    assert_eq!(mock.object("/bucket/fail").unwrap().data, fail_small_bytes);
    assert_eq!(
        report.objects[0].blake3.unwrap().to_string(),
        blake3::hash(&keep_bytes).to_hex().as_str()
    );
    assert_eq!(mock.open_uploads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resumed_split_plan_keeps_exact_whole_file_blake3_without_resending_parts() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    // 2 split ranges of 16 MiB each (2 power-of-two 8 MiB parts each) with whole-file Report
    // ONLY (ContentDigest::None per object), plus a failing small file gated on part 1 landing
    let r0 = LocalRange {
        offset: 0,
        len: 2 * POW2_PART,
    };
    let r1 = LocalRange {
        offset: 2 * POW2_PART,
        len: 2 * POW2_PART,
    };
    let (split_path, whole_bytes) = source(dir.path(), "resume-split.bin", r0.len + r1.len, 650);
    let (small_path, small_bytes) = source(dir.path(), "trigger.bin", 1024, 651);

    let part2_arrived = Arc::new(Semaphore::new(0));
    let part2_gate = Arc::new(Semaphore::new(0));
    let fail_arrived = Arc::new(Semaphore::new(0));
    let fail_gate = Arc::new(Semaphore::new(0));
    mock.fault(
        Op::UploadPart,
        Some(2),
        Fault::WaitThen {
            arrived: Some(part2_arrived.clone()),
            gate: part2_gate.clone(),
            then: None,
        },
        2,
    );
    mock.fault(
        Op::PutObject,
        None,
        Fault::WaitThen {
            arrived: Some(fail_arrived.clone()),
            gate: fail_gate.clone(),
            then: Some(Box::new(Fault::Reply {
                status: 403,
                headers: Vec::new(),
                body: "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>".into(),
            })),
        },
        1,
    );

    let plan = UploadPlan {
        jobs: vec![
            UploadJob {
                source: UploadSource::open_range(&split_path, r0).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "rs.part-0"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            },
            UploadJob {
                source: UploadSource::open_range(&split_path, r1).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "rs.part-1"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            },
            job(&small_path, target(&mock, "trigger"), Overwrite::Always),
        ],
        whole_files: vec![WholeFileDigest {
            jobs: vec![0, 1],
            mode: WholeFileDigestMode::Report,
        }],
        growing: Vec::new(),
    };

    let (uploader, _) = make_uploader(&state, 4, 4 * POW2_PART, MIB);
    let mock_state = mock.state.clone();
    let watched = uploader.clone();
    let driver = tokio::spawn(async move {
        let _ = part2_arrived.acquire().await;
        let _ = fail_arrived.acquire().await;
        loop {
            let has_part1 = mock_state
                .lock()
                .unwrap()
                .uploads
                .values()
                .any(|u| u.parts.contains_key(&1));
            if has_part1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        fail_gate.add_permits(1);
        // the 403 stops the plan before the held in-flight parts release to drain
        put_replied(&watched).await;
        part2_gate.add_permits(2);
    });
    let options = BulkUploadOptions {
        max_open_uploads: NonZeroUsize::new(2).unwrap(),
        small_streams: NonZeroUsize::new(1).unwrap(),
        ..BulkUploadOptions::default()
    };
    let err = uploader.upload_plan(&plan, options).await.unwrap_err();
    // checked before waiting on the driver, which would wait forever for requests a run that
    // failed early never sent
    assert!(format!("{err:#}").contains("AccessDenied"), "{err:#}");
    driver.await.unwrap();

    // rerun: resumes journaled parts and produces the exact whole-file BLAKE3 while leaving
    // per-object blake3 as None
    let (uploader2, _) = make_uploader(&state, 4, 4 * POW2_PART, MIB);
    let report = uploader2.upload_plan(&plan, options).await.unwrap();
    assert!(
        report.objects[0].parts_resumed + report.objects[1].parts_resumed >= 1,
        "expected split upload to resume at least one journaled part"
    );
    assert_eq!(
        mock.object("/bucket/rs.part-0").unwrap().data,
        whole_bytes[..r0.len as usize]
    );
    assert_eq!(
        mock.object("/bucket/rs.part-1").unwrap().data,
        whole_bytes[r0.len as usize..]
    );
    assert_eq!(mock.object("/bucket/trigger").unwrap().data, small_bytes);
    assert_eq!(report.objects[0].blake3, None);
    assert_eq!(report.objects[1].blake3, None);
    assert_eq!(
        report.whole_files[0].blake3.unwrap().to_string(),
        blake3::hash(&whole_bytes).to_hex().as_str()
    );
    assert_eq!(mock.open_uploads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_puts_do_not_start_after_fatal_error() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    // 1 connection, 8 small PUTs queued: 403 on the first PUT must stop all 7 waiting PUTs
    // before they ever reach the wire
    mock.fault(
        Op::PutObject,
        None,
        Fault::Reply {
            status: 403,
            headers: Vec::new(),
            body: "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>".into(),
        },
        1,
    );

    let mut plan = UploadPlan::default();
    for i in 0..8usize {
        let (path, _) = source(dir.path(), &format!("q{i}.bin"), 4096, 700 + i as u64);
        plan.jobs.push(job(
            &path,
            target(&mock, &format!("q/{i}")),
            Overwrite::Always,
        ));
    }

    let (uploader, _) = make_uploader(&state, 1, 64 * MIB, MIB);
    let options = BulkUploadOptions {
        small_streams: NonZeroUsize::new(8).unwrap(),
        ..BulkUploadOptions::default()
    };
    let err = uploader.upload_plan(&plan, options).await.unwrap_err();
    assert!(format!("{err:#}").contains("AccessDenied"), "{err:#}");
    assert_eq!(
        mock.requests_of(Op::PutObject).len(),
        1,
        "none of the 7 queued PUTs may start after the first PUT receives 403"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_panic_never_commits_truncated_object_or_hangs() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let (path, _) = source(dir.path(), "panic.bin", PART + MIB, 720);

    // part 2 gets a retryable 503; the event sink panics on `Retrying` inside the part worker
    mock.fault(
        Op::UploadPart,
        Some(2),
        Fault::Reply {
            status: 503,
            headers: Vec::new(),
            body: "<Error><Code>SlowDown</Code></Error>".into(),
        },
        1,
    );

    let transport = TransportConfig {
        connections: NonZeroUsize::new(2).unwrap(),
        ..transport_config()
    };
    let cfg = config_in(StateDir::new(&state).unwrap(), 4 * PART, MIB);
    let uploader = Uploader::with_transport(
        Transport::new(transport).unwrap(),
        cfg,
        Arc::new(|event| {
            if matches!(event, UploadEvent::Retrying { .. }) {
                panic!("simulated event sink panic on retry");
            }
        }),
    );

    let prepared = uploader
        .prepare(job(&path, target(&mock, "panic-obj"), Overwrite::Always))
        .unwrap();
    let err = uploader.upload(&prepared).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("panic"),
        "expected worker panic error, got: {err:#}"
    );
    assert!(
        mock.object("/bucket/panic-obj").is_none(),
        "truncated object must never be committed when a part worker panics"
    );
    assert!(
        mock.requests_of(Op::CompleteMultipartUpload).is_empty(),
        "CompleteMultipartUpload must not be sent with a missing part"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn truncating_source_during_metadata_hashing_returns_error() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let (path, _) = source(dir.path(), "shrink.bin", 2 * MIB, 740);

    let src = UploadSource::open(&path).unwrap();
    // truncate after opening (the exact race that would raise SIGBUS under mmap)
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(1024)
        .unwrap();

    let plan = UploadPlan {
        jobs: vec![UploadJob {
            source: src,
            target: blob_beam::upload::UploadTarget::s3(target(&mock, "shrink"), Overwrite::Always),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::Metadata {
                key: MetadataName::new("blake3").unwrap(),
            },
        }],
        whole_files: Vec::new(),
        growing: Vec::new(),
    };
    let (uploader, _) = make_uploader(&state, 2, 16 * MIB, 4 * MIB);
    let err = uploader
        .upload_plan(&plan, BulkUploadOptions::default())
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("changed") || format!("{err:#}").contains("shrank"),
        "expected clean file-changed/shrank error, got: {err:#}"
    );
    assert!(mock.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_ahead_overlaps_units_larger_than_the_budget_and_keeps_multipart_lpt() {
    // part A: with `hash_ahead_bytes` smaller than either large unit, big2 starts hashing once
    // the bytes of big1 still waiting to upload fall to the budget, so its hash (and then its
    // CreateMultipartUpload) comes while big1's last part is still in flight. Admitting a unit
    // larger than the budget only with zero bytes waiting would hold big2 until big1 finished
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    let (big1_path, big1_bytes) = source(dir.path(), "big1.bin", 2 * PART, 760);
    let (big2_path, big2_bytes) = source(dir.path(), "big2.bin", 2 * PART, 761);
    let (small_path, small_bytes) = source(dir.path(), "small.bin", 40 * 1024, 762);

    // count both creates as they arrive, passing them through
    let creates = Arc::new(Semaphore::new(0));
    mock.fault(
        Op::CreateMultipartUpload,
        None,
        Fault::WaitThen {
            arrived: Some(creates.clone()),
            gate: Arc::new(Semaphore::new(1)),
            then: None,
        },
        2,
    );
    // hold big1's part 2 until big2's create has arrived
    let part2_gate = Arc::new(Semaphore::new(0));
    mock.fault(
        Op::UploadPart,
        Some(2),
        Fault::WaitThen {
            arrived: None,
            gate: part2_gate.clone(),
            then: None,
        },
        1,
    );
    let release = tokio::spawn(async move {
        creates.acquire_many(2).await.unwrap().forget();
        part2_gate.add_permits(1);
    });

    let meta_digest = || ContentDigest::Metadata {
        key: MetadataName::new("blake3").unwrap(),
    };
    let plan = UploadPlan {
        jobs: vec![
            UploadJob {
                source: UploadSource::open(&big1_path).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "big1"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: meta_digest(),
            },
            UploadJob {
                source: UploadSource::open(&big2_path).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "big2"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: meta_digest(),
            },
            UploadJob {
                source: UploadSource::open(&small_path).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock, "small-meta"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: meta_digest(),
            },
        ],
        whole_files: Vec::new(),
        growing: Vec::new(),
    };

    // budget = 8 MiB: big1 (10 MiB) starts with nothing waiting; once part 1 lands 5 MiB wait,
    // at most the budget, so big2 (10 MiB) is admitted (15 MiB waiting, under budget + one
    // unit); the small unit follows once big2's parts bring the waiting bytes back under it
    let (uploader, _) = make_uploader(&state, 4, 4 * PART, MIB);
    let report = tokio::time::timeout(
        DEADLOCK_GUARD,
        uploader.upload_plan(
            &plan,
            BulkUploadOptions {
                hash_ahead_bytes: 8 * MIB,
                ..BulkUploadOptions::default()
            },
        ),
    )
    .await
    .expect("big2 must hash while big1 is still uploading")
    .unwrap();
    release.await.unwrap();
    let ops: Vec<(Op, String)> = mock
        .requests()
        .into_iter()
        .filter_map(|r| Some((r.op?, r.target.split('?').next()?.to_string())))
        .collect();
    let position = |op: Op, key: &str| ops.iter().position(|(o, t)| *o == op && t == key).unwrap();
    assert!(
        position(Op::CreateMultipartUpload, "/bucket/big2")
            < position(Op::CompleteMultipartUpload, "/bucket/big1"),
        "big2 must be hashed and created before big1 finishes uploading: {ops:?}"
    );
    assert_eq!(report.objects.len(), 3);
    assert_eq!(mock.object("/bucket/big1").unwrap().data, big1_bytes);
    assert_eq!(mock.object("/bucket/big2").unwrap().data, big2_bytes);
    assert_eq!(mock.object("/bucket/small-meta").unwrap().data, small_bytes);
    for (i, name) in ["big1", "big2", "small-meta"].iter().enumerate() {
        let stored = mock.object(&format!("/bucket/{name}")).unwrap();
        assert_eq!(
            stored.metadata["x-amz-meta-blake3"],
            blake3::hash(&stored.data).to_hex().as_str()
        );
        assert_eq!(
            report.objects[i].blake3.unwrap().to_string(),
            blake3::hash(&stored.data).to_hex().as_str()
        );
    }

    // part B: with max_open_uploads = 1, a larger metadata multipart job must take the sole
    // open slot ahead of a smaller non-metadata multipart job
    let mock2 = MockS3::start(Some(credentials()), REGION).await;
    let state2 = dir.path().join("state2");
    let (smaller_plain, _) = source(dir.path(), "smaller-plain.bin", PART + MIB, 763);
    let (larger_meta, _) = source(dir.path(), "larger-meta.bin", 3 * PART, 764);
    let plan2 = UploadPlan {
        jobs: vec![
            job(
                &smaller_plain,
                target(&mock2, "smaller-plain"),
                Overwrite::Always,
            ),
            UploadJob {
                source: UploadSource::open(&larger_meta).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(
                    target(&mock2, "larger-meta"),
                    Overwrite::Always,
                ),
                metadata: ObjectMetadata::new(),
                digest: meta_digest(),
            },
        ],
        whole_files: Vec::new(),
        growing: Vec::new(),
    };
    let (uploader2, _) = make_uploader(&state2, 4, 4 * PART, MIB);
    uploader2
        .upload_plan(
            &plan2,
            BulkUploadOptions {
                max_open_uploads: NonZeroUsize::new(1).unwrap(),
                ..BulkUploadOptions::default()
            },
        )
        .await
        .unwrap();
    let create_keys: Vec<String> = mock2
        .requests_of(Op::CreateMultipartUpload)
        .into_iter()
        .map(|r| r.target.split('?').next().unwrap().to_string())
        .collect();
    assert_eq!(
        create_keys,
        vec!["/bucket/larger-meta", "/bucket/smaller-plain"],
        "larger metadata multipart job must precede smaller non-metadata multipart job"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hashed_jobs_waiting_for_a_slot_do_not_starve_the_hash_stage() {
    // the whole-file group hashes first (22 MiB file) but its ranges (10, 10 and 2 MiB) are
    // smaller than the standalone 15 MiB job hashed after it, so with one open slot the large
    // lane would hold that slot for the standalone job while the group's hashed ranges hold the
    // budget the standalone job's hash waits on; once the hash stage waits for budget the
    // ranges open anyway and release it
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let ranges = [
        LocalRange {
            offset: 0,
            len: 2 * PART,
        },
        LocalRange {
            offset: 2 * PART,
            len: 2 * PART,
        },
        LocalRange {
            offset: 4 * PART,
            len: 2 * MIB,
        },
    ];
    let (split_path, split_bytes) = source(dir.path(), "split.bin", 4 * PART + 2 * MIB, 790);
    let (single_path, single_bytes) = source(dir.path(), "single.bin", 3 * PART, 791);

    let mut plan = UploadPlan::default();
    for (i, &range) in ranges.iter().enumerate() {
        plan.jobs.push(UploadJob {
            source: UploadSource::open_range(&split_path, range).unwrap(),
            target: blob_beam::upload::UploadTarget::s3(
                target(&mock, &format!("split.part-{i}")),
                Overwrite::Always,
            ),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::None,
        });
    }
    plan.whole_files.push(WholeFileDigest {
        jobs: vec![0, 1, 2],
        mode: WholeFileDigestMode::metadata("whole-blake3").unwrap(),
    });
    plan.jobs.push(UploadJob {
        source: UploadSource::open(&single_path).unwrap(),
        target: blob_beam::upload::UploadTarget::s3(target(&mock, "single"), Overwrite::Always),
        metadata: ObjectMetadata::new(),
        digest: ContentDigest::metadata("blake3").unwrap(),
    });

    let (uploader, _) = make_uploader(&state, 4, 4 * PART, MIB);
    let report = tokio::time::timeout(
        DEADLOCK_GUARD,
        uploader.upload_plan(
            &plan,
            BulkUploadOptions {
                max_open_uploads: NonZeroUsize::new(1).unwrap(),
                hash_ahead_bytes: MIB,
                ..BulkUploadOptions::default()
            },
        ),
    )
    .await
    .expect("hashed ranges must open while the hash stage waits for their budget")
    .unwrap();
    assert_eq!(report.objects.len(), 4);
    let whole_hex = blake3::hash(&split_bytes).to_hex().to_string();
    assert_eq!(report.whole_files[0].blake3.unwrap().to_string(), whole_hex);
    for (i, range) in ranges.iter().enumerate() {
        let stored = mock.object(&format!("/bucket/split.part-{i}")).unwrap();
        assert_eq!(
            stored.data,
            &split_bytes[range.offset as usize..][..range.len as usize]
        );
        assert_eq!(stored.metadata["x-amz-meta-whole-blake3"], whole_hex);
    }
    let single = mock.object("/bucket/single").unwrap();
    assert_eq!(single.data, single_bytes);
    assert_eq!(
        single.metadata["x-amz-meta-blake3"],
        blake3::hash(&single_bytes).to_hex().as_str()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prepare_plan_rejects_unreadable_deferred_source_before_sending() {
    // root ignores chmod 000; skip only when running as uid 0
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let (readable, _) = source(dir.path(), "ok.bin", 1024, 780);
    let (unreadable, _) = source(dir.path(), "secret.bin", 1024, 781);
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();

    // deferred open must fail immediately at preparation time before any upload begins
    let ok_src = UploadSource::deferred(&readable);
    let err = UploadSource::deferred(&unreadable).unwrap_err();
    // restore permissions so tempdir cleanup always succeeds
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o600)).unwrap();

    assert!(ok_src.is_ok());
    assert!(
        format!("{err:#}")
            .to_lowercase()
            .contains("permission denied"),
        "expected permission denied, got: {err:#}"
    );
    assert!(mock.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resumed_whole_file_report_rejects_same_length_rewrite_before_complete() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    // 2-part 16 MiB file (8 MiB power-of-two parts so both plain and Report use 8 MiB parts)
    let (file_path, orig_bytes) = source(dir.path(), "rewrite.bin", 2 * POW2_PART, 790);
    let (fail_path, _) = source(dir.path(), "fail.bin", 1024, 791);

    // run 1: NO whole-file digest, so journaled part 1 has `file_blake3: None`; interrupt on
    // part 2 via gated 403 so part 1 stays journaled
    let part2_arrived = Arc::new(Semaphore::new(0));
    let part2_gate = Arc::new(Semaphore::new(0));
    let fail_arrived = Arc::new(Semaphore::new(0));
    let fail_gate = Arc::new(Semaphore::new(0));
    mock.fault(
        Op::UploadPart,
        Some(2),
        Fault::WaitThen {
            arrived: Some(part2_arrived.clone()),
            gate: part2_gate.clone(),
            then: None,
        },
        1,
    );
    mock.fault(
        Op::PutObject,
        None,
        Fault::WaitThen {
            arrived: Some(fail_arrived.clone()),
            gate: fail_gate.clone(),
            then: Some(Box::new(Fault::Reply {
                status: 403,
                headers: Vec::new(),
                body: "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>".into(),
            })),
        },
        1,
    );

    // use 8 MiB part size so the resumed run with WholeFileDigestMode::Report matches Binding
    let (uploader1, _) = make_uploader(&state, 4, 4 * POW2_PART, MIB);
    let mut cfg1 = config_in(StateDir::new(&state).unwrap(), 4 * POW2_PART, MIB);
    cfg1.budget = blob_beam::upload::UploadBudget::new(
        4 * POW2_PART,
        blob_beam::upload::PartSize::new(POW2_PART).unwrap(),
    )
    .unwrap();
    let uploader1 = Uploader::with_transport(
        uploader1.transport().clone(),
        cfg1.clone(),
        Arc::new(|_| {}),
    );
    let mock_state = mock.state.clone();
    let watched = uploader1.clone();
    let driver = tokio::spawn(async move {
        let _ = part2_arrived.acquire().await;
        let _ = fail_arrived.acquire().await;
        loop {
            let has_part1 = mock_state
                .lock()
                .unwrap()
                .uploads
                .values()
                .any(|u| u.path == "/bucket/rw" && u.parts.contains_key(&1));
            if has_part1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        fail_gate.add_permits(1);
        // the 403 stops the plan before the held part releases
        put_replied(&watched).await;
        part2_gate.add_permits(1);
    });
    let plan1 = UploadPlan {
        jobs: vec![
            UploadJob {
                source: UploadSource::open(&file_path).unwrap(),
                target: blob_beam::upload::UploadTarget::s3(target(&mock, "rw"), Overwrite::Always),
                metadata: ObjectMetadata::new(),
                digest: ContentDigest::None,
            },
            job(&fail_path, target(&mock, "fail"), Overwrite::Always),
        ],
        whole_files: Vec::new(),
        growing: Vec::new(),
    };
    let err = uploader1
        .upload_plan(&plan1, BulkUploadOptions::default())
        .await
        .unwrap_err();
    // checked before waiting on the driver, which would wait forever for requests a run that
    // failed early never sent
    assert!(format!("{err:#}").contains("AccessDenied"), "{err:#}");
    driver.await.unwrap();

    // run 2: resume with WholeFileDigestMode::Report; while ListParts is in flight (after
    // UploadSource recorded the original FileIdentity), overwrite the local file with
    // DIFFERENT bytes of the exact same length. Fallback hashing runs BEFORE Complete and
    // `check_unchanged()` must fail instead of committing or reporting a digest of the new
    // local bytes
    let rw_arrived = Arc::new(Semaphore::new(0));
    let rw_gate = Arc::new(Semaphore::new(0));
    mock.fault(
        Op::ListParts,
        None,
        Fault::WaitThen {
            arrived: Some(rw_arrived.clone()),
            gate: rw_gate.clone(),
            then: None,
        },
        1,
    );
    let rewrite_path = file_path.clone();
    let rewrite_len = orig_bytes.len();
    let rewriter = tokio::spawn(async move {
        let _ = rw_arrived.acquire().await;
        let mut altered = vec![0x5Au8; rewrite_len];
        altered[0] ^= 0xFF;
        std::fs::write(&rewrite_path, &altered).unwrap();
        rw_gate.add_permits(1);
    });

    let uploader2 = Uploader::with_transport(
        Transport::new(with_connections(4)).unwrap(),
        cfg1,
        Arc::new(|_| {}),
    );
    let plan2 = UploadPlan {
        jobs: vec![UploadJob {
            source: UploadSource::open(&file_path).unwrap(),
            target: blob_beam::upload::UploadTarget::s3(target(&mock, "rw"), Overwrite::Always),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::None,
        }],
        whole_files: vec![WholeFileDigest {
            jobs: vec![0],
            mode: WholeFileDigestMode::Report,
        }],
        growing: Vec::new(),
    };
    let err = uploader2
        .upload_plan(&plan2, BulkUploadOptions::default())
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("changed"),
        "expected changed-file error before Complete, got: {err:#}"
    );
    rewriter.await.unwrap();
    assert!(
        mock.requests_of(Op::CompleteMultipartUpload).is_empty(),
        "CompleteMultipartUpload must not be sent after same-length rewrite"
    );
}

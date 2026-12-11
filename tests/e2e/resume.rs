//! Resuming multipart uploads from the journal against the mock S3: a run dropped after some
//! acknowledgments, binding changes that start over, a crash while completing (landed or
//! not), the lock against a second run, paginated `ListParts`, ETag-only resume, a part whose
//! ETag changed, cleanup after a lost Create reply, and the BLAKE3 report

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use blob_beam::upload::{
    ChecksumMode, Confirmation, ContentDigest, LocalRange, ObjectMetadata, Overwrite, StateDir,
    UploadConfig, UploadJob, UploadMethod, UploadOutcome, UploadSource, Uploader,
};
use serde_json::Value;
use tokio::sync::Semaphore;

use crate::mock_s3::{Fault, MockS3, Op};
use crate::support::{DEADLOCK_GUARD, transport_config};
use crate::upload::{
    Events, MIB, PART, assert_no_upload_id, config_in, job, joined, run, source, target, uploaded,
    uploader_on,
};
use crate::write::{REGION, credentials};

/// The part size a BLAKE3 report rounds 5 MiB up to
const POW2_PART: u64 = 8 * MIB;

/// A response that never comes within a test
const NEVER: Duration = Duration::from_secs(120);

/// A source file and the directory its upload journals go to
struct Setup {
    _dir: tempfile::TempDir,
    files: PathBuf,
    state: PathBuf,
}

impl Setup {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let files = dir.path().join("files");
        let state = dir.path().join("state");
        std::fs::create_dir(&files).unwrap();
        Self {
            files,
            state,
            _dir: dir,
        }
    }

    fn state_dir(&self) -> StateDir {
        StateDir::new(&self.state).unwrap()
    }

    /// An uploader with four `part`-sized buffers and a 1 MiB single-PUT limit
    fn uploader(&self, part: u64) -> (Uploader, Events) {
        self.uploader_with(part, |config| config)
    }

    fn uploader_with(
        &self,
        part: u64,
        adjust: impl FnOnce(UploadConfig) -> UploadConfig,
    ) -> (Uploader, Events) {
        let config = adjust(config_in(self.state_dir(), 4 * part, MIB));
        uploader_on(transport_config(), config)
    }

    /// The only journal in the state directory, if there is one and it parses
    fn journal(&self) -> Option<Value> {
        let path = self.files_in_state(".json").pop()?;
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()
    }

    fn files_in_state(&self, suffix: &str) -> Vec<PathBuf> {
        let Ok(entries) = std::fs::read_dir(&self.state) else {
            return Vec::new();
        };
        entries
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.to_string_lossy().ends_with(suffix))
            .collect()
    }

    /// Nothing left in the state directory: no journal and no lock file
    fn assert_no_journal(&self) {
        let left: Vec<PathBuf> = match std::fs::read_dir(&self.state) {
            Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
            Err(_) => Vec::new(),
        };
        assert!(left.is_empty(), "journal files left: {left:?}");
    }
}

fn journaled_parts(journal: &Value) -> usize {
    journal["stage"]["parts"].as_array().map_or(0, Vec::len)
}

fn stage_of(journal: &Value) -> &str {
    journal["stage"]["state"].as_str().unwrap_or_default()
}

/// Runs `job` until `until` holds for its journal, then drops the upload future mid-flight,
/// as a killed process would stop it
async fn interrupt(
    uploader: &Uploader,
    setup: &Setup,
    job: UploadJob,
    until: impl Fn(&Value) -> bool,
) {
    let prepared = uploader.prepare(job).unwrap();
    let watch = async {
        loop {
            if setup.journal().is_some_and(|journal| until(&journal)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        result = uploader.upload(&prepared) => {
            panic!("the upload ended before the interruption: {:?}", result.map(|report| report.outcome));
        }
        () = watch => {}
    }
    // a journal write already under way finishes, and holds the lock until it does, after the
    // future is dropped; a killed process would let go at once
    for lock in setup.files_in_state(".lock") {
        let file = std::fs::File::open(&lock).unwrap();
        while file.try_lock().is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // let go explicitly, as blob-beam does: a child process another test forks meanwhile
        // would keep a lock only closing the file releases, and fail the next run's lock
        file.unlock().unwrap();
    }
}

/// Holds back the replies to parts `from..=to` (each part stored, as S3 stores a part whose
/// reply is lost), so a run acknowledges exactly the parts before them
fn hold_parts(mock: &MockS3, from: u16, to: u16) {
    for part in from..=to {
        mock.fault(Op::UploadPart, Some(part), Fault::DelayResponse(NEVER), 1);
    }
}

/// Whether every held part has reached the mock, so no hold is left for the next run
fn held_arrived(mock: &MockS3, from: u16, to: u16) -> bool {
    let seen = mock.part_requests_since(0);
    (from..=to).all(|part| seen.contains_key(&part))
}

fn report_job(path: &Path, mock: &MockS3, key: &str) -> UploadJob {
    UploadJob {
        digest: ContentDigest::Report,
        ..job(path, target(mock, key), Overwrite::Always)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_upload_resumes_with_only_the_missing_parts_and_its_blake3() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    // six power-of-two parts, the last one short
    let len = 5 * POW2_PART + 3 * MIB + 1;
    let (path, bytes) = source(&setup.files, "six.bin", len, 71);
    hold_parts(&mock, 4, 6);
    let (uploader, _) = setup.uploader(POW2_PART);
    interrupt(
        &uploader,
        &setup,
        report_job(&path, &mock, "six"),
        |journal| {
            stage_of(journal) == "initiated"
                && journaled_parts(journal) == 3
                && held_arrived(&mock, 4, 6)
        },
    )
    .await;
    drop(uploader);
    let journal = setup.journal().unwrap();
    assert!(
        journal["stage"]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|part| part["blake3"].as_str().is_some_and(|hash| hash.len() == 64)),
        "{journal}"
    );

    let mark = mock.mark();
    let (uploader, events) = setup.uploader(POW2_PART);
    let report = run(&uploader, report_job(&path, &mock, "six")).await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/six").unwrap().data, bytes);
    assert_eq!(report.parts_resumed, 3);
    assert_eq!(
        mock.part_requests_since(mark),
        [(4, 1), (5, 1), (6, 1)].into()
    );
    assert_eq!(report.sent_bytes, 2 * POW2_PART + 3 * MIB + 1);
    assert_eq!(
        report.blake3.unwrap().to_string(),
        blake3::hash(&bytes).to_hex().as_str()
    );
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 1);
    assert_eq!(mock.open_uploads(), 0);
    let events = joined(&events);
    assert!(events.contains("3 of 6 parts already stored"), "{events}");
    assert_no_upload_id(&events);
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changed_metadata_aborts_the_journaled_upload_and_starts_over() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "m.bin", 3 * PART + 1, 72);
    hold_parts(&mock, 3, 4);
    let (uploader, _) = setup.uploader(PART);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "m"), Overwrite::Always),
        |journal| journaled_parts(journal) == 2 && held_arrived(&mock, 3, 4),
    )
    .await;
    drop(uploader);
    let old = mock.uploads_of("/bucket/m");
    assert_eq!(old.len(), 1);

    let mark = mock.mark();
    let mut metadata = ObjectMetadata::new();
    metadata.insert("note", "v2").unwrap();
    let (uploader, events) = setup.uploader(PART);
    let report = run(
        &uploader,
        UploadJob {
            metadata,
            ..job(&path, target(&mock, "m"), Overwrite::Always)
        },
    )
    .await;
    uploaded(&report);
    let stored = mock.object("/bucket/m").unwrap();
    assert_eq!(stored.data, bytes);
    assert_eq!(stored.metadata["x-amz-meta-note"], "v2");
    assert_eq!(report.parts_resumed, 0);
    assert_eq!(
        mock.part_requests_since(mark),
        [(1, 1), (2, 1), (3, 1), (4, 1)].into()
    );
    let aborts = mock.requests_of(Op::AbortMultipartUpload);
    assert_eq!(aborts.len(), 1);
    assert!(aborts[0].target.contains(&old[0]), "{}", aborts[0].target);
    assert_eq!(mock.open_uploads(), 0);
    let events = joined(&events);
    assert!(events.contains("the user metadata differs"), "{events}");
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_source_starts_over_with_the_new_bytes() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, _) = source(&setup.files, "s.bin", 2 * PART + 9, 73);
    hold_parts(&mock, 3, 3);
    let (uploader, _) = setup.uploader(PART);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "s"), Overwrite::Always),
        |journal| journaled_parts(journal) == 2 && held_arrived(&mock, 3, 3),
    )
    .await;
    drop(uploader);
    // the same length, other bytes
    std::thread::sleep(Duration::from_millis(20));
    let (path, bytes) = source(&setup.files, "s.bin", 2 * PART + 9, 74);

    let mark = mock.mark();
    let (uploader, events) = setup.uploader(PART);
    let report = run(&uploader, job(&path, target(&mock, "s"), Overwrite::Always)).await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/s").unwrap().data, bytes);
    assert_eq!(
        mock.part_requests_since(mark),
        [(1, 1), (2, 1), (3, 1)].into()
    );
    assert_eq!(mock.open_uploads(), 0);
    let events = joined(&events);
    assert!(events.contains("the source file changed"), "{events}");
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_after_complete_landed_is_proved_with_head_without_uploading_again() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "c.bin", PART + 5, 75);
    // Complete takes effect, but its reply never arrives
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::DelayResponse(NEVER),
        1,
    );
    let (uploader, _) = setup.uploader(PART);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "c"), Overwrite::IfAbsent),
        |journal| stage_of(journal) == "completing" && mock.object("/bucket/c").is_some(),
    )
    .await;
    drop(uploader);

    let mark = mock.mark();
    let (uploader, events) = setup.uploader(PART);
    let report = run(
        &uploader,
        job(&path, target(&mock, "c"), Overwrite::IfAbsent),
    )
    .await;
    let (etag, _, confirmed_by) = uploaded(&report);
    let stored = mock.object("/bucket/c").unwrap();
    assert_eq!(stored.data, bytes);
    assert_eq!(etag, stored.etag);
    assert_eq!(confirmed_by, Confirmation::Head);
    assert_eq!(report.parts_resumed, 2);
    let since: Vec<Op> = mock.requests()[mark..]
        .iter()
        .filter_map(|request| request.op)
        .collect();
    assert_eq!(since, [Op::HeadObject]);
    assert!(joined(&events).contains("checking"));
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_before_complete_landed_completes_on_the_next_run() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "n.bin", PART + 5, 76);
    // Complete never arrives whole, so it never takes effect
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::StallBody {
            after: 0,
            pause: NEVER,
        },
        1,
    );
    let (uploader, _) = setup.uploader(PART);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "n"), Overwrite::IfAbsent),
        |journal| {
            stage_of(journal) == "completing"
                && mock.requests_of(Op::CompleteMultipartUpload).len() == 1
        },
    )
    .await;
    drop(uploader);
    assert!(mock.object("/bucket/n").is_none());

    let mark = mock.mark();
    let (uploader, _) = setup.uploader(PART);
    let report = run(
        &uploader,
        job(&path, target(&mock, "n"), Overwrite::IfAbsent),
    )
    .await;
    let (_, _, confirmed_by) = uploaded(&report);
    assert_eq!(mock.object("/bucket/n").unwrap().data, bytes);
    assert_eq!(confirmed_by, Confirmation::Reply);
    let since: Vec<Op> = mock.requests()[mark..]
        .iter()
        .filter_map(|request| request.op)
        .collect();
    assert_eq!(since, [Op::HeadObject, Op::CompleteMultipartUpload]);
    assert_eq!(mock.open_uploads(), 0);
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_run_of_the_same_upload_is_refused_while_the_first_holds_the_lock() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "l.bin", PART + 5, 77);
    // the first run's parts are held until the second is refused, so it holds the lock
    // throughout however slowly either run goes
    let parts_gate = Arc::new(Semaphore::new(0));
    for part in 1..=2 {
        mock.fault(
            Op::UploadPart,
            Some(part),
            Fault::WaitThen {
                arrived: None,
                gate: parts_gate.clone(),
                then: None,
            },
            1,
        );
    }
    let (uploader, _) = setup.uploader(PART);
    let first = uploader
        .prepare(job(&path, target(&mock, "l"), Overwrite::Always))
        .unwrap();
    let running = {
        let uploader = uploader.clone();
        tokio::spawn(async move { uploader.upload(&first).await })
    };
    while setup.journal().is_none() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let second = uploader
        .prepare(job(&path, target(&mock, "l"), Overwrite::Always))
        .unwrap();
    // refused at once: a second run waiting for the lock would wait on parts held until it ends
    let err = tokio::time::timeout(DEADLOCK_GUARD, uploader.upload(&second))
        .await
        .expect("the second run waited for the lock")
        .unwrap_err();
    parts_gate.add_permits(1);
    assert!(
        format!("{err:#}").contains("is locked by another blob-beam upload"),
        "{err:#}"
    );
    let report = running.await.unwrap().unwrap();
    uploaded(&report);
    assert_eq!(mock.object("/bucket/l").unwrap().data, bytes);
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 1);
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_reads_every_list_parts_page() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "p.bin", 5 * PART + 1, 78);
    hold_parts(&mock, 6, 6);
    let (uploader, _) = setup.uploader(PART);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "p"), Overwrite::Always),
        |journal| journaled_parts(journal) == 5 && held_arrived(&mock, 6, 6),
    )
    .await;
    drop(uploader);
    mock.state.lock().unwrap().list_parts_page = 2;

    let mark = mock.mark();
    let (uploader, _) = setup.uploader(PART);
    let report = run(&uploader, job(&path, target(&mock, "p"), Overwrite::Always)).await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/p").unwrap().data, bytes);
    assert_eq!(report.parts_resumed, 5);
    assert_eq!(mock.part_requests_since(mark), [(6, 1)].into());
    let pages: Vec<String> = mock.requests()[mark..]
        .iter()
        .filter(|request| request.op == Some(Op::ListParts))
        .map(|request| request.target.clone())
        .collect();
    // parts 1-6 are stored (the held reply's part too), two to a page
    assert_eq!(pages.len(), 3, "{pages:?}");
    assert!(pages[1].contains("part-number-marker=2"), "{pages:?}");
    assert!(pages[2].contains("part-number-marker=4"), "{pages:?}");
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_checksums_resume_matches_parts_by_etag() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "e.bin", 2 * PART + 3, 79);
    hold_parts(&mock, 3, 3);
    let no_checksum = |config: UploadConfig| UploadConfig {
        checksum: Some(ChecksumMode::None),
        ..config
    };
    let (uploader, _) = setup.uploader_with(PART, no_checksum);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "e"), Overwrite::Always),
        |journal| journaled_parts(journal) == 2 && held_arrived(&mock, 3, 3),
    )
    .await;
    drop(uploader);
    let journal = setup.journal().unwrap();
    assert!(
        journal["stage"]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|part| part["crc64nvme"].is_null() && part["etag"].is_string()),
        "{journal}"
    );

    let mark = mock.mark();
    let (uploader, _) = setup.uploader_with(PART, no_checksum);
    let report = run(&uploader, job(&path, target(&mock, "e"), Overwrite::Always)).await;
    uploaded(&report);
    let stored = mock.object("/bucket/e").unwrap();
    assert_eq!(stored.data, bytes);
    assert_eq!(stored.crc64nvme, None);
    assert_eq!(report.parts_resumed, 2);
    assert_eq!(mock.part_requests_since(mark), [(3, 1)].into());
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_part_whose_stored_etag_differs_from_the_journal_is_sent_again() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "d.bin", 3 * PART + 3, 80);
    hold_parts(&mock, 4, 4);
    let (uploader, _) = setup.uploader(PART);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "d"), Overwrite::Always),
        |journal| journaled_parts(journal) == 3 && held_arrived(&mock, 4, 4),
    )
    .await;
    drop(uploader);
    {
        let id = mock.uploads_of("/bucket/d").pop().unwrap();
        let mut state = mock.state.lock().unwrap();
        let part = state
            .uploads
            .get_mut(&id)
            .unwrap()
            .parts
            .get_mut(&2)
            .unwrap();
        part.etag = "\"replaced-by-another-client\"".into();
    }

    let mark = mock.mark();
    let (uploader, _) = setup.uploader(PART);
    let report = run(&uploader, job(&path, target(&mock, "d"), Overwrite::Always)).await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/d").unwrap().data, bytes);
    assert_eq!(report.parts_resumed, 2);
    assert_eq!(mock.part_requests_since(mark), [(2, 1), (4, 1)].into());
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upload_left_by_a_lost_create_reply_is_aborted() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "o.bin", PART + 5, 81);
    // another writer's upload of the same key from long before, and a recent one of another key
    let hour_ago = SystemTime::now() - Duration::from_secs(3600);
    let older = mock.open_upload("/bucket/o", hour_ago);
    let other = mock.open_upload("/bucket/o2", SystemTime::now());
    // the first Create takes effect, but its reply is lost
    mock.fault(
        Op::CreateMultipartUpload,
        None,
        Fault::LoseResponse { clobber: false },
        1,
    );
    let (uploader, events) = setup.uploader(PART);
    let report = run(&uploader, job(&path, target(&mock, "o"), Overwrite::Always)).await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/o").unwrap().data, bytes);
    assert_eq!(mock.requests_of(Op::CreateMultipartUpload).len(), 2);
    let listings = mock.requests_of(Op::ListMultipartUploads);
    assert_eq!(listings.len(), 1);
    assert!(
        listings[0].target.contains("prefix=o&"),
        "{}",
        listings[0].target
    );
    assert_eq!(mock.requests_of(Op::AbortMultipartUpload).len(), 1);
    assert_eq!(mock.uploads_of("/bucket/o"), [older]);
    assert_eq!(mock.uploads_of("/bucket/o2"), [other]);
    let events = joined(&events);
    assert!(events.contains("aborted 1 multipart uploads"), "{events}");
    assert_no_upload_id(&events);
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blake3_reports_match_blake3_hash_for_every_shape() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (uploader, _) = setup.uploader(POW2_PART);
    let shapes = [
        ("three-uneven", 2 * POW2_PART + 1, 3),
        ("five-uneven", 4 * POW2_PART + 777, 5),
        ("six-even", 6 * POW2_PART, 6),
        ("one-part", 3 * MIB + 5, 1),
    ];
    for (index, (name, len, parts)) in shapes.into_iter().enumerate() {
        let (path, bytes) = source(&setup.files, name, len, 90 + index as u64);
        let report = run(&uploader, report_job(&path, &mock, name)).await;
        assert_eq!(mock.object(&format!("/bucket/{name}")).unwrap().data, bytes);
        let UploadMethod::Multipart { plan } = report.method else {
            panic!("{name} went as one PUT");
        };
        assert_eq!(
            (plan.count(), plan.part_size()),
            (parts, POW2_PART),
            "{name}"
        );
        assert_eq!(
            report.blake3.unwrap().to_string(),
            blake3::hash(&bytes).to_hex().as_str(),
            "{name}"
        );
    }

    // an empty object goes as one PUT and hashes as empty input
    let (path, _) = source(&setup.files, "empty", 0, 0);
    let report = run(&uploader, report_job(&path, &mock, "empty")).await;
    assert_eq!(report.method, UploadMethod::Single);
    assert_eq!(
        report.blake3.unwrap().to_string(),
        blake3::hash(b"").to_hex().as_str()
    );

    // a range at a non-zero offset hashes as its own bytes
    let (path, bytes) = source(&setup.files, "big", 3 * POW2_PART, 99);
    let range = LocalRange {
        offset: MIB + 3,
        len: 2 * POW2_PART + 100,
    };
    let report = run(
        &uploader,
        UploadJob {
            source: UploadSource::open_range(&path, range).unwrap(),
            ..report_job(&path, &mock, "range")
        },
    )
    .await;
    let slice = &bytes[(MIB + 3) as usize..][..(2 * POW2_PART + 100) as usize];
    assert_eq!(mock.object("/bucket/range").unwrap().data, slice);
    assert_eq!(
        report.blake3.unwrap().to_string(),
        blake3::hash(slice).to_hex().as_str()
    );

    // without the report there is no digest
    let (path, _) = source(&setup.files, "plain", PART + 1, 98);
    let report = run(
        &uploader,
        job(&path, target(&mock, "plain"), Overwrite::Always),
    )
    .await;
    assert_eq!(report.blake3, None);
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_killed_during_create_aborts_only_uploads_its_attempts_could_have_made() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "w.bin", PART + 5, 82);
    // the Create takes effect, but the run dies before its reply arrives
    mock.fault(
        Op::CreateMultipartUpload,
        None,
        Fault::DelayResponse(NEVER),
        1,
    );
    let (uploader, _) = setup.uploader(PART);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "w"), Overwrite::Always),
        |journal| {
            stage_of(journal) == "creating"
                && mock.requests_of(Op::CreateMultipartUpload).len() == 1
        },
    )
    .await;
    drop(uploader);
    let lost = mock.uploads_of("/bucket/w");
    assert_eq!(lost.len(), 1);
    // another writer's upload of the key, started well after the journaled attempt
    let later = mock.open_upload("/bucket/w", SystemTime::now() + Duration::from_secs(600));

    let (uploader, events) = setup.uploader(PART);
    let report = run(&uploader, job(&path, target(&mock, "w"), Overwrite::Always)).await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/w").unwrap().data, bytes);
    assert_eq!(mock.uploads_of("/bucket/w"), [later]);
    let aborts = mock.requests_of(Op::AbortMultipartUpload);
    assert_eq!(aborts.len(), 1);
    assert!(aborts[0].target.contains(&lost[0]), "{}", aborts[0].target);
    assert!(joined(&events).contains("aborted 1 multipart uploads"));
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_outcome_from_a_failed_head_keeps_the_journal_for_the_next_run() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, bytes) = source(&setup.files, "h.bin", PART + 5, 83);
    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::DelayResponse(NEVER),
        1,
    );
    let (uploader, _) = setup.uploader(PART);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "h"), Overwrite::Always),
        |journal| stage_of(journal) == "completing" && mock.object("/bucket/h").is_some(),
    )
    .await;
    drop(uploader);

    // HEAD is denied, so the landed Complete cannot be proved
    mock.fault(
        Op::HeadObject,
        None,
        Fault::Reply {
            status: 403,
            headers: Vec::new(),
            body: String::new(),
        },
        2,
    );
    let (uploader, _) = setup.uploader(PART);
    let report = run(&uploader, job(&path, target(&mock, "h"), Overwrite::Always)).await;
    let blob_beam::upload::UploadOutcome::Unknown { reason } = &report.outcome else {
        panic!("expected Unknown, got {:?}", report.outcome);
    };
    assert!(reason.contains("HEAD failed"), "{reason}");
    assert_eq!(stage_of(&setup.journal().unwrap()), "completing");

    // once HEAD works, the next run proves the write and sends nothing
    let mark = mock.mark();
    let (uploader, _) = setup.uploader(PART);
    let report = run(&uploader, job(&path, target(&mock, "h"), Overwrite::Always)).await;
    let (_, _, confirmed_by) = uploaded(&report);
    assert_eq!(confirmed_by, Confirmation::Head);
    assert_eq!(mock.object("/bucket/h").unwrap().data, bytes);
    let since: Vec<Op> = mock.requests()[mark..]
        .iter()
        .filter_map(|request| request.op)
        .collect();
    assert_eq!(since, [Op::HeadObject]);
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_file_that_grew_finds_and_aborts_its_old_upload() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let (path, _) = source(&setup.files, "g.bin", 2 * PART + 9, 84);
    hold_parts(&mock, 3, 3);
    let (uploader, _) = setup.uploader(PART);
    interrupt(
        &uploader,
        &setup,
        job(&path, target(&mock, "g"), Overwrite::Always),
        |journal| journaled_parts(journal) == 2 && held_arrived(&mock, 3, 3),
    )
    .await;
    drop(uploader);
    let old = mock.uploads_of("/bucket/g");
    let (path, bytes) = source(&setup.files, "g.bin", 2 * PART + 10, 85);

    let (uploader, events) = setup.uploader(PART);
    let report = run(&uploader, job(&path, target(&mock, "g"), Overwrite::Always)).await;
    uploaded(&report);
    assert_eq!(mock.object("/bucket/g").unwrap().data, bytes);
    let aborts = mock.requests_of(Op::AbortMultipartUpload);
    assert_eq!(aborts.len(), 1);
    assert!(aborts[0].target.contains(&old[0]), "{}", aborts[0].target);
    assert_eq!(mock.open_uploads(), 0);
    let events = joined(&events);
    assert!(events.contains("since the journaled run"), "{events}");
    setup.assert_no_journal();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_stored_meanwhile_is_skipped_and_its_journaled_upload_aborted() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let setup = Setup::new();
    let len = 5 * POW2_PART + 3 * MIB + 1;
    let (path, bytes) = source(&setup.files, "six.bin", len, 81);
    hold_parts(&mock, 4, 6);
    let (uploader, _) = setup.uploader(POW2_PART);
    interrupt(
        &uploader,
        &setup,
        report_job(&path, &mock, "six"),
        |journal| {
            stage_of(journal) == "initiated"
                && journaled_parts(journal) == 3
                && held_arrived(&mock, 4, 6)
        },
    )
    .await;
    drop(uploader);
    assert_eq!(mock.open_uploads(), 1);
    // meanwhile another machine stored the same bytes
    let stored = mock.put_object("/bucket/six", &bytes);

    let mark = mock.mark();
    let (uploader, events) = setup.uploader(POW2_PART);
    let skipping = UploadJob {
        target: blob_beam::upload::UploadTarget::s3(
            crate::upload::target(&mock, "six"),
            Overwrite::IfChecksumDiffers,
        ),
        ..report_job(&path, &mock, "six")
    };
    let report = run(&uploader, skipping).await;
    let UploadOutcome::Skipped { etag, .. } = &report.outcome else {
        panic!("expected Skipped, got {:?}", report.outcome);
    };
    assert_eq!(etag.as_str(), stored.etag);
    assert_eq!(
        report.blake3.unwrap().to_string(),
        blake3::hash(&bytes).to_hex().as_str()
    );
    assert_eq!((report.sent_bytes, report.parts_resumed), (0, 0));
    // one HEAD and the abort of the upload the journal held; no part, no Complete
    let ops: Vec<Op> = mock.requests()[mark..]
        .iter()
        .filter_map(|request| request.op)
        .collect();
    assert_eq!(ops, [Op::HeadObject, Op::AbortMultipartUpload]);
    assert_eq!(mock.open_uploads(), 0);
    assert_eq!(mock.object("/bucket/six").unwrap().etag, stored.etag);
    let events = joined(&events);
    assert!(
        events.contains("journaled multipart upload was aborted"),
        "{events}"
    );
    assert_no_upload_id(&events);
    setup.assert_no_journal();
}

//! The download write path: direct, buffered and mapped writes, BLAKE3 hashed in memory and resumed
//! chunks hashed again from disk, small files beside large ones, and joined files

use std::num::NonZeroUsize;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::Duration;

use blob_beam::bulk::{BulkFile, BulkJoin, BulkOptions, BulkPlan, run_bulk};
use blob_beam::engine::{Verification, WriteMode};
use blob_beam::source::RemoteObject;
use blob_beam::state::ResumeState;
use blob_beam::transport::TransportConfig;
use blob_beam::types::{Blake3Hex, ExpectedDigest, RedactedUrl, SafeRelPath, Sha256Hex};

use crate::server::{Fault, TestServer};
use crate::support::{CHUNK, config, data, fetcher, fetcher_on, job, part_paths, transport_config};

const ETAG: &str = "\"w1\"";

fn blake(bytes: &[u8]) -> Verification {
    Verification::Digest(ExpectedDigest::Blake3(Blake3Hex::digest(bytes)))
}

/// A temporary directory in the crate's own checkout rather than `TMPDIR`, which may be a
/// tmpfs that refuses direct writes
fn direct_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(".direct-test")
        .tempdir_in(env!("CARGO_MANIFEST_DIR"))
        .unwrap()
}

/// The write mode a ranged download into `dir` gets: around the page cache where the file
/// system reports a direct-I/O alignment blob-beam can meet (checked as the engine checks
/// it), through it elsewhere
#[cfg(target_os = "linux")]
fn direct_where_supported(dir: &Path) -> WriteMode {
    use std::os::unix::ffi::OsStrExt;

    // statx reports the alignment for regular files, not directories
    let probe = dir.join(".dio-probe");
    std::fs::write(&probe, b"").unwrap();
    let path = std::ffi::CString::new(probe.as_os_str().as_bytes()).unwrap();
    // SAFETY: a zeroed statx is a valid value of the plain C struct
    let mut stx: libc::statx = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is NUL-terminated and `stx` is a writable statx buffer
    let status = unsafe {
        libc::statx(
            libc::AT_FDCWD,
            path.as_ptr(),
            0,
            libc::STATX_DIOALIGN,
            &mut stx,
        )
    };
    std::fs::remove_file(&probe).unwrap();
    let offset = u64::from(stx.stx_dio_offset_align);
    let usable = status == 0
        && stx.stx_mask & libc::STATX_DIOALIGN != 0
        && (1..=4096).contains(&stx.stx_dio_mem_align)
        && offset.is_power_of_two()
        && offset <= 8 << 20;
    if usable {
        WriteMode::Direct
    } else {
        WriteMode::Buffered
    }
}

/// `F_NOCACHE` works on any file system
#[cfg(target_os = "macos")]
fn direct_where_supported(_dir: &Path) -> WriteMode {
    WriteMode::Direct
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn direct_where_supported(_dir: &Path) -> WriteMode {
    WriteMode::Buffered
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn direct_writes_land_aligned_bodies_and_unaligned_tails() {
    let server = TestServer::start().await;
    let dir = direct_dir();
    let (direct, _) = fetcher(config());
    // whole chunks, an unaligned tail, a tail shorter than one block, and one short chunk
    for (name, len) in [
        ("aligned", 8 * CHUNK as usize),
        ("tail", 10 * CHUNK as usize + 777),
        ("tiny-tail", 6 * CHUNK as usize + 1),
        ("one-chunk", CHUNK as usize / 2 + 3),
    ] {
        let path = format!("/bucket/{name}.bin");
        let body = data(len, len as u64);
        server.put(&path, body.clone(), Some(ETAG));
        let dest = dir.path().join(format!("{name}.bin"));
        let mut download = job(&server.url(&path), &dest, Verification::None);
        // a one-chunk file still goes through ranges when it is over min_parallel_size
        download.size = None;
        let report = direct.download(&download).await.unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), body, "{name}");
        assert_eq!(
            report.write_mode,
            Some(direct_where_supported(dir.path())),
            "{name}"
        );
        let (part, state) = part_paths(&dest);
        assert!(!part.exists() && !state.exists());
    }

    // a file shorter than one aligned block is written whole through the cache on Linux
    let mut ranged = config();
    ranged.min_parallel_size = 0;
    let (tiny_fetcher, _) = fetcher(ranged);
    let body = data(100, 6);
    server.put("/bucket/tiny.bin", body.clone(), Some(ETAG));
    let dest = dir.path().join("tiny.bin");
    let report = tiny_fetcher
        .download(&job(
            &server.url("/bucket/tiny.bin"),
            &dest,
            Verification::None,
        ))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.chunks_total, 1);
    let tiny_mode = if cfg!(target_os = "linux") {
        WriteMode::Buffered
    } else {
        direct_where_supported(dir.path())
    };
    assert_eq!(report.write_mode, Some(tiny_mode));

    // asked for buffered writes, a download writes through the page cache
    let mut buffered = config();
    buffered.write_mode = WriteMode::Buffered;
    let (fetcher, _) = fetcher(buffered);
    let body = data(5 * CHUNK as usize + 9, 7);
    server.put("/bucket/b.bin", body.clone(), Some(ETAG));
    let dest = dir.path().join("b.bin");
    let report = fetcher
        .download(&job(
            &server.url("/bucket/b.bin"),
            &dest,
            Verification::None,
        ))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.write_mode, Some(WriteMode::Buffered));

    // an empty file writes no bytes, so it reports no write mode
    server.put("/bucket/empty.bin", Vec::<u8>::new(), Some(ETAG));
    let dest = dir.path().join("empty.bin");
    let mut empty = job(&server.url("/bucket/empty.bin"), &dest, Verification::None);
    empty.size = None;
    let report = direct.download(&empty).await.unwrap();
    assert_eq!(std::fs::metadata(&dest).unwrap().len(), 0);
    assert_eq!(report.write_mode, None);
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_system_without_direct_io_is_written_through_the_page_cache() {
    // tmpfs reports no direct-I/O alignment; skip where /dev/shm is something else
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: the path is NUL-terminated and `stat` is a writable statfs
    let found = unsafe { libc::statfs(c"/dev/shm".as_ptr(), &mut stat) } == 0;
    if !found || stat.f_type != libc::TMPFS_MAGIC {
        eprintln!("skipped: /dev/shm is not a tmpfs here");
        return;
    }
    let dir = tempfile::tempdir_in("/dev/shm").unwrap();
    let server = TestServer::start().await;
    let body = data(9 * CHUNK as usize + 123, 8);
    server.put("/bucket/t.bin", body.clone(), Some(ETAG));
    let (fetcher, _) = fetcher(config());
    let dest = dir.path().join("t.bin");
    let report = fetcher
        .download(&job(&server.url("/bucket/t.bin"), &dest, blake(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.write_mode, Some(WriteMode::Buffered));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blake3_is_hashed_in_memory_and_a_corrupted_byte_is_refused() {
    let server = TestServer::start().await;
    let dir = direct_dir();
    let (fetcher, _) = fetcher(config());
    let body = data(13 * CHUNK as usize + 4097, 9);
    server.put("/bucket/h.bin", body.clone(), Some(ETAG));

    // the chunks' hashes make the file's BLAKE3, so the download writes around the page cache
    // (a download that reads its file back writes through it)
    let dest = dir.path().join("h.bin");
    let report = fetcher
        .download(&job(&server.url("/bucket/h.bin"), &dest, blake(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.write_mode, Some(direct_where_supported(dir.path())));
    assert_eq!(
        report.verified,
        Some(format!("blake3:{}", Blake3Hex::digest(&body))),
        "{report:?}"
    );

    // one flipped byte in the middle of the body fails the check and removes the partial
    let mut corrupted = body.clone();
    corrupted[7 * CHUNK as usize + 11] ^= 0x40;
    server.put("/bucket/c.bin", corrupted, Some(ETAG));
    let dest = dir.path().join("c.bin");
    let err = fetcher
        .download(&job(&server.url("/bucket/c.bin"), &dest, blake(&body)))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("does not match its blake3"),
        "{err:#}"
    );
    let (part, state) = part_paths(&dest);
    assert!(!dest.exists() && !part.exists() && !state.exists());

    // a SHA-256 reads the file back, so it writes through the page cache
    let dest = dir.path().join("s.bin");
    let report = fetcher
        .download(&job(
            &server.url("/bucket/h.bin"),
            &dest,
            Verification::Digest(ExpectedDigest::Sha256(Sha256Hex::digest(&body))),
        ))
        .await
        .unwrap();
    assert_eq!(report.write_mode, Some(WriteMode::Buffered));
}

/// Runs a one-worker download of `path` that stops at chunk 5 with a `403`
async fn interrupted_at_chunk_5(
    server: &TestServer,
    path: &str,
    dest: &Path,
    verification: Verification,
) {
    server.fault(
        path,
        Some(5 * CHUNK),
        Fault::Status {
            status: 403,
            retry_after: None,
        },
        1,
    );
    let mut one_worker = config();
    one_worker.concurrency = NonZeroUsize::new(1).unwrap();
    let (fetcher, _) = fetcher(one_worker);
    assert!(
        fetcher
            .download(&job(&server.url(path), dest, verification))
            .await
            .is_err()
    );
}

/// Flips one byte of a finished chunk in the partial download
fn tamper(part: &Path, at: u64) {
    let file = std::fs::OpenOptions::new().write(true).open(part).unwrap();
    let mut byte = [0u8];
    std::fs::File::open(part)
        .unwrap()
        .read_exact_at(&mut byte, at)
        .unwrap();
    file.write_all_at(&[byte[0] ^ 0xff], at).unwrap();
}

/// The sorted start offsets of every ranged `GET` of `path`
fn range_starts(server: &TestServer, path: &str) -> Vec<u64> {
    let mut starts: Vec<u64> = server
        .gets(path)
        .iter()
        .map(|req| req.range().unwrap().0)
        .collect();
    starts.sort_unstable();
    starts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_blake3_download_rehashes_finished_chunks_from_disk() {
    let server = TestServer::start().await;
    let dir = direct_dir();
    let body = data(11 * CHUNK as usize + 300, 10);
    server.put("/bucket/r.bin", body.clone(), Some(ETAG));

    // an untouched part resumes with only the unfinished chunks and no read-back of the file
    let dest = dir.path().join("r.bin");
    interrupted_at_chunk_5(&server, "/bucket/r.bin", &dest, blake(&body)).await;
    let (part, state_path) = part_paths(&dest);
    let state = ResumeState::load(&state_path).unwrap();
    assert_eq!(state.completed, vec![[0, 4]]);
    assert_eq!(
        state.chunk_hashes.keys().copied().collect::<Vec<_>>(),
        vec![0, 1, 2, 3, 4],
        "every finished chunk keeps the hash of the bytes that arrived"
    );
    server.clear_log();
    let (resumer, events) = fetcher(config());
    let report = resumer
        .download(&job(&server.url("/bucket/r.bin"), &dest, blake(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!((report.chunks_resumed, report.chunks_total), (5, 12));
    assert_eq!(report.write_mode, Some(direct_where_supported(dir.path())));
    assert_eq!(
        range_starts(&server, "/bucket/r.bin"),
        (5..12).map(|i| i * CHUNK).collect::<Vec<_>>()
    );
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.contains("5/12 chunks already on disk"))
    );
    assert!(!part.exists() && !state_path.exists());

    // a byte changed on disk inside a finished chunk no longer matches that chunk's saved
    // hash, so the chunk is fetched again and the file lands with exactly the remote bytes
    let dest = dir.path().join("t.bin");
    interrupted_at_chunk_5(&server, "/bucket/r.bin", &dest, blake(&body)).await;
    let (part, state_path) = part_paths(&dest);
    tamper(&part, 2 * CHUNK + 5);
    server.clear_log();
    let (resumer, events) = fetcher(config());
    let report = resumer
        .download(&job(&server.url("/bucket/r.bin"), &dest, blake(&body)))
        .await
        .unwrap();
    let written = std::fs::read(&dest).unwrap();
    let differs: Vec<usize> = (0..body.len()).filter(|&i| written[i] != body[i]).collect();
    assert_eq!(
        differs,
        Vec::<usize>::new(),
        "the changed byte reached dest"
    );
    assert_eq!(Blake3Hex::digest(&written), Blake3Hex::digest(&body));
    assert_eq!((report.chunks_resumed, report.chunks_total), (4, 12));
    assert_eq!(report.write_mode, Some(direct_where_supported(dir.path())));
    assert_eq!(
        range_starts(&server, "/bucket/r.bin"),
        [2].into_iter()
            .chain(5..12)
            .map(|i| i * CHUNK)
            .collect::<Vec<_>>()
    );
    let events = events.lock().unwrap().clone();
    assert!(
        events
            .iter()
            .any(|event| event.contains("1 of the finished chunks changed on disk")),
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|event| event.contains("4/12 chunks already on disk"))
    );
    assert!(!part.exists() && !state_path.exists());

    // the same holds when the chunks are written through the page cache
    let dest = dir.path().join("b.bin");
    interrupted_at_chunk_5(&server, "/bucket/r.bin", &dest, blake(&body)).await;
    let (part, _) = part_paths(&dest);
    tamper(&part, 3 * CHUNK + 1);
    let mut buffered = config();
    buffered.write_mode = WriteMode::Buffered;
    let (resumer, _) = fetcher(buffered);
    let report = resumer
        .download(&job(&server.url("/bucket/r.bin"), &dest, blake(&body)))
        .await
        .unwrap();
    assert!(
        std::fs::read(&dest).unwrap() == body,
        "the changed byte reached dest"
    );
    assert_eq!(
        (report.chunks_resumed, report.write_mode),
        (4, Some(WriteMode::Buffered))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_sha256_download_catches_a_changed_byte_and_never_installs_it() {
    let server = TestServer::start().await;
    let dir = direct_dir();
    let body = data(11 * CHUNK as usize + 300, 12);
    server.put("/bucket/s.bin", body.clone(), Some(ETAG));
    let sha = || Verification::Digest(ExpectedDigest::Sha256(Sha256Hex::digest(&body)));
    let dest = dir.path().join("s.bin");
    let (part, state_path) = part_paths(&dest);

    interrupted_at_chunk_5(&server, "/bucket/s.bin", &dest, sha()).await;
    tamper(&part, 2 * CHUNK + 5);
    let (fetcher, _) = fetcher(config());
    let err = fetcher
        .download(&job(&server.url("/bucket/s.bin"), &dest, sha()))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("does not match its sha256"),
        "{err:#}"
    );
    assert!(!dest.exists(), "corrupt bytes must never reach dest");
    assert!(!part.exists() && !state_path.exists());

    // with the damaged part gone, the next run starts over and installs the exact bytes
    let report = fetcher
        .download(&job(&server.url("/bucket/s.bin"), &dest, sha()))
        .await
        .unwrap();
    assert_eq!(report.chunks_resumed, 0);
    assert_eq!(std::fs::read(&dest).unwrap(), body);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_version_2_resume_state_rehashes_finished_chunks_and_catches_a_changed_byte() {
    let server = TestServer::start().await;
    let dir = direct_dir();
    let body = data(11 * CHUNK as usize + 300, 11);
    server.put("/bucket/v.bin", body.clone(), Some(ETAG));
    let dest = dir.path().join("v.bin");
    let (part, state_path) = part_paths(&dest);

    // rewrites the saved state the way blob-beam 0.2 wrote it: one source, no chunk hashes
    let as_version_2 = || {
        let state = ResumeState::load(&state_path).unwrap();
        let source = &state.sources[0];
        let v2 = serde_json::json!({
            "version": 2,
            "source": source.source,
            "source_fingerprint": source.source_fingerprint,
            "total_size": state.total_size,
            "chunk_size": state.chunk_size,
            "validator": source.version,
            "completed": state.completed,
        });
        std::fs::write(&state_path, v2.to_string()).unwrap();
    };

    interrupted_at_chunk_5(&server, "/bucket/v.bin", &dest, blake(&body)).await;
    as_version_2();
    let (fetcher, _) = fetcher(config());
    let report = fetcher
        .download(&job(&server.url("/bucket/v.bin"), &dest, blake(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.chunks_resumed, 5);
    // the finished chunks are hashed from disk, so the rest need no read-back either
    assert_eq!(report.write_mode, Some(direct_where_supported(dir.path())));

    // without saved hashes to say which chunk changed, the file's BLAKE3 catches the byte
    std::fs::remove_file(&dest).unwrap();
    interrupted_at_chunk_5(&server, "/bucket/v.bin", &dest, blake(&body)).await;
    as_version_2();
    tamper(&part, 2 * CHUNK + 5);
    let err = fetcher
        .download(&job(&server.url("/bucket/v.bin"), &dest, blake(&body)))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("does not match its blake3"),
        "{err:#}"
    );
    assert!(!dest.exists(), "corrupt bytes must never reach dest");
    assert!(!part.exists() && !state_path.exists());
}

fn rel(text: &str) -> SafeRelPath {
    text.parse().unwrap()
}

fn object(server: &TestServer, path: &str) -> RemoteObject {
    RemoteObject::plain(RedactedUrl::parse(&server.url(path)).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_files_keep_reserved_connections_under_concurrent_large_downloads() {
    let server = TestServer::start().await;
    server.track("/bucket/large/");
    server.track("/bucket/small/");
    let mut files = Vec::new();
    // every large range and every small file waits on the server, so the large lane asks for
    // more connections than there are, and small work is still left when it finishes
    for (index, chunks) in [4u64, 12, 8].into_iter().enumerate() {
        let path = format!("/bucket/large/l{index}.bin");
        server.put(
            &path,
            data((chunks * CHUNK) as usize, index as u64),
            Some(ETAG),
        );
        server.fault(&path, None, Fault::Delay(Duration::from_millis(150)), 100);
        files.push(BulkFile {
            object: object(&server, &path),
            rel_path: rel(&format!("large/l{index}.bin")),
            verification: Verification::None,
            size: Some(chunks * CHUNK),
        });
    }
    for index in 0..40u64 {
        let path = format!("/bucket/small/s{index}.bin");
        server.put(&path, data(1000 + index as usize, 100 + index), Some(ETAG));
        server.fault(&path, None, Fault::Delay(Duration::from_millis(100)), 1);
        files.push(BulkFile {
            object: object(&server, &path),
            rel_path: rel(&format!("small/s{index}.bin")),
            verification: Verification::None,
            size: Some(1000 + index),
        });
    }
    let dir = tempfile::tempdir().unwrap();
    // 8 connections and 3 large files of 4 ranges each: up to 12 large requests want a slot
    let (fetcher, _) = fetcher(config());
    let options = BulkOptions {
        file_concurrency: NonZeroUsize::new(3).unwrap(),
        small_streams: NonZeroUsize::new(4).unwrap(),
        keep_parts: false,
        force: false,
    };
    let plan = BulkPlan {
        files,
        joins: Vec::new(),
    };
    let report = run_bulk(&fetcher, plan, dir.path(), options).await.unwrap();
    assert_eq!(report.files.len(), 43);
    // the large lane keeps to its share: 8 connections less min(4, 8 / 4) kept for
    // small files, which always had at least those 2
    assert!(server.max_inflight_under("/bucket/large/") <= 6);
    assert!(server.max_inflight_under("/bucket/small/") >= 2);

    // small files of known size take one GET and no HEAD
    let small: Vec<String> = server
        .requests()
        .iter()
        .filter(|req| req.path().starts_with("/bucket/small/"))
        .map(|req| req.method.clone())
        .collect();
    assert_eq!(small, vec!["GET"; 40]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_files_start_largest_first_whether_sizes_are_listed_or_probed() {
    let largest_first = [
        "/bucket/l1.bin",
        "/bucket/l2.bin",
        "/bucket/l3.bin",
        "/bucket/l0.bin",
    ];
    for listed in [true, false] {
        let server = TestServer::start().await;
        let mut files = Vec::new();
        for (index, chunks) in [2u64, 6, 4, 3].into_iter().enumerate() {
            let path = format!("/bucket/l{index}.bin");
            server.put(
                &path,
                data((chunks * CHUNK) as usize, index as u64),
                Some(ETAG),
            );
            // the first download holds its slot until every other probe is back
            server.fault(&path, Some(0), Fault::Delay(Duration::from_millis(300)), 1);
            files.push(BulkFile {
                object: object(&server, &path),
                rel_path: rel(&format!("l{index}.bin")),
                verification: Verification::None,
                size: listed.then_some(chunks * CHUNK),
            });
        }
        let dir = tempfile::tempdir().unwrap();
        let (fetcher, _) = fetcher(config());
        let options = BulkOptions {
            file_concurrency: NonZeroUsize::new(1).unwrap(),
            ..BulkOptions::default()
        };
        let plan = BulkPlan {
            files,
            joins: Vec::new(),
        };
        run_bulk(&fetcher, plan, dir.path(), options).await.unwrap();
        let mut order: Vec<String> = Vec::new();
        for req in server.requests() {
            if req.method == "GET" && !order.iter().any(|path| path == req.path()) {
                order.push(req.path().to_string());
            }
        }
        if listed {
            assert_eq!(order, largest_first);
        } else {
            // the first probe back starts at once; the rest are queued before it finishes and
            // go largest first
            let rest: Vec<&str> = largest_first
                .into_iter()
                .filter(|path| *path != order[0])
                .collect();
            assert_eq!(order[1..], rest, "{order:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whole_body_downloads_of_large_files_keep_to_their_lane() {
    let server = TestServer::start().await;
    server.track("/bucket/large/");
    let mut files = Vec::new();
    // no ETag and no digest: each large file is one whole-body GET held for its whole body
    for index in 0..4u64 {
        let path = format!("/bucket/large/w{index}.bin");
        server.put(&path, data(4 * CHUNK as usize, 200 + index), None);
        server.fault(&path, None, Fault::Delay(Duration::from_millis(300)), 1);
        files.push(BulkFile {
            object: object(&server, &path),
            rel_path: rel(&format!("large/w{index}.bin")),
            verification: Verification::None,
            size: Some(4 * CHUNK),
        });
    }
    for index in 0..8u64 {
        let path = format!("/bucket/small/s{index}.bin");
        server.put(&path, data(500, 300 + index), Some(ETAG));
        server.fault(&path, None, Fault::Delay(Duration::from_millis(300)), 1);
        files.push(BulkFile {
            object: object(&server, &path),
            rel_path: rel(&format!("small/s{index}.bin")),
            verification: Verification::None,
            size: Some(500),
        });
    }
    // 4 connections, one kept for small files: at most 3 large requests at once
    let transport = TransportConfig {
        connections: NonZeroUsize::new(4).unwrap(),
        ..transport_config()
    };
    let (fetcher, _) = fetcher_on(transport, config());
    let options = BulkOptions {
        file_concurrency: NonZeroUsize::new(4).unwrap(),
        small_streams: NonZeroUsize::new(4).unwrap(),
        keep_parts: false,
        force: false,
    };
    let plan = BulkPlan {
        files,
        joins: Vec::new(),
    };
    let dir = tempfile::tempdir().unwrap();
    // stale local copies of every large file are checked, fail and download in the large lane
    std::fs::create_dir_all(dir.path().join("large")).unwrap();
    for index in 0..4u64 {
        std::fs::write(dir.path().join(format!("large/w{index}.bin")), b"stale").unwrap();
    }
    let report = run_bulk(&fetcher, plan, dir.path(), options).await.unwrap();
    assert_eq!(report.files.len(), 12);
    assert!(
        report
            .files
            .iter()
            .filter(|file| file.dest.starts_with(dir.path().join("large")))
            .all(|file| file.chunks_total == 0),
        "the large files were each one whole-body GET"
    );
    assert!(server.max_inflight_under("/bucket/large/") <= 3);
}

/// A split file served as `parts` parts of the given sizes, and its plan
fn split_file(
    server: &TestServer,
    name: &str,
    sizes: &[usize],
    seed: u64,
) -> (Vec<u8>, Vec<BulkFile>, Vec<SafeRelPath>) {
    let whole = data(sizes.iter().sum(), seed);
    let mut files = Vec::new();
    let mut parts = Vec::new();
    let mut offset = 0;
    for (index, &size) in sizes.iter().enumerate() {
        let path = format!("/bucket/{name}.part-{index:04}");
        let bytes = whole[offset..offset + size].to_vec();
        offset += size;
        server.put(&path, bytes.clone(), Some(ETAG));
        let part = rel(&format!("{name}.part-{index:04}"));
        files.push(BulkFile {
            object: object(server, &path),
            rel_path: part.clone(),
            verification: blake(&bytes),
            size: None,
        });
        parts.push(part);
    }
    (whole, files, parts)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_file_is_written_in_place_verified_from_chunk_hashes_and_resumed() {
    let server = TestServer::start().await;
    let dir = direct_dir();
    let (whole, files, parts) = split_file(
        &server,
        "big.zst",
        &[
            4 * CHUNK as usize,
            4 * CHUNK as usize,
            3 * CHUNK as usize + 17,
        ],
        20,
    );
    let plan = || BulkPlan {
        files: files.clone(),
        joins: vec![BulkJoin {
            rel_path: rel("big.zst"),
            parts: parts.clone(),
            verification: blake(&whole),
        }],
    };
    // the second part fails for good once, after the first part's chunks are done
    server.fault(
        "/bucket/big.zst.part-0001",
        Some(2 * CHUNK),
        Fault::Status {
            status: 404,
            retry_after: None,
        },
        1,
    );
    let mut one_worker = config();
    one_worker.concurrency = NonZeroUsize::new(1).unwrap();
    let (stopping, _) = fetcher(one_worker);
    let err = run_bulk(&stopping, plan(), dir.path(), BulkOptions::default())
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("big.zst"), "{err:#}");
    let (part, state_path) = part_paths(&dir.path().join("big.zst"));
    assert!(part.exists());
    let state = ResumeState::load(&state_path).unwrap();
    assert_eq!(state.sources.len(), 3);
    assert_eq!(state.completed, vec![[0, 5]]);
    assert_eq!(state.chunk_hashes.len(), 6);

    // a byte changed in the second source's first finished chunk (chunk 4 of the joined file)
    // sends that chunk back to the queue
    tamper(&part, 4 * CHUNK + 9);
    server.clear_log();
    let (fetcher, events) = fetcher(config());
    let report = run_bulk(&fetcher, plan(), dir.path(), BulkOptions::default())
        .await
        .unwrap();
    let written = std::fs::read(dir.path().join("big.zst")).unwrap();
    assert!(written == whole, "the joined file differs from its parts");
    assert_eq!(report.joined, vec![(rel("big.zst"), true)]);
    let joined = &report.files[0];
    // chunks never span parts, so the last part's 17-byte tail is a chunk of its own
    assert_eq!(
        (joined.sources, joined.chunks_resumed, joined.chunks_total),
        (3, 5, 12)
    );
    assert_eq!(joined.write_mode, Some(direct_where_supported(dir.path())));
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.contains("5/12 chunks already on disk"))
    );
    // only the unfinished and changed ranges were fetched, and no part ever touched the disk
    // on its own
    assert!(server.gets("/bucket/big.zst.part-0000").is_empty());
    assert_eq!(
        range_starts(&server, "/bucket/big.zst.part-0001"),
        vec![0, 2 * CHUNK, 3 * CHUNK]
    );
    for part in &parts {
        assert!(!part.join_under(dir.path()).exists());
    }
    assert!(!part.exists() && !state_path.exists());

    // a rerun finds the joined file in place and fetches nothing
    server.clear_log();
    let again = run_bulk(&fetcher, plan(), dir.path(), BulkOptions::default())
        .await
        .unwrap();
    assert_eq!(again.joined, vec![(rel("big.zst"), false)]);
    assert!(server.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joining_kept_parts_clears_an_interrupted_in_place_join() {
    let server = TestServer::start().await;
    let dir = direct_dir();
    let (whole, files, parts) = split_file(
        &server,
        "late.zst",
        &[2 * CHUNK as usize, CHUNK as usize + 5],
        21,
    );
    let plan = || BulkPlan {
        files: files.clone(),
        joins: vec![BulkJoin {
            rel_path: rel("late.zst"),
            parts: parts.clone(),
            verification: blake(&whole),
        }],
    };
    server.fault(
        "/bucket/late.zst.part-0001",
        Some(0),
        Fault::Status {
            status: 404,
            retry_after: None,
        },
        1,
    );
    let (fetcher, _) = fetcher(config());
    let err = run_bulk(&fetcher, plan(), dir.path(), BulkOptions::default())
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("late.zst"), "{err:#}");
    let (part, state) = part_paths(&dir.path().join("late.zst"));
    assert!(part.exists() && state.exists());

    // kept parts are downloaded as files and copied in, and the in-place leftovers go
    let keep = BulkOptions {
        keep_parts: true,
        ..BulkOptions::default()
    };
    let report = run_bulk(&fetcher, plan(), dir.path(), keep).await.unwrap();
    assert_eq!(report.joined, vec![(rel("late.zst"), true)]);
    assert_eq!(std::fs::read(dir.path().join("late.zst")).unwrap(), whole);
    for part in &parts {
        assert!(part.join_under(dir.path()).exists());
    }
    assert!(!part.exists() && !state.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kept_parts_are_copied_into_joined_files_in_parallel_and_checked() {
    let server = TestServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    // part sizes off any chunk or block boundary
    let (a, mut files, a_parts) = split_file(&server, "a.bin", &[70_001, 3, 65_536, 999], 30);
    let (b, b_files, b_parts) = split_file(&server, "b.bin", &[100_000, 1], 31);
    files.extend(b_files);
    let mut wrong = b.clone();
    wrong[5] ^= 1;
    let plan = |b_digest: &[u8]| BulkPlan {
        files: files.clone(),
        joins: vec![
            BulkJoin {
                rel_path: rel("a.bin"),
                parts: a_parts.clone(),
                verification: blake(&a),
            },
            BulkJoin {
                rel_path: rel("b.bin"),
                parts: b_parts.clone(),
                verification: Verification::Digest(ExpectedDigest::Sha256(Sha256Hex::digest(
                    b_digest,
                ))),
            },
        ],
    };
    let keep = BulkOptions {
        keep_parts: true,
        ..BulkOptions::default()
    };
    let (fetcher, _) = fetcher_on(transport_config(), config());

    // a join whose digest does not match leaves no joined file, and the parts stay
    let err = run_bulk(&fetcher, plan(&wrong), dir.path(), keep)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("does not match its sha256 once joined"),
        "{err:#}"
    );
    assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), a);
    assert!(!dir.path().join("b.bin").exists());

    // the rerun joins only b; a is already in place
    let report = run_bulk(&fetcher, plan(&b), dir.path(), keep)
        .await
        .unwrap();
    assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), a);
    assert_eq!(std::fs::read(dir.path().join("b.bin")).unwrap(), b);
    assert_eq!(
        report.joined,
        vec![(rel("a.bin"), false), (rel("b.bin"), true)]
    );
    // kept parts were downloaded as files and are still there
    for part in a_parts.iter().chain(&b_parts) {
        assert!(part.join_under(dir.path()).exists(), "{part}");
    }
    // only b's parts were needed this time
    assert_eq!(report.files.len(), 2);
    assert!(report.files.iter().all(|file| file.sources == 1));
}

/// A fetcher on the test config that asks for mapped writes, with `concurrency` range workers
fn mapped_fetcher(concurrency: usize) -> blob_beam::Fetcher {
    let mut mapped = config();
    mapped.write_mode = WriteMode::Mmap;
    mapped.concurrency = NonZeroUsize::new(concurrency).unwrap();
    fetcher(mapped).0
}

/// Whether `dir` is on a Linux tmpfs, where mapped writes apply
#[cfg(target_os = "linux")]
fn on_tmpfs(dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;

    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).unwrap();
    // SAFETY: a zeroed statfs is a valid value of the plain C struct
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: the path is NUL-terminated and `stat` is a writable statfs
    let found = unsafe { libc::statfs(path.as_ptr(), &mut stat) } == 0;
    found && stat.f_type == libc::TMPFS_MAGIC
}

#[cfg(target_os = "linux")]
fn on_tmpfs_with_room(dir: &Path, min_bytes: u64) -> bool {
    use std::os::unix::ffi::OsStrExt;

    if !on_tmpfs(dir) {
        return false;
    }
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).unwrap();
    // SAFETY: a zeroed statvfs is a valid value of the plain C struct
    let mut vfs: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: the path is NUL-terminated and `vfs` is a writable statvfs
    if unsafe { libc::statvfs(path.as_ptr(), &mut vfs) } != 0 {
        return false;
    }
    fn widen<T: TryInto<u64>>(value: T) -> Option<u64> {
        value.try_into().ok()
    }
    let avail = widen(vfs.f_bavail)
        .zip(widen(vfs.f_frsize))
        .map_or(0, |(blocks, size)| blocks.saturating_mul(size));
    // production requires unallocated bytes + 64 MiB headroom
    avail >= min_bytes.saturating_add(64 << 20)
}

#[cfg(not(target_os = "linux"))]
fn on_tmpfs_with_room(_dir: &Path, _min_bytes: u64) -> bool {
    false
}

/// A temporary directory on `/dev/shm`, when that is a Linux tmpfs with room for the test files
/// plus the 64 MiB headroom mapped writes require
fn shm_dir() -> Option<tempfile::TempDir> {
    let dir = tempfile::tempdir_in("/dev/shm").ok()?;
    if on_tmpfs_with_room(dir.path(), 16 << 20) {
        Some(dir)
    } else {
        eprintln!("skipped: /dev/shm is not a tmpfs with enough headroom here");
        None
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mapped_writes_on_tmpfs_land_exact_bytes_with_blake3_and_read_back_digests() {
    let Some(dir) = shm_dir() else { return };
    let server = TestServer::start().await;
    let fetcher = mapped_fetcher(4);
    // whole chunks, then an odd tail
    for (name, len) in [
        ("aligned", 8 * CHUNK as usize),
        ("tail", 13 * CHUNK as usize + 4097),
    ] {
        let path = format!("/bucket/{name}.bin");
        let body = data(len, len as u64);
        server.put(&path, body.clone(), Some(ETAG));
        let dest = dir.path().join(format!("{name}.bin"));
        let report = fetcher
            .download(&job(&server.url(&path), &dest, blake(&body)))
            .await
            .unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), body, "{name}");
        assert_eq!(report.write_mode, Some(WriteMode::Mmap), "{name}");
        assert_eq!(
            report.verified,
            Some(format!("blake3:{}", Blake3Hex::digest(&body)))
        );
        let (part, state) = part_paths(&dest);
        assert!(!part.exists() && !state.exists());
    }

    // a SHA-256 reads the mapped file back through the same pages
    let body = data(9 * CHUNK as usize + 11, 31);
    server.put("/bucket/s.bin", body.clone(), Some(ETAG));
    let dest = dir.path().join("s.bin");
    let sha = Verification::Digest(ExpectedDigest::Sha256(Sha256Hex::digest(&body)));
    let report = fetcher
        .download(&job(&server.url("/bucket/s.bin"), &dest, sha))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.write_mode, Some(WriteMode::Mmap));

    // a corrupted byte fails the BLAKE3 and never reaches dest
    let mut corrupted = body.clone();
    corrupted[4 * CHUNK as usize + 3] ^= 0x10;
    server.put("/bucket/c.bin", corrupted, Some(ETAG));
    let dest = dir.path().join("c.bin");
    let err = fetcher
        .download(&job(&server.url("/bucket/c.bin"), &dest, blake(&body)))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("does not match its blake3"),
        "{err:#}"
    );
    assert!(!dest.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mapped_writes_keep_bytes_across_mid_chunk_retries_and_refetch_whole_chunks() {
    let Some(dir) = shm_dir() else { return };
    let server = TestServer::start().await;
    let body = data(10 * CHUNK as usize + 999, 32);
    let path = "/bucket/retry.bin";
    server.put(path, body.clone(), Some(ETAG));
    // a connection cut mid-chunk resumes after the bytes that arrived, and a body that sent
    // every byte but failed is fetched again from the chunk's start
    server.fault(path, Some(2 * CHUNK), Fault::DropAfter(20_000), 1);
    server.fault(path, Some(6 * CHUNK), Fault::UnterminatedChunked, 1);
    let dest = dir.path().join("retry.bin");
    let report = mapped_fetcher(4)
        .download(&job(&server.url(path), &dest, blake(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!(report.write_mode, Some(WriteMode::Mmap));
    assert!(report.retries >= 2, "{report:?}");
    let starts = range_starts(&server, path);
    assert!(starts.contains(&(2 * CHUNK + 20_000)), "{starts:?}");
    assert_eq!(
        starts.iter().filter(|&&start| start == 6 * CHUNK).count(),
        2,
        "{starts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mapped_download_resumes_and_refetches_a_changed_chunk() {
    let Some(dir) = shm_dir() else { return };
    let server = TestServer::start().await;
    let body = data(11 * CHUNK as usize + 300, 33);
    let path = "/bucket/r.bin";
    server.put(path, body.clone(), Some(ETAG));
    let dest = dir.path().join("r.bin");

    // one mapped worker stops at chunk 5
    server.fault(
        path,
        Some(5 * CHUNK),
        Fault::Status {
            status: 403,
            retry_after: None,
        },
        1,
    );
    assert!(
        mapped_fetcher(1)
            .download(&job(&server.url(path), &dest, blake(&body)))
            .await
            .is_err()
    );
    let (part, state_path) = part_paths(&dest);
    assert_eq!(
        ResumeState::load(&state_path).unwrap().completed,
        vec![[0, 4]]
    );
    tamper(&part, 2 * CHUNK + 5);

    server.clear_log();
    let report = mapped_fetcher(4)
        .download(&job(&server.url(path), &dest, blake(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    assert_eq!((report.chunks_resumed, report.chunks_total), (4, 12));
    assert_eq!(report.write_mode, Some(WriteMode::Mmap));
    assert_eq!(
        range_starts(&server, path),
        [2].into_iter()
            .chain(5..12)
            .map(|i| i * CHUNK)
            .collect::<Vec<_>>()
    );
    assert!(!part.exists() && !state_path.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mapped_gcs_downloads_check_crc32c_per_chunk() {
    use blob_beam::checksum::Crc32c;

    let Some(dir) = shm_dir() else { return };
    let body = data(7 * CHUNK as usize + 5, 34);
    let served = body.clone();
    let server = crate::mock_gcs::server(move |req| {
        let crc = if req.path().contains("bad") {
            Crc32c::of(b"other")
        } else {
            Crc32c::of(&served)
        };
        Some(crate::mock_gcs::object(req, &served, 17, crc))
    })
    .await;
    let transport =
        blob_beam::Transport::with_gcs_emulator(transport_config(), server.addr).unwrap();
    let mut mapped = config();
    mapped.write_mode = WriteMode::Mmap;
    let fetcher =
        blob_beam::Fetcher::with_transport(transport, mapped, blob_beam::engine::silent());

    let good = crate::mock_gcs::job("good", &dir.path().join("good"), None);
    let report = fetcher.download(&good).await.unwrap();
    assert_eq!(std::fs::read(&good.dest).unwrap(), body);
    assert_eq!(report.write_mode, Some(WriteMode::Mmap));
    assert!(report.chunks_total > 1, "{report:?}");

    let bad = crate::mock_gcs::job("bad", &dir.path().join("bad"), None);
    let err = fetcher.download(&bad).await.unwrap_err();
    assert!(format!("{err:#}").contains("CRC32C"), "{err:#}");
    assert!(!bad.dest.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mapped_writes_fall_back_to_the_page_cache_off_tmpfs() {
    let server = TestServer::start().await;
    let dir = direct_dir();
    let body = data(9 * CHUNK as usize + 77, 35);
    server.put("/bucket/f.bin", body.clone(), Some(ETAG));
    let dest = dir.path().join("f.bin");
    let report = mapped_fetcher(4)
        .download(&job(&server.url("/bucket/f.bin"), &dest, blake(&body)))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), body);
    let expected = if on_tmpfs_with_room(dir.path(), body.len() as u64) {
        WriteMode::Mmap
    } else {
        WriteMode::Buffered
    };
    assert_eq!(report.write_mode, Some(expected));
}

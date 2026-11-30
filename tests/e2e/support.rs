//! Shared test helpers

use std::num::{NonZeroU64, NonZeroUsize};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use blob_fetch::engine::{DownloadJob, FetchConfig, Fetcher, Verification};
use blob_fetch::retry::RetryPolicy;
use blob_fetch::source::RemoteObject;
use blob_fetch::types::RedactedUrl;

pub const CHUNK: u64 = 64 * 1024;

/// Deterministic pseudo-random bytes
pub fn data(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

/// Small chunks, fast retries and checkpoints, so tests exercise many ranges quickly
pub fn config() -> FetchConfig {
    FetchConfig {
        concurrency: NonZeroUsize::new(4).unwrap(),
        connections: NonZeroUsize::new(8).unwrap(),
        chunk_size: NonZeroU64::new(CHUNK).unwrap(),
        min_parallel_size: 16 * 1024,
        retry: RetryPolicy {
            max_retries: 5,
            base_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(50),
        },
        stall_timeout: Duration::from_secs(5),
        write_buffer: NonZeroUsize::new(16 * 1024).unwrap(),
        checkpoint_interval: Duration::from_millis(20),
        ..FetchConfig::default()
    }
}

/// A fetcher whose events are captured as display strings
pub fn fetcher(config: FetchConfig) -> (Fetcher, Arc<Mutex<Vec<String>>>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = events.clone();
    let fetcher = Fetcher::new(
        config,
        Arc::new(move |event| sink.lock().unwrap().push(event.to_string())),
    )
    .unwrap();
    (fetcher, events)
}

pub fn job(url: &str, dest: &Path, verification: Verification) -> DownloadJob {
    DownloadJob {
        object: RemoteObject::plain(RedactedUrl::parse(url).unwrap()),
        dest: dest.to_path_buf(),
        verification,
        size: None,
        force: false,
    }
}

pub fn part_paths(dest: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let paths = blob_fetch::engine::PartPaths::for_dest(dest);
    (paths.part, paths.state)
}

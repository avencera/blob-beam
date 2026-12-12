//! Shared test helpers

use std::fs;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use blob_beam::engine::{DownloadJob, FetchConfig, Fetcher, Verification};
use blob_beam::retry::RetryPolicy;
use blob_beam::source::RemoteObject;
use blob_beam::transport::{Transport, TransportConfig};
use blob_beam::types::RedactedUrl;
use serde_json::Value;

/// Saved upload checkpoints with at least one part or shard available for restart
pub fn gcs_checkpoints(dir: &Path) -> impl Iterator<Item = Value> {
    fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            // a complete temporary file can still be waiting for fsync and rename
            let name = path.file_name()?.to_str()?;
            if !name.starts_with("gcs-") || !name.ends_with(".json") {
                return None;
            }
            let j: Value = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
            (j["parts"].as_object().is_some_and(|p| !p.is_empty())
                || j["shards"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|s| s["proof"].is_object())))
            .then_some(j)
        })
}

pub const CHUNK: u64 = 64 * 1024;

/// How long a test waits before calling a run deadlocked: far longer than any healthy run takes
/// on a heavily loaded machine, so only a run that never ends reaches it; at ten runnable
/// threads per core, healthy plans have taken over a minute
pub const DEADLOCK_GUARD: Duration = Duration::from_secs(300);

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

/// A small request budget and a stall timeout no request reaches, so a test that holds requests
/// in a mock, or a slow but healthy request on a loaded machine, is never retried as a stall;
/// tests of stall handling set their own short timeout
pub fn transport_config() -> TransportConfig {
    TransportConfig {
        connections: NonZeroUsize::new(8).unwrap(),
        stall_timeout: 2 * DEADLOCK_GUARD,
        http2: false,
        ..TransportConfig::default()
    }
}

/// Small chunks, fast retries and checkpoints, so tests exercise many ranges quickly
pub fn config() -> FetchConfig {
    FetchConfig {
        concurrency: NonZeroUsize::new(4).unwrap(),
        chunk_size: NonZeroU64::new(CHUNK).unwrap(),
        min_parallel_size: 16 * 1024,
        retry: RetryPolicy {
            max_retries: 5,
            base_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(50),
        },
        write_buffer: NonZeroUsize::new(16 * 1024).unwrap(),
        checkpoint_interval: Duration::from_millis(20),
        ..FetchConfig::default()
    }
}

/// A fetcher on [`transport_config`] whose events are captured as display strings
pub fn fetcher(config: FetchConfig) -> (Fetcher, Arc<Mutex<Vec<String>>>) {
    fetcher_on(transport_config(), config)
}

/// A fetcher on its own transport built from `transport`
pub fn fetcher_on(
    transport: TransportConfig,
    config: FetchConfig,
) -> (Fetcher, Arc<Mutex<Vec<String>>>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = events.clone();
    let fetcher = Fetcher::with_transport(
        Transport::new(transport).unwrap(),
        config,
        Arc::new(move |event| sink.lock().unwrap().push(event.to_string())),
    );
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
    let paths = blob_beam::engine::PartPaths::for_dest(dest);
    (paths.part, paths.state)
}

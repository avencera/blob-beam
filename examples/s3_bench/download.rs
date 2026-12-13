//! `download`: a staged prefix back to a fresh local directory through blob-beam's bulk
//! downloader (`run_bulk`, the engine behind `sync`, `manifest` and `pull-stage`), in one of
//! three shapes:
//!
//! - `get`: every staged object of the run's files, named from the manifest and fetched as it is
//!   in S3, so a split file stays `<name>.part-NNNN` objects: the same objects s5cmd and the AWS
//!   CLI fetch
//! - `sync`: the prefix as `blob-beam sync` fetches it, one `ListObjectsV2` listing and then
//!   every listed object, with no content digest
//! - `stage`: `pull-stage`'s plan over SigV4 S3 instead of CloudFront: every object, then each
//!   split file joined from its parts (which are then removed)
//!
//! With `--blake3`, `get` and `stage` check every object, and `stage` every joined file, against
//! the manifest's BLAKE3 before moving it into place, as `pull-stage` does by default.
//! `check-download` then compares the directory with the manifest, outside the timed run
//!
//! With `--sink memory`, `get` and `sync` stream every object through
//! `Fetcher::download_to_sink` into a counting sink that drops the bytes, with no file system
//! I/O: the network, verification (BLAKE3 with `--blake3`, and every GCS object's CRC32C) and
//! request path of an in-memory consumer, without assembling or retaining objects.
//!
//! With `--sink bytes`, `get` and `sync` load each complete object into a [`BytesSink`], take
//! the assembled [`Bytes`], verify the assembled bytes against the manifest (length and, with
//! `--blake3`, BLAKE3), and record end-to-end throughput, peak live object bytes, and how long
//! objects stayed in memory (dropped per object after verification, or held until the entire
//! run finishes with `--retain-bytes`)

use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use blob_beam::bulk::{BulkFile, BulkJoin, BulkOptions, BulkPlan, BulkReport, run_bulk};
use blob_beam::engine::{
    BytesSink, DownloadOutcome, FetchEvent, ObjectLen, RangeSink, SinkJob, SinkReport,
    SinkVerification, Verification, WriteMode,
};
use blob_beam::source::{BucketName, ObjectSource, S3Object, SourceResolver};
use blob_beam::sync::{PrefixUrl, SyncFilter, plan_sync};
use blob_beam::types::{Blake3Hex, ByteSize, ExpectedDigest, SafeRelPath};
use blob_beam::upload::walk_tree;
use blob_beam::{FetchConfig, Fetcher};
use bytes::Bytes;
use clap::{Args, ValueEnum};
use eyre::{Result, WrapErr, bail, ensure, eyre};
use futures::{StreamExt, TryStreamExt};
use serde::Serialize;

use crate::evidence::{Evidence, Flow};
use crate::remote::{Remote, RemoteArgs, fingerprint, generations};
use crate::tree::{ExpectedObject, FileSet, Manifest};

/// How a run fetches the prefix
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Mode {
    /// Every staged object, named from the manifest, as it is in S3
    Get,
    /// One listing of the prefix, then every listed object (no digests, `--files all` only)
    Sync,
    /// Every staged object, then each split file joined from its parts
    Stage,
}

/// Where a run's bytes go
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SinkKind {
    /// Files in `--dest`, through `run_bulk`
    File,
    /// A counting in-memory sink per object, through `Fetcher::download_to_sink`, with no file
    /// system I/O (`get` and `sync` only); drops bytes without assembling objects
    Memory,
    /// Complete object loading into `BytesSink` per object, taking the assembled `Bytes` and
    /// verifying them against the manifest (`get` and `sync` only)
    Bytes,
}

/// `download` arguments
#[derive(Args, Debug)]
pub struct DownloadArgs {
    /// The manifest `gen` wrote
    #[arg(long)]
    pub manifest: PathBuf,
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// The files to fetch
    #[arg(long, value_enum, default_value_t = FileSet::All)]
    pub files: FileSet,
    /// How to fetch them
    #[arg(long, value_enum)]
    pub mode: Mode,
    /// Check every object (and in `stage` every joined file) against the manifest's BLAKE3
    /// before moving it into place; `sync` takes no digests
    #[arg(long)]
    pub blake3: bool,
    /// The directory to fill (created; must be missing or empty); `--sink file` only
    #[arg(long, required_if_eq("sink", "file"))]
    pub dest: Option<PathBuf>,
    /// Where the bytes go: files in `--dest`, a counting sink (`memory`), or `BytesSink` object
    /// loading (`bytes`)
    #[arg(long, value_enum, default_value_t = SinkKind::File)]
    pub sink: SinkKind,
    /// Retain every assembled `Bytes` object in memory until the whole run finishes (`--sink
    /// bytes` only); when unset, each object is dropped right after `take()` and verification
    #[arg(long)]
    pub retain_bytes: bool,
    /// Name of this run in the results
    #[arg(long)]
    pub label: String,
    /// Requests in flight (the transport's connection budget)
    #[arg(long, default_value_t = 64)]
    pub connections: usize,
    /// Range workers per file [default: --connections, so one large file can fill the budget]
    #[arg(long)]
    pub concurrency: Option<usize>,
    /// The largest range one request covers
    #[arg(long, default_value = "16MiB")]
    pub chunk_size: ByteSize,
    /// Files up to this size download as one stream
    #[arg(long, default_value = "4MiB")]
    pub min_parallel_size: ByteSize,
    /// Files downloaded at once (their range workers share the connection budget)
    #[arg(long, default_value_t = 32)]
    pub file_concurrency: usize,
    /// Small files downloaded at once beside the large ones
    #[arg(long, default_value_t = 64)]
    pub small_streams: usize,
    /// How ranged downloads write: `direct` (around the page cache), `buffered`, or `mmap`
    /// (a shared mapping on Linux tmpfs, else `buffered`)
    #[arg(long, default_value = "direct")]
    pub write_mode: WriteMode,
    /// Bytes coalesced per positional disk write (buffered and mmap writes cap at 512 KiB)
    #[arg(long, default_value = "2MiB")]
    pub write_buffer: ByteSize,
    /// Where the JSON result goes
    #[arg(long)]
    pub out: PathBuf,
    /// Counter sampling period in milliseconds
    #[arg(long, default_value_t = 250)]
    pub sample_ms: u64,
}

/// The content check a `get` or `stage` run makes as it downloads
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Digest {
    Blake3,
    None,
}

/// What one run fetches and checks, parsed from the arguments so `sync` can never carry a
/// digest or a file subset
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Get(FileSet, Digest),
    Sync,
    Stage(FileSet, Digest),
}

impl Shape {
    fn of(args: &DownloadArgs) -> Result<Self> {
        let digest = if args.blake3 {
            Digest::Blake3
        } else {
            Digest::None
        };
        Ok(match args.mode {
            Mode::Get => Self::Get(args.files, digest),
            Mode::Stage => Self::Stage(args.files, digest),
            Mode::Sync => {
                ensure!(!args.blake3, "sync takes no digests; drop --blake3");
                ensure!(
                    args.files == FileSet::All,
                    "sync fetches the whole prefix; use --files all"
                );
                Self::Sync
            }
        })
    }
}

/// Where one run's bytes go, parsed from the arguments so an in-memory run never names a
/// directory or joins parts
#[derive(Clone, Debug, PartialEq, Eq)]
enum Output {
    Files(PathBuf),
    Memory,
    Bytes { retain_all: bool },
}

impl Output {
    fn of(args: &DownloadArgs, shape: Shape) -> Result<Self> {
        ensure!(
            !args.retain_bytes || args.sink == SinkKind::Bytes,
            "--retain-bytes requires --sink bytes"
        );
        match (args.sink, &args.dest) {
            (SinkKind::File, Some(dest)) => Ok(Self::Files(dest.clone())),
            (SinkKind::File, None) => bail!("--sink file needs --dest"),
            (SinkKind::Memory | SinkKind::Bytes, Some(_)) => {
                bail!("in-memory sinks write no files; drop --dest")
            }
            (SinkKind::Memory, None) => {
                ensure!(
                    !matches!(shape, Shape::Stage(..)),
                    "stage joins parts into files; use --sink file"
                );
                Ok(Self::Memory)
            }
            (SinkKind::Bytes, None) => {
                ensure!(
                    !matches!(shape, Shape::Stage(..)),
                    "stage joins parts into files; use --sink file"
                );
                Ok(Self::Bytes {
                    retain_all: args.retain_bytes,
                })
            }
        }
    }

    fn is_in_memory(&self) -> bool {
        !matches!(self, Self::Files(_))
    }
}

/// The settings a run used
#[derive(Debug, Serialize)]
pub struct Settings {
    connections: usize,
    concurrency: usize,
    chunk_size: u64,
    min_parallel_size: u64,
    file_concurrency: usize,
    small_streams: usize,
    write_mode: WriteMode,
    write_buffer: usize,
    drop_page_cache: bool,
    max_retries: u32,
}

/// One counter sample: milliseconds since start and bytes received
type Sample = (u64, u64);

/// What one run did
#[derive(Debug, Serialize)]
pub struct DownloadResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    gcs: Option<Evidence>,
    /// The directory filled; absent for a memory run
    #[serde(skip_serializing_if = "Option::is_none")]
    dest: Option<String>,
    sink: SinkKind,
    /// Objects whose BLAKE3 an in-memory run checked
    #[serde(skip_serializing_if = "Option::is_none")]
    verified_objects: Option<usize>,
    /// Object loading, memory high-water mark, and residence metrics (`--sink bytes` only)
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes_load: Option<BytesLoadStats>,
    label: String,
    tool: &'static str,
    version: &'static str,
    mode: Mode,
    files: FileSet,
    blake3: bool,
    settings: Settings,
    prefix: String,
    /// Objects fetched
    objects: usize,
    /// Split files joined from their parts (`stage` only)
    joined: usize,
    /// Bytes of the objects fetched
    total_bytes: u64,
    /// Bytes the fetcher received, retried ranges included
    fetched_bytes: u64,
    wall_secs: f64,
    gb_per_sec: f64,
    gib_per_sec: f64,
    objects_per_sec: f64,
    /// Request retries the reports count
    retries: u64,
    /// Retry events seen
    retry_events: u64,
    /// Retry events for `503` or `SlowDown`
    slowdown_503: u64,
    /// `[ms, bytes received]`
    timeline: Vec<Sample>,
}

/// One staged object as a bulk file under `prefix`
fn bulk_file(
    resolver: &SourceResolver,
    bucket: &BucketName,
    prefix: &str,
    object: &ExpectedObject,
    digest: Digest,
) -> Result<BulkFile> {
    let key = format!("{prefix}{}", object.key);
    Ok(BulkFile {
        object: resolver.resolve(&ObjectSource::S3(S3Object {
            bucket: bucket.clone(),
            key: key.parse()?,
        }))?,
        rel_path: object.key.parse()?,
        verification: verification(&object.blake3, digest)?,
        size: Some(object.size),
    })
}

fn verification(blake3: &str, digest: Digest) -> Result<Verification> {
    Ok(match digest {
        Digest::Blake3 => Verification::Digest(ExpectedDigest::Blake3(blake3.parse()?)),
        Digest::None => Verification::None,
    })
}

/// Each split file's parts in order and its whole BLAKE3, by path
fn joins_of(objects: &[&ExpectedObject], digest: Digest) -> Result<Vec<BulkJoin>> {
    let mut split: BTreeMap<&str, (Vec<&ExpectedObject>, &str, u64)> = BTreeMap::new();
    for object in objects {
        if let (Some(whole), Some(parts)) = (&object.whole_blake3, object.whole_parts) {
            let entry = split
                .entry(&object.file)
                .or_insert_with(|| (Vec::new(), whole, parts));
            entry.0.push(object);
        }
    }
    split
        .into_iter()
        .map(|(file, (mut parts, whole, count))| {
            ensure!(
                parts.len() as u64 == count,
                "{file} has {} parts in the manifest, which says {count}",
                parts.len()
            );
            // `.part-NNNN` keys sort in part order
            parts.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(BulkJoin {
                rel_path: file.parse()?,
                parts: parts
                    .iter()
                    .map(|part| part.key.parse())
                    .collect::<Result<Vec<SafeRelPath>>>()?,
                verification: verification(whole, digest)?,
            })
        })
        .collect()
}

/// The bulk plan for `shape`: from the manifest for `get` and `stage`, from one listing for
/// `sync` (so that run's wall time includes it, as `blob-beam sync`'s does)
async fn plan(
    shape: Shape,
    manifest: &Manifest,
    fetcher: &Fetcher,
    remote: &Remote,
) -> Result<(BulkPlan, Option<String>)> {
    let resolver = &remote.resolver;
    let target = &remote.prefix;
    let filter = SyncFilter::default();
    let PrefixUrl::S3(url) = target else {
        let PrefixUrl::Gcs(url) = target else {
            unreachable!()
        };
        let (files, digest) = match shape {
            Shape::Get(files, digest) | Shape::Stage(files, digest) => (files, digest),
            Shape::Sync => (FileSet::All, Digest::None),
        };
        let expected = manifest.objects_in(files)?;
        let listed = remote.list(fetcher).await?;
        let versions = generations(&listed, target.prefix(), &expected)?;
        let mut plan = plan_sync(resolver, target, listed, &filter)?;
        let hashes: BTreeMap<_, _> = expected.iter().map(|o| (&*o.key, &o.blake3)).collect();
        for file in &mut plan.files {
            file.verification = verification(hashes[file.rel_path.as_str()], digest)?;
        }
        if matches!(shape, Shape::Stage(..)) {
            plan.joins = joins_of(&expected, digest)?;
        }
        return Ok((
            plan,
            Some(fingerprint(
                url.bucket().as_str(),
                target.prefix(),
                &versions,
            )?),
        ));
    };
    let from_manifest = |files: FileSet, digest: Digest| -> Result<(BulkPlan, Vec<_>)> {
        let objects = manifest.objects_in(files)?;
        let plan = BulkPlan {
            files: objects
                .iter()
                .map(|object| bulk_file(resolver, &url.bucket, target.prefix(), object, digest))
                .collect::<Result<_>>()?,
            joins: Vec::new(),
        };
        Ok((plan, objects))
    };
    let plan = match shape {
        Shape::Get(files, digest) => from_manifest(files, digest)?.0,
        Shape::Stage(files, digest) => {
            let (mut plan, objects) = from_manifest(files, digest)?;
            plan.joins = joins_of(&objects, digest)?;
            plan
        }
        Shape::Sync => {
            let listed = remote.list(fetcher).await?;
            plan_sync(resolver, target, listed, &filter)?
        }
    };
    Ok((plan, None))
}

/// Fails unless `dir` is missing or an empty directory, so every run writes every file anew
fn fresh_dir(dir: &Path) -> Result<()> {
    match std::fs::read_dir(dir) {
        Ok(mut entries) => ensure!(entries.next().is_none(), "{} is not empty", dir.display()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err).wrap_err_with(|| format!("reading {}", dir.display())),
    }
    Ok(())
}

/// Runs the download and writes its result
pub async fn download(args: &DownloadArgs) -> Result<DownloadResult> {
    let shape = Shape::of(args)?;
    let output = Output::of(args, shape)?;
    if let Output::Files(dest) = &output {
        fresh_dir(dest)?;
    }
    let manifest = Manifest::load(&args.manifest)?;
    let connections = NonZeroUsize::new(args.connections)
        .ok_or_else(|| eyre!("--connections must be positive"))?;
    let concurrency = NonZeroUsize::new(args.concurrency.unwrap_or(args.connections))
        .ok_or_else(|| eyre!("--concurrency must be positive"))?;
    let write_buffer = usize::try_from(args.write_buffer.0)
        .ok()
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| eyre!("--write-buffer must be a positive size"))?;
    let config = FetchConfig {
        concurrency,
        chunk_size: NonZeroU64::new(args.chunk_size.0)
            .ok_or_else(|| eyre!("--chunk-size must be positive"))?,
        min_parallel_size: args.min_parallel_size.0,
        write_buffer,
        write_mode: args.write_mode,
        ..FetchConfig::default()
    };
    let options = BulkOptions {
        file_concurrency: NonZeroUsize::new(args.file_concurrency)
            .ok_or_else(|| eyre!("--file-concurrency must be positive"))?,
        small_streams: NonZeroUsize::new(args.small_streams)
            .ok_or_else(|| eyre!("--small-streams must be positive"))?,
        keep_parts: false,
        force: false,
    };
    let settings = Settings {
        connections: connections.get(),
        concurrency: concurrency.get(),
        chunk_size: config.chunk_size.get(),
        min_parallel_size: config.min_parallel_size,
        file_concurrency: options.file_concurrency.get(),
        small_streams: options.small_streams.get(),
        write_mode: config.write_mode,
        write_buffer: config.write_buffer.get(),
        drop_page_cache: config.drop_page_cache,
        max_retries: config.retry.max_retries,
    };
    let retry_events = Arc::new(AtomicU64::new(0));
    let slowdowns = Arc::new(AtomicU64::new(0));
    let events = {
        let (retry_events, slowdowns) = (retry_events.clone(), slowdowns.clone());
        Arc::new(move |event: &FetchEvent| {
            if let FetchEvent::Retrying { reason, .. } = event {
                retry_events.fetch_add(1, Ordering::Relaxed);
                // the reason names the object, whose key may hold "503"
                if reason.contains("returned 503") || reason.contains("SlowDown") {
                    slowdowns.fetch_add(1, Ordering::Relaxed);
                }
            }
            eprintln!("download: {event}");
        })
    };
    let remote = args.remote.connect(connections.get()).await?;
    let fetcher = Fetcher::with_transport(remote.transport.clone(), config, events);

    let started = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let fetcher = fetcher.clone();
        let stop = stop.clone();
        let period = Duration::from_millis(args.sample_ms.max(10));
        let label = args.label.clone();
        tokio::spawn(async move {
            let mut samples: Vec<Sample> = Vec::new();
            let mut tick = tokio::time::interval(period);
            let mut last_beat = (Instant::now(), 0u64);
            while !stop.load(Ordering::Relaxed) {
                tick.tick().await;
                let received = fetcher.bytes_received();
                samples.push((started.elapsed().as_millis() as u64, received));
                if last_beat.0.elapsed() >= Duration::from_secs(5) {
                    let rate =
                        (received - last_beat.1) as f64 / 1e9 / last_beat.0.elapsed().as_secs_f64();
                    eprintln!(
                        "download {label}: {:.0}s {:.1} GiB received, {rate:.2} GB/s",
                        started.elapsed().as_secs_f64(),
                        received as f64 / (1u64 << 30) as f64,
                    );
                    last_beat = (Instant::now(), received);
                }
            }
            samples
        })
    };
    let outcome: Result<(BulkPlanSize, Ran, Option<String>)> = async {
        let (plan, generations) = plan(shape, &manifest, &fetcher, &remote).await?;
        let size = BulkPlanSize::of(&plan)?;
        let ran = match &output {
            Output::Files(dest) => Ran::of_bulk(&run_bulk(&fetcher, plan, dest, options).await?),
            Output::Memory => Ran::of_sinks(&to_memory(&fetcher, plan, options).await?),
            Output::Bytes { retain_all } => to_bytes(&fetcher, plan, options, *retain_all).await?,
        };
        Ok((size, ran, generations))
    }
    .await;
    let wall_secs = started.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    // a tick that raced the end of the run would add an idle sample after it
    let end_ms = (wall_secs * 1000.0) as u64;
    let mut timeline: Vec<Sample> = sampler
        .await?
        .into_iter()
        .filter(|sample| sample.0 <= end_ms)
        .collect();
    let (size, ran, generations) = outcome?;
    // the last bytes land between the last tick and the end
    timeline.push((end_ms, fetcher.bytes_received()));
    ensure!(
        ran.sources == size.objects && ran.present == 0 && ran.skipped_parts == 0,
        "{}: {} of {} objects reported, {} files already present, {} parts skipped; the \
         destination was not fresh",
        args.label,
        ran.sources,
        size.objects,
        ran.present,
        ran.skipped_parts
    );
    if output.is_in_memory() {
        ensure!(
            ran.bytes == size.bytes,
            "{}: the objects delivered {} bytes, not {}",
            args.label,
            ran.bytes,
            size.bytes
        );
    }
    let (mode, files) = match shape {
        Shape::Get(files, _) => (Mode::Get, files),
        Shape::Sync => (Mode::Sync, FileSet::All),
        Shape::Stage(files, _) => (Mode::Stage, files),
    };
    let gcs = generations
        .map(|versions| {
            Evidence::capture(
                remote.transport.config().gcs_transport,
                Flow::Download,
                remote.transport.gcs_routes(),
                versions,
                size.bytes,
                fetcher.bytes_received(),
            )
        })
        .transpose()?;
    let result = DownloadResult {
        gcs,
        dest: match &output {
            Output::Files(dest) => Some(dest.display().to_string()),
            Output::Memory | Output::Bytes { .. } => None,
        },
        sink: args.sink,
        verified_objects: output.is_in_memory().then_some(ran.verified),
        bytes_load: ran.bytes_load,
        label: args.label.clone(),
        tool: "blob-beam",
        version: env!("CARGO_PKG_VERSION"),
        mode,
        files,
        blake3: args.blake3,
        settings,
        prefix: args.remote.prefix.clone(),
        objects: size.objects,
        joined: ran.joined,
        total_bytes: size.bytes,
        fetched_bytes: ran.fetched_bytes,
        wall_secs,
        gb_per_sec: size.bytes as f64 / 1e9 / wall_secs,
        gib_per_sec: size.bytes as f64 / (1u64 << 30) as f64 / wall_secs,
        objects_per_sec: size.objects as f64 / wall_secs,
        retries: ran.retries,
        retry_events: retry_events.load(Ordering::Relaxed),
        slowdown_503: slowdowns.load(Ordering::Relaxed),
        timeline,
    };
    std::fs::write(&args.out, serde_json::to_vec(&result)?)?;
    Ok(result)
}

/// What a run reported, from its bulk report or its sink reports
#[derive(Debug)]
struct Ran {
    /// Objects the reports account for (a file joined in place counts its parts)
    sources: usize,
    /// Files found already in place
    present: usize,
    /// Parts of joins left unbuilt
    skipped_parts: usize,
    /// Split files joined from their parts
    joined: usize,
    /// Bytes of the objects delivered
    bytes: u64,
    /// Bytes received, retried ranges included
    fetched_bytes: u64,
    /// Request retries
    retries: u64,
    /// Objects whose BLAKE3 was checked
    verified: usize,
    /// Object loading and residence metrics (`--sink bytes` only)
    bytes_load: Option<BytesLoadStats>,
}

/// Summary of how long assembled `Bytes` objects stayed in memory (`--sink bytes`)
#[derive(Debug, Serialize)]
struct ResidenceStats {
    count: usize,
    min: f64,
    median: f64,
    p90: f64,
    max: f64,
    mean: f64,
}

impl ResidenceStats {
    fn of(values: &[f64]) -> Self {
        if values.is_empty() {
            return Self {
                count: 0,
                min: 0.0,
                median: 0.0,
                p90: 0.0,
                max: 0.0,
                mean: 0.0,
            };
        }
        let mut sorted = values.to_vec();
        sorted.sort_by(f64::total_cmp);
        let mid = sorted.len() / 2;
        let median = if sorted.len().is_multiple_of(2) {
            (sorted[mid - 1] + sorted[mid]) / 2.0
        } else {
            sorted[mid]
        };
        let pct = |p: usize| sorted[(sorted.len() - 1) * p / 100];
        let mean = sorted.iter().sum::<f64>() / sorted.len() as f64;
        Self {
            count: sorted.len(),
            min: sorted[0],
            median,
            p90: pct(90),
            max: sorted[sorted.len() - 1],
            mean,
        }
    }
}

/// End-to-end object loading metrics for `--sink bytes`
#[derive(Debug, Serialize)]
struct BytesLoadStats {
    /// `"per-object"` (dropped after `take()` + verify) or `"all-objects"` (retained until all
    /// objects finish and verify)
    retention: &'static str,
    /// Objects held simultaneously until run completion (`0` in per-object mode)
    retained_objects: usize,
    /// Assembled bytes held simultaneously until run completion (`0` in per-object mode)
    retained_bytes: u64,
    /// Peak simultaneous in-flight + retained object bytes tracked in process
    peak_live_bytes: u64,
    /// Cumulative seconds spent hashing assembled `Bytes` after `take()`
    verify_secs: f64,
    /// How long each object stayed in memory (from `BytesSink` allocation to drop), in seconds
    object_residence_secs: ResidenceStats,
}

impl Ran {
    fn of_bulk(report: &BulkReport) -> Self {
        Self {
            // a file joined in place reports once, counting its parts as its sources
            sources: report.files.iter().map(|file| file.sources).sum(),
            present: report
                .files
                .iter()
                .filter(|file| file.outcome != DownloadOutcome::Downloaded)
                .count(),
            skipped_parts: report.skipped_parts.len(),
            joined: report.joined.iter().filter(|(_, built)| *built).count(),
            bytes: report.files.iter().map(|file| file.size).sum(),
            fetched_bytes: report.fetched_bytes(),
            retries: report.files.iter().map(|file| file.retries).sum(),
            verified: report
                .files
                .iter()
                .filter(|file| file.verified.is_some())
                .count(),
            bytes_load: None,
        }
    }

    fn of_sinks(reports: &[SinkReport]) -> Self {
        Self {
            sources: reports.len(),
            present: 0,
            skipped_parts: 0,
            joined: 0,
            bytes: reports.iter().map(|report| report.size).sum(),
            fetched_bytes: reports.iter().map(|report| report.fetched_bytes).sum(),
            retries: reports.iter().map(|report| report.retries).sum(),
            verified: reports
                .iter()
                .filter(|report| report.verified.is_some())
                .count(),
            bytes_load: None,
        }
    }
}

/// Counts the bytes one download hands it and keeps none, refusing any write outside the
/// prepared length: an in-memory consumer without its copy
#[derive(Debug, Default)]
struct CountingSink {
    /// The prepared length, `None` before `prepare` or for an unknown length
    len: std::sync::Mutex<Option<u64>>,
    /// Bytes written, a rewound range's twice
    written: AtomicU64,
}

impl RangeSink for CountingSink {
    async fn prepare(&self, len: ObjectLen) -> std::io::Result<()> {
        *self.len.lock().expect("sink lock") = match len {
            ObjectLen::Known(len) => Some(len),
            ObjectLen::Unknown => None,
        };
        self.written.store(0, Ordering::Relaxed);
        Ok(())
    }

    async fn write_at(&self, offset: u64, data: Bytes) -> std::io::Result<()> {
        let end = offset + data.len() as u64;
        if let Some(len) = *self.len.lock().expect("sink lock")
            && end > len
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("a write to bytes {offset}..{end} of a {len}-byte object"),
            ));
        }
        self.written.fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(())
    }
}

/// Streams every object of `plan` into its own [`CountingSink`]: small objects (one request
/// each) `small_streams` at a time beside `file_concurrency` larger ones, every request on the
/// fetcher's one connection budget
async fn to_memory(
    fetcher: &Fetcher,
    plan: BulkPlan,
    options: BulkOptions,
) -> Result<Vec<SinkReport>> {
    ensure!(plan.joins.is_empty(), "a memory run joins no parts");
    let small_max = fetcher.config().min_parallel_size;
    let (small, large): (Vec<BulkFile>, Vec<BulkFile>) = plan
        .files
        .into_iter()
        .partition(|file| file.size.is_some_and(|size| size <= small_max));
    let lane = |files: Vec<BulkFile>, at_once: NonZeroUsize| {
        futures::stream::iter(files)
            .map(|file| async move {
                let job = SinkJob {
                    object: file.object,
                    verification: SinkVerification::try_from(file.verification)?,
                    size: file.size,
                };
                let sink = Arc::new(CountingSink::default());
                let report = fetcher
                    .download_to_sink(&job, sink.clone())
                    .await
                    .wrap_err_with(|| format!("downloading {}", file.rel_path))?;
                let written = sink.written.load(Ordering::Relaxed);
                ensure!(
                    written >= report.size,
                    "{}: the sink saw {written} of {} bytes",
                    file.rel_path,
                    report.size
                );
                Ok::<_, eyre::Report>(report)
            })
            .buffer_unordered(at_once.get())
            .try_collect::<Vec<_>>()
    };
    let (mut small, large) = futures::try_join!(
        lane(small, options.small_streams),
        lane(large, options.file_concurrency)
    )?;
    small.extend(large);
    Ok(small)
}

/// Tracks concurrent live object bytes across all in-flight and retained [`BytesSink`] buffers
struct LiveTracker {
    live_bytes: AtomicU64,
    peak_live_bytes: AtomicU64,
}

impl LiveTracker {
    fn new() -> Self {
        Self {
            live_bytes: AtomicU64::new(0),
            peak_live_bytes: AtomicU64::new(0),
        }
    }

    fn add(&self, delta: u64) {
        if delta == 0 {
            return;
        }
        let cur = self.live_bytes.fetch_add(delta, Ordering::Relaxed) + delta;
        self.peak_live_bytes.fetch_max(cur, Ordering::Relaxed);
    }

    fn sub(&self, delta: u64) {
        if delta == 0 {
            return;
        }
        self.live_bytes.fetch_sub(delta, Ordering::Relaxed);
    }

    fn peak(&self) -> u64 {
        self.peak_live_bytes.load(Ordering::Relaxed)
    }
}

/// Ownership guard for one allocated [`BytesSink`] buffer; releases its live-byte accounting on drop
struct LiveAlloc {
    tracker: Arc<LiveTracker>,
    bytes: u64,
    fixed: bool,
    allocated_at: Instant,
}

impl LiveAlloc {
    fn new(tracker: Arc<LiveTracker>, bytes: u64, fixed: bool, allocated_at: Instant) -> Self {
        tracker.add(bytes);
        Self {
            tracker,
            bytes,
            fixed,
            allocated_at,
        }
    }

    fn grow_to(&mut self, new_bytes: u64) {
        if let Some(delta) = new_bytes.checked_sub(self.bytes)
            && delta > 0
        {
            self.tracker.add(delta);
            self.bytes = new_bytes;
        }
    }

    fn elapsed_secs(&self) -> f64 {
        self.allocated_at.elapsed().as_secs_f64()
    }
}

impl Drop for LiveAlloc {
    fn drop(&mut self) {
        self.tracker.sub(self.bytes);
    }
}

/// Wraps [`BytesSink`] so peak live bytes and object residence start only when `prepare` actually
/// allocates the buffer, not while the task is queued waiting for a connection permit
struct TrackedBytesSink {
    inner: BytesSink,
    tracker: Arc<LiveTracker>,
    known_len: AtomicBool,
    alloc: std::sync::Mutex<Option<LiveAlloc>>,
}

impl TrackedBytesSink {
    fn new(limit: u64, tracker: Arc<LiveTracker>) -> Self {
        Self {
            inner: BytesSink::new(limit),
            tracker,
            known_len: AtomicBool::new(false),
            alloc: std::sync::Mutex::new(None),
        }
    }

    fn take(&self) -> (Bytes, Option<LiveAlloc>) {
        let bytes = self.inner.take();
        let alloc = self.alloc.lock().expect("alloc lock").take();
        (bytes, alloc)
    }
}

impl RangeSink for TrackedBytesSink {
    async fn prepare(&self, len: ObjectLen) -> std::io::Result<()> {
        // capture before prepare so a fresh buffer's allocation and zeroing count toward residence
        let alloc_started = Instant::now();
        self.inner.prepare(len).await?;
        let (known, initial_bytes) = match len {
            ObjectLen::Known(n) => (true, n),
            ObjectLen::Unknown => (false, 0),
        };
        self.known_len.store(known, Ordering::Relaxed);
        let mut slot = self.alloc.lock().expect("alloc lock");
        // BytesSink reuses an existing fixed-size buffer of the same length across retries, so
        // keep the original LiveAlloc and its residence timer intact when that happens
        if known
            && matches!(slot.as_ref(), Some(alloc) if alloc.fixed && alloc.bytes == initial_bytes)
        {
            return Ok(());
        }
        // otherwise BytesSink replaced its buffer; drop the old guard before recording the new one
        *slot = None;
        *slot = Some(LiveAlloc::new(
            self.tracker.clone(),
            initial_bytes,
            known,
            alloc_started,
        ));
        Ok(())
    }

    async fn write_at(&self, offset: u64, data: Bytes) -> std::io::Result<()> {
        let chunk_len = data.len() as u64;
        self.inner.write_at(offset, data).await?;
        if !self.known_len.load(Ordering::Relaxed)
            && let Some(end) = offset.checked_add(chunk_len)
            && let Some(alloc) = self.alloc.lock().expect("alloc lock").as_mut()
        {
            alloc.grow_to(end);
        }
        Ok(())
    }
}

/// Loads every object of `plan` into its own [`BytesSink`], calls [`BytesSink::take`] to obtain
/// the assembled [`Bytes`], verifies the assembled bytes against the manifest (length and, when
/// `--blake3` is requested, parallel BLAKE3 over the assembled buffer), and tracks live memory
/// and object residence times
async fn to_bytes(
    fetcher: &Fetcher,
    plan: BulkPlan,
    options: BulkOptions,
    retain_all: bool,
) -> Result<Ran> {
    ensure!(plan.joins.is_empty(), "a bytes run joins no parts");
    let small_max = fetcher.config().min_parallel_size;
    let (small, mut large): (Vec<BulkFile>, Vec<BulkFile>) = plan
        .files
        .into_iter()
        .partition(|file| file.size.is_some_and(|size| size <= small_max));
    // start largest objects first so a single huge object never runs alone at the tail
    large.sort_by_key(|a| std::cmp::Reverse(a.size));

    let tracker = Arc::new(LiveTracker::new());
    let verify_nanos = Arc::new(AtomicU64::new(0));
    let residences = Arc::new(std::sync::Mutex::new(Vec::<f64>::new()));
    let retained = Arc::new(std::sync::Mutex::new(
        Vec::<(Bytes, Option<LiveAlloc>)>::new(),
    ));

    let lane = |files: Vec<BulkFile>, at_once: NonZeroUsize| {
        let tracker = tracker.clone();
        let verify_nanos = verify_nanos.clone();
        let residences = residences.clone();
        let retained = retained.clone();
        futures::stream::iter(files)
            .map(move |file| {
                let tracker = tracker.clone();
                let verify_nanos = verify_nanos.clone();
                let residences = residences.clone();
                let retained = retained.clone();
                async move {
                    let expected_blake3 = match SinkVerification::try_from(file.verification)? {
                        SinkVerification::None => None,
                        SinkVerification::Blake3(digest) => Some(digest),
                    };
                    let limit = file.size.unwrap_or(u64::MAX);
                    let job = SinkJob {
                        object: file.object,
                        // verify the complete assembled `Bytes` after `take()` instead of
                        // hashing twice (GCS CRC32C is still verified on the wire)
                        verification: SinkVerification::None,
                        size: file.size,
                    };
                    let sink = Arc::new(TrackedBytesSink::new(limit, tracker));
                    let report = fetcher
                        .download_to_sink(&job, sink.clone())
                        .await
                        .wrap_err_with(|| format!("downloading {}", file.rel_path))?;
                    let (bytes, alloc) = sink.take();
                    drop(sink);
                    let assembled_len = bytes.len() as u64;
                    if assembled_len != report.size {
                        drop(bytes);
                        drop(alloc);
                        bail!(
                            "{}: BytesSink assembled {assembled_len} of {} bytes",
                            file.rel_path,
                            report.size
                        );
                    }
                    let verified = if let Some(expected) = expected_blake3 {
                        let check_bytes = bytes.clone();
                        let (actual, elapsed) = tokio::task::spawn_blocking(move || {
                            let verify_started = Instant::now();
                            let mut hasher = blake3::Hasher::new();
                            hasher.update_rayon(&check_bytes);
                            let digest = Blake3Hex::from_bytes(*hasher.finalize().as_bytes());
                            (digest, verify_started.elapsed())
                        })
                        .await
                        .map_err(|err| eyre!("BLAKE3 verification task failed: {err}"))?;
                        verify_nanos.fetch_add(elapsed.as_nanos() as u64, Ordering::Relaxed);
                        if actual != expected {
                            drop(bytes);
                            drop(alloc);
                            bail!(
                                "{}: assembled BytesSink BLAKE3 mismatch: expected {expected}, got {actual}",
                                file.rel_path
                            );
                        }
                        true
                    } else {
                        false
                    };
                    if retain_all {
                        retained.lock().expect("retained lock").push((bytes, alloc));
                    } else {
                        drop(bytes);
                        if let Some(alloc) = alloc {
                            residences
                                .lock()
                                .expect("residences lock")
                                .push(alloc.elapsed_secs());
                            drop(alloc);
                        }
                    }
                    Ok::<_, eyre::Report>((report, verified))
                }
            })
            .buffer_unordered(at_once.get())
            .try_collect::<Vec<_>>()
    };

    let (mut small_res, large_res) = futures::try_join!(
        lane(small, options.small_streams),
        lane(large, options.file_concurrency)
    )?;
    small_res.extend(large_res);

    let (retained_objects, retained_bytes) = if retain_all {
        let mut held = retained.lock().expect("retained lock");
        let objects = held.len();
        let total: u64 = held.iter().map(|(bytes, _)| bytes.len() as u64).sum();
        let mut res = residences.lock().expect("residences lock");
        for (bytes, alloc) in held.drain(..) {
            drop(bytes);
            if let Some(alloc) = alloc {
                res.push(alloc.elapsed_secs());
                drop(alloc);
            }
        }
        (objects, total)
    } else {
        (0, 0)
    };

    let res = residences.lock().expect("residences lock");
    let object_residence_secs = ResidenceStats::of(&res);
    let verify_secs = verify_nanos.load(Ordering::Relaxed) as f64 / 1e9;
    Ok(Ran {
        sources: small_res.len(),
        present: 0,
        skipped_parts: 0,
        joined: 0,
        bytes: small_res.iter().map(|(r, _)| r.size).sum(),
        fetched_bytes: small_res.iter().map(|(r, _)| r.fetched_bytes).sum(),
        retries: small_res.iter().map(|(r, _)| r.retries).sum(),
        verified: small_res.iter().filter(|(_, v)| *v).count(),
        bytes_load: Some(BytesLoadStats {
            retention: if retain_all {
                "all-objects"
            } else {
                "per-object"
            },
            retained_objects,
            retained_bytes,
            peak_live_bytes: tracker.peak(),
            verify_secs,
            object_residence_secs,
        }),
    })
}

/// A plan's object count and bytes
struct BulkPlanSize {
    objects: usize,
    bytes: u64,
}

impl BulkPlanSize {
    fn of(plan: &BulkPlan) -> Result<Self> {
        let mut bytes = 0;
        for file in &plan.files {
            bytes += file
                .size
                .ok_or_else(|| eyre!("{} has no listed size", file.rel_path))?;
        }
        ensure!(!plan.files.is_empty(), "nothing to download");
        Ok(Self {
            objects: plan.files.len(),
            bytes,
        })
    }
}

/// How a downloaded directory is laid out
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Layout {
    /// One file per staged object, split files as `<name>.part-NNNN` (`get`, `sync` and the
    /// tools)
    Objects,
    /// One file per tree file, split files joined (`stage`)
    Files,
}

/// Which downloaded files `check-download` hashes
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Hashing {
    /// Every file
    All,
    /// Every file over 64 MiB and every Nth other file
    Sample,
    /// None; names and sizes only
    None,
}

/// `check-download` arguments
#[derive(Args, Debug)]
pub struct CheckArgs {
    /// The manifest `gen` wrote
    #[arg(long)]
    pub manifest: PathBuf,
    /// The downloaded directory
    #[arg(long)]
    pub dir: PathBuf,
    /// The files the run fetched
    #[arg(long, value_enum, default_value_t = FileSet::All)]
    pub files: FileSet,
    /// How the run laid them out
    #[arg(long, value_enum)]
    pub layout: Layout,
    /// Which files to hash with BLAKE3 against the manifest
    #[arg(long, value_enum, default_value_t = Hashing::Sample)]
    pub blake3: Hashing,
    /// With `--blake3 sample`, hash every Nth file of 64 MiB or less
    #[arg(long, default_value_t = 40)]
    pub sample_every: usize,
    /// Where the JSON result goes (stdout too)
    #[arg(long)]
    pub out: Option<PathBuf>,
}

/// What `check-download` found
#[derive(Debug, Default, Serialize)]
pub struct CheckReport {
    /// Digest of the input manifest
    pub manifest_hash: String,
    /// The directory checked
    pub dir: String,
    /// The files checked
    pub files: Option<FileSet>,
    /// Their layout
    pub layout: Option<Layout>,
    /// Which were hashed
    pub blake3: Option<Hashing>,
    /// Files the manifest expects
    pub expected: usize,
    /// Files found
    pub found: usize,
    /// Expected bytes
    pub expected_bytes: u64,
    /// Bytes found
    pub found_bytes: u64,
    /// Expected but not found
    pub missing: usize,
    /// Found but not expected (a leftover working file counts)
    pub extra: usize,
    /// Found with another size
    pub size_mismatches: usize,
    /// Files hashed
    pub hashed: usize,
    /// Bytes hashed
    pub hashed_bytes: u64,
    /// Hashed files whose BLAKE3 matched
    pub blake3_ok: usize,
    /// Seconds the check took
    pub secs: f64,
    /// The first problems found
    pub problems: Vec<String>,
    /// Whether everything checked out
    pub ok: bool,
}

/// Every file `layout` puts in the directory, by relative path: its size and BLAKE3
fn expected_files(
    manifest: &Manifest,
    files: FileSet,
    layout: Layout,
) -> Result<BTreeMap<String, (u64, String)>> {
    let objects = manifest.objects_in(files)?;
    Ok(match layout {
        Layout::Objects => objects
            .iter()
            .map(|object| (object.key.clone(), (object.size, object.blake3.clone())))
            .collect(),
        Layout::Files => {
            let sizes = manifest.files_in(files);
            let mut expected = BTreeMap::new();
            for object in objects {
                // a split file's BLAKE3 is its parts' whole-blake3; any other file is one object
                let blake3 = object.whole_blake3.as_ref().unwrap_or(&object.blake3);
                let size = sizes
                    .get(object.file.as_str())
                    .ok_or_else(|| eyre!("{} is not in the manifest's files", object.file))?
                    .size;
                expected.insert(object.file.clone(), (size, blake3.clone()));
            }
            expected
        }
    })
}

/// The BLAKE3 of a file, read in bounded chunks and hashed on every core
fn blake3_of(path: &Path) -> Result<String> {
    Ok(blob_beam::digest::blake3_file(path)?.to_string())
}

/// Compares the directory with the manifest: exactly the expected names and sizes, then the
/// BLAKE3 of the files `--blake3` picks
pub fn check(args: &CheckArgs) -> Result<CheckReport> {
    let started = Instant::now();
    let manifest = Manifest::load(&args.manifest)?;
    let expected = expected_files(&manifest, args.files, args.layout)?;
    let found: BTreeMap<String, (PathBuf, u64)> = walk_tree(&args.dir)?
        .into_iter()
        .map(|file| {
            let size = std::fs::metadata(&file.path)
                .wrap_err_with(|| format!("reading {}", file.path.display()))?
                .len();
            Ok((file.rel_path, (file.path, size)))
        })
        .collect::<Result<_>>()?;
    let mut report = CheckReport {
        manifest_hash: manifest.fingerprint()?,
        dir: args.dir.display().to_string(),
        files: Some(args.files),
        layout: Some(args.layout),
        blake3: Some(args.blake3),
        expected: expected.len(),
        found: found.len(),
        expected_bytes: expected.values().map(|(size, _)| size).sum(),
        found_bytes: found.values().map(|(_, size)| size).sum(),
        ..CheckReport::default()
    };
    let mut problems = Vec::new();
    for path in found.keys() {
        if !expected.contains_key(path) {
            report.extra += 1;
            problems.push(format!("{path}: not expected"));
        }
    }
    let every = args.sample_every.max(1);
    for (index, (path, (size, blake3))) in expected.iter().enumerate() {
        let Some((on_disk, found_size)) = found.get(path) else {
            report.missing += 1;
            problems.push(format!("{path}: missing"));
            continue;
        };
        if found_size != size {
            report.size_mismatches += 1;
            problems.push(format!("{path}: {found_size} bytes != {size}"));
            continue;
        }
        let hash = match args.blake3 {
            Hashing::All => true,
            Hashing::Sample => *size > 64 << 20 || index % every == 0,
            Hashing::None => false,
        };
        if hash {
            report.hashed += 1;
            report.hashed_bytes += size;
            let actual = blake3_of(on_disk)?;
            if actual == *blake3 {
                report.blake3_ok += 1;
            } else {
                problems.push(format!("{path}: BLAKE3 {actual} != {blake3}"));
            }
        }
    }
    report.secs = started.elapsed().as_secs_f64();
    report.ok = problems.is_empty();
    problems.truncate(30);
    report.problems = problems;
    Ok(report)
}

/// `keys` arguments
#[derive(Args, Debug)]
pub struct KeysArgs {
    /// Materialize these keys from the original tree for a recursive copy
    #[arg(long, requires = "out")]
    pub materialize_from: Option<PathBuf>,
    /// Fresh directory for the staged files
    #[arg(long, requires = "materialize_from")]
    pub out: Option<PathBuf>,
    /// The manifest `gen` wrote
    #[arg(long)]
    pub manifest: PathBuf,
    /// The files whose staged objects to list
    #[arg(long, value_enum, default_value_t = FileSet::All)]
    pub files: FileSet,
}

/// The staged keys of the files in the set, relative to the prefix, one per line
pub fn keys(args: &KeysArgs) -> Result<String> {
    let manifest = Manifest::load(&args.manifest)?;
    let objects = manifest.objects_in(args.files)?;
    ensure!(
        !objects.is_empty(),
        "the manifest has no {:?} objects",
        args.files
    );
    for object in &objects {
        // the tools' command lines carry the keys unquoted
        if !object
            .key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'_' | b'-'))
        {
            bail!("{} is not a plain key", object.key);
        }
    }
    if let (Some(root), Some(out)) = (&args.materialize_from, &args.out) {
        use std::fs::File;
        use std::io::{Read, Seek, SeekFrom};
        fresh_dir(out)?;
        for (path, file) in manifest.files_in(args.files) {
            let source = root.join(path);
            ensure!(
                source.metadata()?.len() == file.size,
                "size changed for {path}"
            );
            for (key, offset, size) in
                crate::tree::objects_of(path, file.size, manifest.split_bytes)
            {
                let dest = out.join(key);
                std::fs::create_dir_all(dest.parent().expect("staged directory"))?;
                if size == file.size {
                    std::fs::hard_link(&source, dest)?;
                } else {
                    let mut input = File::open(&source)?;
                    input.seek(SeekFrom::Start(offset))?;
                    let mut output = File::create_new(dest)?;
                    ensure!(
                        std::io::copy(&mut input.take(size), &mut output)? == size,
                        "short stage read"
                    );
                }
            }
        }
    }
    Ok(objects
        .iter()
        .map(|object| format!("{}\n", object.key))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tree::ExpectedFile;

    fn manifest() -> Manifest {
        let object = |key: &str, file: &str, size, blake3: &str, whole: Option<(&str, u64)>| {
            ExpectedObject {
                key: key.to_string(),
                file: file.to_string(),
                size,
                blake3: blake3.to_string(),
                crc64nvme: String::new(),
                crc32c: None,
                whole_blake3: whole.map(|(hash, _)| hash.to_string()),
                whole_parts: whole.map(|(_, parts)| parts),
            }
        };
        let file = |path: &str, size, large| ExpectedFile {
            path: path.to_string(),
            size,
            crc64nvme: String::new(),
            crc32c: None,
            large,
        };
        Manifest {
            seed: 1,
            split_bytes: 4,
            files: vec![file("big", 6, true), file("small", 3, false)],
            total_bytes: 9,
            objects: vec![
                // out of order, so the join must sort its parts
                object("big.part-0001", "big", 2, "p1", Some(("whole", 2))),
                object("big.part-0000", "big", 4, "p0", Some(("whole", 2))),
                object("small", "small", 3, "s", None),
            ],
        }
    }

    #[test]
    fn layouts_expect_objects_or_joined_files() {
        let manifest = manifest();
        let objects = expected_files(&manifest, FileSet::All, Layout::Objects).unwrap();
        assert_eq!(
            objects.keys().collect::<Vec<_>>(),
            ["big.part-0000", "big.part-0001", "small"]
        );
        assert_eq!(objects["big.part-0001"], (2, "p1".to_string()));
        let files = expected_files(&manifest, FileSet::All, Layout::Files).unwrap();
        assert_eq!(files.len(), 2);
        // a joined file is checked against its whole BLAKE3 at its whole size
        assert_eq!(files["big"], (6, "whole".to_string()));
        assert_eq!(files["small"], (3, "s".to_string()));
        let large = expected_files(&manifest, FileSet::Large, Layout::Files).unwrap();
        assert_eq!(large.keys().collect::<Vec<_>>(), ["big"]);
    }

    #[test]
    fn joins_list_parts_in_order_and_need_all_of_them() {
        let manifest = manifest();
        let objects = manifest.objects_in(FileSet::All).unwrap();
        let joins = joins_of(&objects, Digest::None).unwrap();
        assert_eq!(joins.len(), 1);
        assert_eq!(joins[0].rel_path.as_str(), "big");
        let parts: Vec<&str> = joins[0].parts.iter().map(SafeRelPath::as_str).collect();
        assert_eq!(parts, ["big.part-0000", "big.part-0001"]);
        assert_eq!(joins[0].verification, Verification::None);
        // a manifest that lost a part cannot be joined
        assert!(joins_of(&objects[1..], Digest::None).is_err());
    }

    #[test]
    fn check_finds_missing_extra_resized_and_corrupt_files() {
        let manifest = manifest();
        let work = tempfile::tempdir().unwrap();
        let path = work.path().join("manifest.json");
        std::fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        let dir = work.path().join("out");
        std::fs::create_dir(&dir).unwrap();
        let hash = |bytes: &[u8]| blake3::hash(bytes).to_hex().to_string();
        let mut manifest = manifest;
        manifest.objects[2].blake3 = hash(b"abc");
        std::fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        std::fs::write(dir.join("small"), b"abc").unwrap();
        std::fs::write(dir.join("big.part-0000"), b"abcd").unwrap();
        let args = |blake3| CheckArgs {
            manifest: path.clone(),
            dir: dir.clone(),
            files: FileSet::All,
            layout: Layout::Objects,
            blake3,
            sample_every: 40,
            out: None,
        };
        let report = check(&args(Hashing::All)).unwrap();
        // big.part-0001 is missing, and part 0000's hash is not "p0"
        assert_eq!(
            (report.missing, report.extra, report.size_mismatches),
            (1, 0, 0)
        );
        assert_eq!((report.hashed, report.blake3_ok), (2, 1));
        assert!(!report.ok);

        // a leftover working file is extra, and a resized file is not hashed
        std::fs::write(dir.join("big.part-0001"), b"abc").unwrap();
        std::fs::write(dir.join("small.blob-beam.part"), b"").unwrap();
        let report = check(&args(Hashing::None)).unwrap();
        assert_eq!(
            (report.missing, report.extra, report.size_mismatches),
            (0, 1, 1)
        );
        assert_eq!(report.hashed, 0);

        // the right bytes everywhere pass
        std::fs::remove_file(dir.join("small.blob-beam.part")).unwrap();
        std::fs::write(dir.join("big.part-0001"), b"ef").unwrap();
        manifest.objects[0].blake3 = hash(b"ef");
        manifest.objects[1].blake3 = hash(b"abcd");
        std::fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        let report = check(&args(Hashing::All)).unwrap();
        assert!(report.ok, "{:?}", report.problems);
        assert_eq!((report.found, report.found_bytes), (3, 9));
    }

    #[test]
    fn sync_takes_no_digest_or_subset() {
        let args = |mode, files, blake3| DownloadArgs {
            manifest: PathBuf::new(),
            remote: RemoteArgs {
                gcs_transport: None,
                bucket: "b".to_string(),
                region: "us-east-1".to_string(),
                endpoint: None,
                prefix: "p/".to_string(),
            },
            files,
            mode,
            blake3,
            dest: Some(PathBuf::new()),
            sink: SinkKind::File,
            retain_bytes: false,
            label: "l".to_string(),
            connections: 1,
            concurrency: None,
            chunk_size: ByteSize(1),
            min_parallel_size: ByteSize(1),
            file_concurrency: 1,
            small_streams: 1,
            write_mode: WriteMode::Direct,
            write_buffer: ByteSize(2 << 20),
            out: PathBuf::new(),
            sample_ms: 1,
        };
        assert_eq!(
            Shape::of(&args(Mode::Sync, FileSet::All, false)).unwrap(),
            Shape::Sync
        );
        assert!(Shape::of(&args(Mode::Sync, FileSet::All, true)).is_err());
        assert!(Shape::of(&args(Mode::Sync, FileSet::Large, false)).is_err());
        assert_eq!(
            Shape::of(&args(Mode::Stage, FileSet::Large, true)).unwrap(),
            Shape::Stage(FileSet::Large, Digest::Blake3)
        );

        // a memory run names no directory and joins no parts
        let get = args(Mode::Get, FileSet::All, true);
        let shape = Shape::of(&get).unwrap();
        assert_eq!(
            Output::of(&get, shape).unwrap(),
            Output::Files(PathBuf::new())
        );
        let memory = |mut args: DownloadArgs, dest| {
            args.sink = SinkKind::Memory;
            args.dest = dest;
            args
        };
        let get = memory(args(Mode::Get, FileSet::All, true), None);
        assert_eq!(Output::of(&get, shape).unwrap(), Output::Memory);
        let named = memory(args(Mode::Get, FileSet::All, true), Some(PathBuf::new()));
        assert!(Output::of(&named, shape).is_err());
        let stage = memory(args(Mode::Stage, FileSet::All, true), None);
        assert!(Output::of(&stage, Shape::of(&stage).unwrap()).is_err());

        // --sink bytes validates dest, stage, and --retain-bytes
        let mut bytes_run = args(Mode::Get, FileSet::All, true);
        bytes_run.sink = SinkKind::Bytes;
        bytes_run.dest = None;
        assert_eq!(
            Output::of(&bytes_run, shape).unwrap(),
            Output::Bytes { retain_all: false }
        );
        bytes_run.retain_bytes = true;
        assert_eq!(
            Output::of(&bytes_run, shape).unwrap(),
            Output::Bytes { retain_all: true }
        );
        let mut bad_retain = args(Mode::Get, FileSet::All, true);
        bad_retain.retain_bytes = true;
        assert!(Output::of(&bad_retain, shape).is_err());
        let mut bad_stage = args(Mode::Stage, FileSet::All, true);
        bad_stage.sink = SinkKind::Bytes;
        bad_stage.dest = None;
        assert!(Output::of(&bad_stage, Shape::of(&bad_stage).unwrap()).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn to_bytes_loads_verifies_and_tracks_retention() {
        use blob_beam::source::RemoteObject;
        use blob_beam::types::RedactedUrl;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let payloads: Vec<Vec<u8>> = vec![
            (0..90_000usize).map(|i| (i * 17 % 251) as u8).collect(),
            (0..140_000usize).map(|i| (i * 31 % 251) as u8).collect(),
        ];
        let served = Arc::new(payloads.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let served = served.clone();
                tokio::spawn(async move {
                    let mut req = Vec::new();
                    let mut buf = [0u8; 4096];
                    while !req.ends_with(b"\r\n\r\n") {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => req.extend_from_slice(&buf[..n]),
                        }
                    }
                    let line = String::from_utf8_lossy(&req);
                    let first = line.lines().next().unwrap_or("");
                    let mut parts = first.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("");
                    let idx: usize = path.trim_start_matches('/').parse().unwrap_or(0);
                    let body = &served[idx];
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\netag: \"v1\"\r\naccept-ranges: bytes\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    if method != "HEAD" {
                        let _ = sock.write_all(body).await;
                    }
                });
            }
        });

        let make_plan = |corrupt: bool| {
            let files = payloads
                .iter()
                .enumerate()
                .map(|(i, body)| {
                    let mut digest = Blake3Hex::digest(body);
                    if corrupt && i == 0 {
                        digest = Blake3Hex::digest(b"wrong");
                    }
                    BulkFile {
                        object: RemoteObject::plain(
                            RedactedUrl::parse(&format!("http://{addr}/{i}")).unwrap(),
                        ),
                        rel_path: format!("obj-{i}.bin").parse().unwrap(),
                        verification: Verification::Digest(ExpectedDigest::Blake3(digest)),
                        size: Some(body.len() as u64),
                    }
                })
                .collect();
            BulkPlan {
                files,
                joins: Vec::new(),
            }
        };

        let cfg = FetchConfig {
            min_parallel_size: 1 << 20,
            ..FetchConfig::default()
        };
        let fetcher = Fetcher::new(cfg, blob_beam::engine::silent()).unwrap();
        let options = BulkOptions {
            file_concurrency: NonZeroUsize::new(2).unwrap(),
            small_streams: NonZeroUsize::new(2).unwrap(),
            ..BulkOptions::default()
        };
        let total: u64 = payloads.iter().map(|b| b.len() as u64).sum();

        // per-object mode verifies and drops each object
        let per_obj = to_bytes(&fetcher, make_plan(false), options, false)
            .await
            .unwrap();
        assert_eq!(per_obj.sources, 2);
        assert_eq!(per_obj.bytes, total);
        assert_eq!(per_obj.verified, 2);
        let load = per_obj.bytes_load.unwrap();
        assert_eq!(load.retention, "per-object");
        assert_eq!(load.retained_objects, 0);
        assert_eq!(load.retained_bytes, 0);
        assert!(load.peak_live_bytes >= payloads[1].len() as u64);
        assert_eq!(load.object_residence_secs.count, 2);

        // all-objects mode retains every assembled Bytes until all finish
        let all_obj = to_bytes(&fetcher, make_plan(false), options, true)
            .await
            .unwrap();
        assert_eq!(all_obj.verified, 2);
        let load = all_obj.bytes_load.unwrap();
        assert_eq!(load.retention, "all-objects");
        assert_eq!(load.retained_objects, 2);
        assert_eq!(load.retained_bytes, total);
        assert_eq!(load.peak_live_bytes, total);
        assert_eq!(load.object_residence_secs.count, 2);

        // corrupt manifest digest fails closed
        let err = to_bytes(&fetcher, make_plan(true), options, false)
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("assembled BytesSink BLAKE3 mismatch"),
            "{err:#}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn to_bytes_excludes_queued_objects_from_peak_and_residence() {
        use blob_beam::source::RemoteObject;
        use blob_beam::types::RedactedUrl;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let obj_len = 256 * 1024usize;
        let payload = Arc::new(vec![0x5a_u8; obj_len]);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let served_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let served_count_srv = served_count.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let payload = payload.clone();
                let served_count = served_count_srv.clone();
                tokio::spawn(async move {
                    let mut req = Vec::new();
                    let mut buf = [0u8; 4096];
                    while !req.ends_with(b"\r\n\r\n") {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => req.extend_from_slice(&buf[..n]),
                        }
                    }
                    let req_idx = served_count.fetch_add(1, Ordering::Relaxed);
                    // delay response headers slightly so the prior object finishes dropping before
                    // the queued object calls prepare(), and hold the first object's body open so
                    // the second object spends ~150 ms queued waiting for the single connection
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\netag: \"v1\"\r\naccept-ranges: bytes\r\nconnection: close\r\n\r\n",
                        payload.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    if req_idx == 0 {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    let _ = sock.write_all(&payload).await;
                });
            }
        });

        let files = (0..2)
            .map(|i| BulkFile {
                object: RemoteObject::plain(
                    RedactedUrl::parse(&format!("http://{addr}/{i}")).unwrap(),
                ),
                rel_path: format!("q-{i}.bin").parse().unwrap(),
                verification: Verification::None,
                size: Some(obj_len as u64),
            })
            .collect();
        let plan = BulkPlan {
            files,
            joins: Vec::new(),
        };

        // 1 transport connection with 2 concurrent small streams forces the second object to queue
        // behind the first for ~150 ms before its BytesSink::prepare allocates a buffer
        let transport = blob_beam::Transport::new(blob_beam::TransportConfig {
            connections: NonZeroUsize::new(1).unwrap(),
            ..blob_beam::TransportConfig::default()
        })
        .unwrap();
        let cfg = FetchConfig {
            concurrency: NonZeroUsize::new(1).unwrap(),
            min_parallel_size: 1 << 20,
            ..FetchConfig::default()
        };
        let fetcher = Fetcher::with_transport(transport, cfg, blob_beam::engine::silent());
        let options = BulkOptions {
            file_concurrency: NonZeroUsize::new(2).unwrap(),
            small_streams: NonZeroUsize::new(2).unwrap(),
            ..BulkOptions::default()
        };

        let ran = to_bytes(&fetcher, plan, options, false).await.unwrap();
        let load = ran.bytes_load.unwrap();
        assert_eq!(
            load.peak_live_bytes, obj_len as u64,
            "queued object must not be counted in peak_live_bytes before prepare()"
        );
        assert_eq!(load.object_residence_secs.count, 2);
        assert!(
            load.object_residence_secs.max >= 0.12,
            "first object should stay resident while its body streams: {:?}",
            load.object_residence_secs
        );
        assert!(
            load.object_residence_secs.min < 0.08,
            "queued second object residence must exclude its ~150ms connection wait: {:?}",
            load.object_residence_secs
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn to_bytes_preserves_residence_across_retry() {
        use blob_beam::source::RemoteObject;
        use blob_beam::types::RedactedUrl;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let obj_len = 64 * 1024usize;
        let payload = Arc::new(
            (0..obj_len)
                .map(|i| (i * 29 % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts_srv = attempts.clone();
        let payload_srv = payload.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let payload = payload_srv.clone();
                let attempts = attempts_srv.clone();
                tokio::spawn(async move {
                    let mut req = Vec::new();
                    let mut buf = [0u8; 4096];
                    while !req.ends_with(b"\r\n\r\n") {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => req.extend_from_slice(&buf[..n]),
                        }
                    }
                    let attempt = attempts.fetch_add(1, Ordering::Relaxed);
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\netag: \"v1\"\r\naccept-ranges: bytes\r\nconnection: close\r\n\r\n",
                        payload.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    if attempt == 0 {
                        // send a partial body, hold open so the allocated buffer stays resident,
                        // then close early to force a whole-body retry of the same length
                        let _ = sock.write_all(&payload[..16 * 1024]).await;
                        tokio::time::sleep(Duration::from_millis(140)).await;
                    } else {
                        let _ = sock.write_all(&payload).await;
                    }
                });
            }
        });

        let digest = Blake3Hex::digest(&payload);
        let plan = BulkPlan {
            files: vec![BulkFile {
                object: RemoteObject::plain(
                    RedactedUrl::parse(&format!("http://{addr}/0")).unwrap(),
                ),
                rel_path: "retry.bin".parse().unwrap(),
                verification: Verification::Digest(ExpectedDigest::Blake3(digest)),
                size: Some(obj_len as u64),
            }],
            joins: Vec::new(),
        };
        let cfg = FetchConfig {
            min_parallel_size: 1 << 20,
            ..FetchConfig::default()
        };
        let fetcher = Fetcher::new(cfg, blob_beam::engine::silent()).unwrap();
        let options = BulkOptions::default();

        let ran = to_bytes(&fetcher, plan, options, false).await.unwrap();
        assert!(ran.retries >= 1, "expected at least one retry");
        assert_eq!(ran.verified, 1);
        let load = ran.bytes_load.unwrap();
        assert_eq!(load.peak_live_bytes, obj_len as u64);
        assert!(
            load.object_residence_secs.min >= 0.14,
            "residence must include the failed attempt and retry wait while buffer stayed allocated: {:?}",
            load.object_residence_secs
        );
    }

    #[test]
    fn residence_stats_averages_even_median() {
        let even = ResidenceStats::of(&[1.0, 3.0]);
        assert_eq!(even.median, 2.0);
        let odd = ResidenceStats::of(&[1.0, 3.0, 10.0]);
        assert_eq!(odd.median, 3.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn to_bytes_parallel_ranges_across_stripe_boundary() {
        use blob_beam::source::RemoteObject;
        use blob_beam::types::RedactedUrl;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        // 5 MiB + 17 bytes crosses BytesSink's 4 MiB stripe boundary and splits into 6 1 MiB ranges
        let obj_len = (5 << 20) + 17usize;
        let payload = Arc::new(
            (0..obj_len)
                .map(|i| ((i.wrapping_mul(37) ^ (i >> 9)) & 0xff) as u8)
                .collect::<Vec<_>>(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let range_requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let range_requests_srv = range_requests.clone();
        let payload_srv = payload.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let payload = payload_srv.clone();
                let range_requests = range_requests_srv.clone();
                tokio::spawn(async move {
                    let mut req = Vec::new();
                    let mut buf = [0u8; 4096];
                    while !req.ends_with(b"\r\n\r\n") {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => req.extend_from_slice(&buf[..n]),
                        }
                    }
                    let text = String::from_utf8_lossy(&req);
                    let method = text
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().next())
                        .unwrap_or("");
                    let range = text.lines().find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        if k.eq_ignore_ascii_case("range") {
                            let spec = v.trim().strip_prefix("bytes=")?;
                            let (a, b) = spec.split_once('-')?;
                            Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?))
                        } else {
                            None
                        }
                    });
                    let total = payload.len();
                    if let Some((start, end)) = range {
                        let end = end.min(total - 1);
                        let slice = &payload[start..=end];
                        range_requests.fetch_add(1, Ordering::Relaxed);
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\ncontent-length: {}\r\ncontent-range: bytes {start}-{end}/{total}\r\netag: \"v1\"\r\naccept-ranges: bytes\r\nconnection: close\r\n\r\n",
                            slice.len()
                        );
                        let _ = sock.write_all(hdr.as_bytes()).await;
                        if method != "HEAD" {
                            let _ = sock.write_all(slice).await;
                        }
                    } else {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {total}\r\netag: \"v1\"\r\naccept-ranges: bytes\r\nconnection: close\r\n\r\n"
                        );
                        let _ = sock.write_all(hdr.as_bytes()).await;
                        if method != "HEAD" {
                            let _ = sock.write_all(&payload).await;
                        }
                    }
                });
            }
        });

        let digest = Blake3Hex::digest(&payload);
        let make_plan = |wrong_digest: bool| BulkPlan {
            files: vec![BulkFile {
                object: RemoteObject::plain(
                    RedactedUrl::parse(&format!("http://{addr}/large.bin")).unwrap(),
                ),
                rel_path: "large.bin".parse().unwrap(),
                verification: Verification::Digest(ExpectedDigest::Blake3(if wrong_digest {
                    Blake3Hex::digest(b"wrong")
                } else {
                    digest
                })),
                size: Some(obj_len as u64),
            }],
            joins: Vec::new(),
        };

        let cfg = FetchConfig {
            concurrency: NonZeroUsize::new(4).unwrap(),
            chunk_size: NonZeroU64::new(1 << 20).unwrap(),
            min_parallel_size: 1 << 20,
            ..FetchConfig::default()
        };
        let fetcher = Fetcher::new(cfg, blob_beam::engine::silent()).unwrap();
        let options = BulkOptions::default();

        // per-object mode across parallel 206 ranges + 4 MiB stripe boundary
        let per_obj = to_bytes(&fetcher, make_plan(false), options, false)
            .await
            .unwrap();
        assert_eq!(per_obj.bytes, obj_len as u64);
        assert_eq!(per_obj.verified, 1);
        assert!(
            range_requests.load(Ordering::Relaxed) >= 6,
            "expected multiple 206 range requests"
        );
        let load = per_obj.bytes_load.unwrap();
        assert_eq!(load.retention, "per-object");
        assert_eq!(load.retained_objects, 0);
        assert_eq!(load.peak_live_bytes, obj_len as u64);

        // retain-all mode across parallel 206 ranges
        let all_obj = to_bytes(&fetcher, make_plan(false), options, true)
            .await
            .unwrap();
        assert_eq!(all_obj.verified, 1);
        let load = all_obj.bytes_load.unwrap();
        assert_eq!(load.retention, "all-objects");
        assert_eq!(load.retained_objects, 1);
        assert_eq!(load.retained_bytes, obj_len as u64);
        assert_eq!(load.peak_live_bytes, obj_len as u64);

        // wrong digest on parallel ranged object fails closed
        let err = to_bytes(&fetcher, make_plan(true), options, false)
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("assembled BytesSink BLAKE3 mismatch"),
            "{err:#}"
        );
    }
}

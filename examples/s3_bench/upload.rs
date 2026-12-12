//! `upload`: one directory in the staged layout through one `Uploader::upload_plan`
//!
//! A file over `--split-bytes` becomes `<name>.part-NNNN` objects of that size, each with its
//! own `blake3` (hash-ahead, `ContentDigest::Metadata`), the file's `whole-blake3`
//! (`WholeFileDigestMode::Metadata`) and `whole-parts` (static metadata); any other file is one
//! object with `blake3`. With `--digests none` there is no BLAKE3 at all (no hash-ahead, no
//! `blake3` or `whole-blake3`): S3's full-object CRC-64/NVME is the only integrity check, which
//! measures the transfer alone. With `--digests report` every object's BLAKE3 and each split
//! file's whole BLAKE3 are hashed from the part buffers as they are sent
//! (`ContentDigest::Report`, `WholeFileDigestMode::Report`: one read of the file, no hash-ahead,
//! no metadata) and written to the result for `verify` to check

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use blob_beam::types::ByteSize;
use blob_beam::upload::{
    BulkUploadOptions, BulkUploadReport, CleanupRef, ContentDigest, LocalRange, ObjectMetadata,
    PartSize, ReadMode, SinglePutMax, StateDir, UploadBudget, UploadConfig, UploadEvent, UploadJob,
    UploadMethod, UploadOutcome, UploadPlan, UploadSource, Uploader, WholeFileDigest,
    WholeFileDigestMode, walk_tree,
};
use clap::{Args, ValueEnum};
use eyre::{Result, bail, ensure, eyre};
use serde::{Deserialize, Serialize};

use crate::evidence::{Evidence, Flow};
use crate::remote::{Remote, RemoteArgs, Versions, fingerprint};
use crate::stats::StreamStats;
use crate::tree::MAX_SPLIT_OBJECTS;

/// Which digests a run attaches
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Digests {
    /// `blake3` on every object, `whole-blake3` on split parts (the staged layout)
    #[default]
    Blake3,
    /// No BLAKE3; S3's CRC-64/NVME only
    None,
    /// BLAKE3 hashed from the part buffers in the same pass as the upload and returned in the
    /// upload's report, not stored in S3; S3's CRC-64/NVME as with `none`
    Report,
}

/// The BLAKE3 hashes a `--digests report` upload returned, keyed relative to its prefix
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct ReportedBlake3 {
    /// Each object's own BLAKE3, by key
    pub objects: BTreeMap<String, String>,
    /// Each split file's whole BLAKE3, by path
    pub whole_files: BTreeMap<String, String>,
}

/// How multipart parts are read
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum Reads {
    /// Around the page cache where the file system allows it (blob-beam's default)
    #[default]
    Direct,
    /// Through the page cache, to compare against direct reads on the same machine
    Buffered,
}

/// `upload` arguments
#[derive(Args, Debug)]
pub struct UploadArgs {
    /// The tree to upload
    #[arg(long)]
    pub dir: PathBuf,
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Target size for staged gRPC writes (5 GiB keeps the probe on one stream)
    #[arg(long, requires = "gcs_transport")]
    pub gcs_shard_size: Option<ByteSize>,
    /// Name of this run in the results
    #[arg(long)]
    pub label: String,
    /// Requests in flight (the transport's connection budget)
    #[arg(long, default_value_t = 48)]
    pub connections: usize,
    /// Multipart part size
    #[arg(long, default_value = "64MiB")]
    pub part_size: ByteSize,
    /// Memory for part buffers
    #[arg(long, default_value = "6GiB")]
    pub memory: ByteSize,
    /// Files up to this size go as one PUT
    #[arg(long, default_value = "64MiB")]
    pub single_put_max: ByteSize,
    /// The staged layout's split threshold and split object size
    #[arg(long, default_value = "24GiB")]
    pub split_bytes: ByteSize,
    /// Concurrent single PUTs in the small lane
    #[arg(long, default_value_t = 64)]
    pub small_streams: usize,
    /// Multipart uploads open at once
    #[arg(long, default_value_t = 16)]
    pub max_open_uploads: usize,
    /// Digests to attach
    #[arg(long, value_enum, default_value_t = Digests::Blake3)]
    pub digests: Digests,
    /// Bytes hashed ahead of the upload queue for metadata digests (0 with `--digests none`)
    #[arg(long, default_value = "4GiB")]
    pub hash_ahead: ByteSize,
    /// Leave read bytes in the page cache instead of dropping each buffered upload's range with
    /// `posix_fadvise(DONTNEED)` when it ends, to measure what the drop costs; direct reads
    /// never fill the cache, so this changes only buffered ones
    #[arg(long)]
    pub keep_page_cache: bool,
    /// How multipart parts are read
    #[arg(long, value_enum, default_value_t = Reads::Direct)]
    pub read_mode: Reads,
    /// Where multipart journals go
    #[arg(long)]
    pub state_dir: PathBuf,
    /// Where the JSON result goes
    #[arg(long)]
    pub out: PathBuf,
    /// Counter sampling period in milliseconds
    #[arg(long, default_value_t = 250)]
    pub sample_ms: u64,
}

/// The settings a run used
#[derive(Debug, Serialize)]
pub struct Settings {
    #[serde(skip_serializing_if = "Option::is_none")]
    gcs_shard_size: Option<u64>,
    connections: usize,
    part_size: u64,
    memory: u64,
    single_put_max: u64,
    split_bytes: u64,
    small_streams: usize,
    max_open_uploads: usize,
    hash_ahead: u64,
    digests: Digests,
    checksum: String,
    read_mode: ReadMode,
    drop_page_cache: bool,
    max_retries: u32,
}

/// One counter sample: milliseconds since start, active `UploadPart`s, active `PutObject`s,
/// bytes confirmed, bytes buffered
type Sample = (u64, usize, usize, u64, u64);

/// What one run did
#[derive(Debug, Serialize)]
pub struct UploadResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    gcs: Option<Evidence>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    method_bytes: BTreeMap<&'static str, u64>,
    label: String,
    tool: &'static str,
    version: &'static str,
    settings: Settings,
    prefix: String,
    files: usize,
    objects: usize,
    total_bytes: u64,
    wall_secs: f64,
    gb_per_sec: f64,
    gib_per_sec: f64,
    objects_per_sec: f64,
    peak_active_parts: usize,
    peak_active_puts: usize,
    peak_buffered_bytes: u64,
    /// Objects whose report gives direct reads (around the page cache); the others were read
    /// through it. An upload that a rerun only confirmed with `HeadObject` read nothing but
    /// still counts by the mode it was given, which the job's fresh prefixes never produce
    direct_objects: usize,
    /// Request retries the reports count
    retries: u64,
    /// Retry events seen
    retry_events: u64,
    /// Retry events for `503` or `SlowDown`
    slowdown_503: u64,
    /// `UploadPart` plus `PutObject` requests on the wire, every sample
    active_streams: StreamStats,
    /// `[ms, active parts, active puts, bytes confirmed, bytes buffered]`
    timeline: Vec<Sample>,
    /// What a `--digests report` run hashed
    reported_blake3: Option<ReportedBlake3>,
}

/// A plan with, for each job, its key relative to the prefix, and for each whole-file group,
/// its file's path
struct StagedPlan {
    plan: UploadPlan,
    files: usize,
    keys: Vec<String>,
    whole_files: Vec<String>,
}

/// Builds the staged-format plan for `dir`
fn plan(args: &UploadArgs, remote: &Remote) -> Result<StagedPlan> {
    let split = args.split_bytes.0;
    ensure!(split > 0, "--split-bytes must be positive");
    let prefix = remote.prefix.prefix();
    let digest = match args.digests {
        Digests::Blake3 => ContentDigest::metadata("blake3")?,
        Digests::None => ContentDigest::None,
        Digests::Report => ContentDigest::Report,
    };
    let files = walk_tree(&args.dir)?;
    let mut plan = UploadPlan::default();
    let mut keys = Vec::new();
    let mut whole_files = Vec::new();
    for file in &files {
        let size = std::fs::metadata(&file.path)?.len();
        let base = format!("{}{}", prefix, file.rel_path);
        if size <= split {
            keys.push(file.rel_path.to_string());
            plan.jobs.push(UploadJob {
                source: UploadSource::deferred(&file.path)?,
                target: remote.target(&base)?,
                metadata: ObjectMetadata::new(),
                digest: digest.clone(),
            });
            continue;
        }
        let count = size.div_ceil(split);
        if count > MAX_SPLIT_OBJECTS {
            bail!("{} would need {count} split objects", file.path.display());
        }
        let mut metadata = ObjectMetadata::new();
        metadata.insert("whole-parts", &count.to_string())?;
        let mut jobs = Vec::new();
        for index in 0..count {
            let offset = index * split;
            let range = LocalRange {
                offset,
                len: split.min(size - offset),
            };
            jobs.push(plan.jobs.len());
            keys.push(format!("{}.part-{index:04}", file.rel_path));
            plan.jobs.push(UploadJob {
                source: UploadSource::deferred_range(&file.path, range)?,
                target: remote.target(&format!("{base}.part-{index:04}"))?,
                metadata: metadata.clone(),
                digest: digest.clone(),
            });
        }
        let mode = match args.digests {
            Digests::Blake3 => Some(WholeFileDigestMode::metadata("whole-blake3")?),
            Digests::None => None,
            Digests::Report => Some(WholeFileDigestMode::Report),
        };
        if let Some(mode) = mode {
            whole_files.push(file.rel_path.to_string());
            plan.whole_files.push(WholeFileDigest { jobs, mode });
        }
    }
    Ok(StagedPlan {
        plan,
        files: files.len(),
        keys,
        whole_files,
    })
}

/// The BLAKE3 hashes a report-digest upload returned, by key and by split file; every object
/// and group must have one
fn reported(staged: &StagedPlan, report: &BulkUploadReport) -> Result<ReportedBlake3> {
    ensure!(
        report.objects.len() == staged.keys.len()
            && report.whole_files.len() == staged.whole_files.len(),
        "the report has {} objects and {} whole files for a plan of {} and {}",
        report.objects.len(),
        report.whole_files.len(),
        staged.keys.len(),
        staged.whole_files.len()
    );
    let mut reported = ReportedBlake3::default();
    for (key, object) in staged.keys.iter().zip(&report.objects) {
        let hash = object
            .blake3
            .ok_or_else(|| eyre!("{key}: the report has no BLAKE3"))?;
        reported.objects.insert(key.clone(), hash.to_string());
    }
    for (path, whole) in staged.whole_files.iter().zip(&report.whole_files) {
        let hash = whole
            .blake3
            .ok_or_else(|| eyre!("{path}: the report has no whole-file BLAKE3"))?;
        reported.whole_files.insert(path.clone(), hash.to_string());
    }
    Ok(reported)
}

fn unsettled<'a>(
    objects: impl Iterator<Item = (&'a UploadOutcome, Option<&'a CleanupRef>)>,
) -> String {
    // preserve the failure category without printing service errors or journal names
    let (mut unknown, mut conflicts, mut pending) = (0, 0, 0);
    for (outcome, cleanup) in objects {
        match outcome {
            UploadOutcome::Unknown { .. } => unknown += 1,
            UploadOutcome::Conflict => conflicts += 1,
            _ => {}
        }
        pending += usize::from(cleanup.is_some());
    }
    format!(
        "unsettled upload (unknown={unknown}, conflicts={conflicts}, pending_cleanup={pending})"
    )
}

/// Runs the upload and writes its result
pub async fn upload(args: &UploadArgs) -> Result<UploadResult> {
    let remote = args.remote.connect(args.connections).await?;
    let staged = plan(args, &remote)?;
    let (plan, files) = (&staged.plan, staged.files);
    let total_bytes: u64 = plan.jobs.iter().map(|job| job.source.len()).sum();
    // only metadata digests hash ahead of the upload; report digests hash the part buffers
    let hash_ahead = match args.digests {
        Digests::Blake3 => args.hash_ahead.0,
        Digests::None | Digests::Report => 0,
    };
    let mut config = UploadConfig {
        budget: UploadBudget::new(args.memory.0, PartSize::new(args.part_size.0)?)?,
        single_put_max: SinglePutMax::new(args.single_put_max.0)?,
        read_mode: match args.read_mode {
            Reads::Direct => ReadMode::Direct,
            Reads::Buffered => ReadMode::Buffered,
        },
        drop_page_cache: !args.keep_page_cache,
        ..UploadConfig::new(StateDir::new(&args.state_dir)?)
    };
    if let Some(size) = args.gcs_shard_size {
        config.gcs_shard_size = PartSize::new(size.0)?;
    }
    let settings = Settings {
        gcs_shard_size: args
            .remote
            .gcs_transport
            .map(|_| config.gcs_shard_size.get()),
        connections: args.connections,
        part_size: args.part_size.0,
        memory: args.memory.0,
        single_put_max: args.single_put_max.0,
        split_bytes: args.split_bytes.0,
        small_streams: args.small_streams,
        max_open_uploads: args.max_open_uploads,
        hash_ahead,
        digests: args.digests,
        checksum: match config.checksum {
            Some(mode) => format!("{mode:?}"),
            None => "provider default".to_string(),
        },
        read_mode: config.read_mode,
        drop_page_cache: config.drop_page_cache,
        max_retries: config.retry.max_retries,
    };
    let retry_events = Arc::new(AtomicU64::new(0));
    let slowdowns = Arc::new(AtomicU64::new(0));
    let events = {
        let (retry_events, slowdowns) = (retry_events.clone(), slowdowns.clone());
        Arc::new(move |event: &UploadEvent| {
            if let UploadEvent::Retrying { reason, .. } = event {
                retry_events.fetch_add(1, Ordering::Relaxed);
                // the reason names the object, whose key may hold "503"
                if reason.contains("returned 503") || reason.contains("SlowDown") {
                    slowdowns.fetch_add(1, Ordering::Relaxed);
                }
            }
            if !matches!(event, UploadEvent::Progress { .. }) {
                eprintln!("upload: {event}");
            }
        })
    };
    let uploader = Uploader::with_transport(remote.transport, config, events);
    let options = BulkUploadOptions {
        max_open_uploads: args.max_open_uploads.try_into()?,
        small_streams: args.small_streams.try_into()?,
        hash_ahead_bytes: hash_ahead,
        progress_interval: None,
    };

    let started = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let uploader = uploader.clone();
        let stop = stop.clone();
        let period = Duration::from_millis(args.sample_ms.max(10));
        let label = args.label.clone();
        tokio::spawn(async move {
            let mut samples: Vec<Sample> = Vec::new();
            let mut tick = tokio::time::interval(period);
            let mut last_beat = (Instant::now(), 0u64);
            while !stop.load(Ordering::Relaxed) {
                tick.tick().await;
                let c = uploader.counters();
                samples.push((
                    started.elapsed().as_millis() as u64,
                    c.active_parts,
                    c.active_puts,
                    c.bytes_confirmed,
                    c.buffered_bytes,
                ));
                if last_beat.0.elapsed() >= Duration::from_secs(5) {
                    let rate = (c.bytes_confirmed - last_beat.1) as f64
                        / 1e9
                        / last_beat.0.elapsed().as_secs_f64();
                    eprintln!(
                        "upload {label}: {:.0}s {:.1} GiB confirmed, {rate:.2} GB/s, {} parts + {} puts active, {:.1} GiB buffered",
                        started.elapsed().as_secs_f64(),
                        c.bytes_confirmed as f64 / (1u64 << 30) as f64,
                        c.active_parts,
                        c.active_puts,
                        c.buffered_bytes as f64 / (1u64 << 30) as f64,
                    );
                    last_beat = (Instant::now(), c.bytes_confirmed);
                }
            }
            samples
        })
    };
    let outcome = uploader.upload_plan(plan, options).await;
    let wall_secs = started.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    // a tick that raced the end of the upload would add an idle sample after it
    let end_ms = (wall_secs * 1000.0) as u64;
    let mut timeline: Vec<Sample> = sampler
        .await?
        .into_iter()
        .filter(|sample| sample.0 <= end_ms)
        .collect();
    let report = outcome?;
    if report.has_unsettled() {
        let detail = unsettled(
            report
                .objects
                .iter()
                .map(|o| (&o.outcome, o.cleanup_pending.as_ref())),
        );
        bail!("{}: {detail}", args.label);
    }
    let reported_blake3 = match args.digests {
        Digests::Report => Some(reported(&staged, &report)?),
        Digests::Blake3 | Digests::None => None,
    };
    let counters = uploader.counters();
    let active: Vec<usize> = timeline.iter().map(|s| s.1 + s.2).collect();
    let objects = report.objects.len();
    let mut method_bytes = BTreeMap::new();
    let gcs = if let Some(mode) = args.remote.gcs_transport {
        ensure!(
            objects == plan.jobs.len() && counters.bytes_confirmed == total_bytes,
            "partial GCS upload"
        );
        let mut versions = Versions::new();
        for ((key, job), o) in staged.keys.iter().zip(&plan.jobs).zip(&report.objects) {
            let UploadOutcome::GcsUploaded { receipt, .. } = o.outcome else {
                bail!("unconfirmed GCS object")
            };
            ensure!(
                receipt.size() == job.source.len()
                    && o.parts_resumed == 0
                    && o.cleanup_pending.is_none(),
                "incomplete or resumed GCS transfer"
            );
            ensure!(
                versions
                    .insert(
                        key.clone(),
                        (receipt.generation(), receipt.size(), receipt.crc32c())
                    )
                    .is_none(),
                "duplicate key"
            );
            let method = match o.method {
                UploadMethod::Single => "single",
                UploadMethod::Resumable { .. } => "resumable",
                UploadMethod::Sharded { .. } => "sharded",
                UploadMethod::Multipart { .. } => "multipart",
                UploadMethod::Composed { .. } => "composed",
            };
            *method_bytes.entry(method).or_default() += receipt.size();
        }
        timeline.push((end_ms, 0, 0, counters.bytes_confirmed, 0));
        let generations = fingerprint(&args.remote.bucket, &args.remote.prefix, &versions)?;
        Some(Evidence::capture(
            mode,
            Flow::Upload,
            uploader.transport().gcs_routes(),
            generations,
            total_bytes,
            counters.bytes_sent,
        )?)
    } else {
        None
    };
    let result = UploadResult {
        gcs,
        method_bytes,
        label: args.label.clone(),
        tool: "blob-beam",
        version: env!("CARGO_PKG_VERSION"),
        settings,
        prefix: args.remote.prefix.clone(),
        files,
        objects,
        total_bytes,
        wall_secs,
        gb_per_sec: total_bytes as f64 / 1e9 / wall_secs,
        gib_per_sec: total_bytes as f64 / (1u64 << 30) as f64 / wall_secs,
        objects_per_sec: objects as f64 / wall_secs,
        peak_active_parts: report.peak_active_parts,
        peak_active_puts: report.peak_active_puts,
        peak_buffered_bytes: counters.peak_buffered_bytes,
        direct_objects: report
            .objects
            .iter()
            .filter(|object| object.read_mode == Some(ReadMode::Direct))
            .count(),
        retries: report.objects.iter().map(|o| o.retries).sum(),
        retry_events: retry_events.load(Ordering::Relaxed),
        slowdown_503: slowdowns.load(Ordering::Relaxed),
        active_streams: StreamStats::of(&active),
        timeline,
        reported_blake3,
    };
    std::fs::write(&args.out, serde_json::to_vec(&result)?)?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_uploads_report_counts_without_private_details() {
        let unknown = UploadOutcome::Unknown {
            reason: "private".into(),
        };
        let pending = CleanupRef::GcsJournal("private".into());
        let details = unsettled(
            [
                (&unknown, None),
                (&unknown, Some(&pending)),
                (&UploadOutcome::Conflict, None),
            ]
            .into_iter(),
        );
        assert_eq!(
            details,
            "unsettled upload (unknown=2, conflicts=1, pending_cleanup=1)"
        );
    }
}

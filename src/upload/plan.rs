//! Bulk upload plans, split-range whole-file digest groups, directory walking for `put-tree`,
//! and up-front plan validation

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use eyre::{Result, WrapErr, bail, eyre};
use serde::Serialize;

use crate::source::S3Endpoint;
use crate::types::Blake3Hex;
use crate::upload::digest::PartTree;
use crate::upload::growing::{GrowingJob, PreparedGrowing};
use crate::upload::journal::endpoint_label;
use crate::upload::limits::{MAX_PARTS, format_bytes};
use crate::upload::metadata::MetadataName;
use crate::upload::{PlanTerms, PreparedUpload, UploadJob, UploadOutcome, UploadReport, Uploader};

const GIB: u64 = 1 << 30;

/// Default maximum multipart uploads open at once in a bulk plan
pub const DEFAULT_MAX_OPEN_UPLOADS: usize = 16;

/// Default small-lane concurrency (concurrent single-PUT uploads)
pub const DEFAULT_SMALL_STREAMS: usize = 64;

/// Default hash-ahead byte budget for [`crate::upload::ContentDigest::Metadata`] and
/// [`WholeFileDigestMode::Metadata`]
pub const DEFAULT_HASH_AHEAD_BYTES: u64 = 4 * GIB;

/// Length of a lowercase hex-encoded BLAKE3 digest in user metadata
pub(crate) const BLAKE3_HEX_LEN: usize = 64;

/// How a [`WholeFileDigest`] group computes and delivers the whole-file BLAKE3 of split-range
/// objects covering one local file
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WholeFileDigestMode {
    /// Hash every part buffer at its file-relative offset during upload (zero extra disk reads)
    /// and return the whole-file BLAKE3 in [`BulkUploadReport::whole_files`]
    ///
    /// Requires power-of-two part sizes (uniform across every multipart range in the group) and
    /// every range offset in the group to be a multiple of that part size; refused at prepare
    /// otherwise
    Report,
    /// Hash the whole file in the plan's hash-ahead stage (parallel positional chunk reads,
    /// sharing them with each range's own BLAKE3) before any range in
    /// the group starts uploading, attach the 64-hex BLAKE3 as `x-amz-meta-<key>` on every
    /// object in the group, and also return it in [`BulkUploadReport::whole_files`]
    Metadata {
        /// The user-metadata name (without `x-amz-meta-`), for example `whole-blake3`
        key: MetadataName,
    },
}

impl WholeFileDigestMode {
    /// Convenience constructor for [`WholeFileDigestMode::Metadata`] from a metadata name
    pub fn metadata(key: &str) -> Result<Self> {
        Ok(Self::Metadata {
            key: MetadataName::new(key)?,
        })
    }
}

/// A group of jobs in an [`UploadPlan`] whose ranges cover one local file contiguously from
/// byte 0 to EOF in order (for example, 24 GiB split objects `<name>.part-0000`, `-0001`, …)
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WholeFileDigest {
    /// Indices into [`UploadPlan::jobs`], in ascending file-offset order
    pub jobs: Vec<usize>,
    /// Single-pass report or pre-upload metadata attachment
    pub mode: WholeFileDigestMode,
}

/// A set of objects to upload together under one global scheduler
#[derive(Clone, Debug, Default)]
pub struct UploadPlan {
    /// Objects to upload from closed files; targets must be distinct
    pub jobs: Vec<UploadJob>,
    /// Optional groups of split-range jobs covering one local file whose whole-file BLAKE3 is
    /// computed
    pub whole_files: Vec<WholeFileDigest>,
    /// Files still being written, each a multipart session of the large lane ordered by its
    /// [`GrowingJob::expected_len`]; while one waits for bytes it holds one of the
    /// [`BulkUploadOptions::max_open_uploads`] slots but no buffer or connection, so the other
    /// sessions keep going. Their reports follow those of [`UploadPlan::jobs`]
    pub growing: Vec<GrowingJob>,
}

/// Settings for one [`Uploader::upload_plan`] run
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BulkUploadOptions {
    /// Most multipart uploads open at once (default 16)
    pub max_open_uploads: NonZeroUsize,
    /// Concurrent single-PUT uploads in the small lane (default 64)
    pub small_streams: NonZeroUsize,
    /// Byte budget for hashing upcoming [`crate::upload::ContentDigest::Metadata`] and
    /// [`WholeFileDigestMode::Metadata`] work ahead of the upload queue (default 4 GiB): the
    /// next unit starts hashing once at most this many hashed bytes are still waiting to
    /// upload, so up to this plus one unit wait at once; `0` hashes one unit at a time on
    /// demand
    pub hash_ahead_bytes: u64,
    /// When set, emit [`crate::upload::UploadEvent::Progress`] at this cadence while the plan
    /// runs
    pub progress_interval: Option<Duration>,
}

impl Default for BulkUploadOptions {
    fn default() -> Self {
        Self {
            max_open_uploads: NonZeroUsize::new(DEFAULT_MAX_OPEN_UPLOADS).expect("non-zero"),
            small_streams: NonZeroUsize::new(DEFAULT_SMALL_STREAMS).expect("non-zero"),
            hash_ahead_bytes: DEFAULT_HASH_AHEAD_BYTES,
            progress_interval: None,
        }
    }
}

/// The whole-file BLAKE3 for one [`WholeFileDigest`] group in an [`UploadPlan`]
#[derive(Clone, Debug, Serialize)]
pub struct WholeFileDigestReport {
    /// The local file path
    pub source: PathBuf,
    /// The whole file's size in bytes
    pub size: u64,
    /// Indices into [`BulkUploadReport::objects`] (matching the plan's job order)
    pub jobs: Vec<usize>,
    /// The whole-file BLAKE3, when every object in the group
    /// [holds the source](UploadOutcome::holds_source): uploaded, or skipped because the store
    /// already held it
    pub blake3: Option<Blake3Hex>,
}

/// What one [`Uploader::upload_plan`] run did
#[derive(Clone, Debug, Serialize)]
pub struct BulkUploadReport {
    /// One report per object in the plan, in plan order: [`UploadPlan::jobs`], then
    /// [`UploadPlan::growing`]
    pub objects: Vec<UploadReport>,
    /// Whole-file BLAKE3 reports for each [`WholeFileDigest`] group, in group order
    pub whole_files: Vec<WholeFileDigestReport>,
    /// Wall time for the whole plan
    pub elapsed_secs: f64,
    /// Objects left out of the plan before uploading (for example by `put-tree --skip-existing
    /// size`); objects the upload itself skipped are [`UploadOutcome::Skipped`] in
    /// [`BulkUploadReport::objects`] (see [`BulkUploadReport::already_stored`])
    pub skipped: usize,
    /// Peak concurrent `UploadPart` requests observed on the wire during this run
    pub peak_active_parts: usize,
    /// Peak concurrent `PutObject` requests observed on the wire during this run
    pub peak_active_puts: usize,
}

impl BulkUploadReport {
    /// Sum of every object's source size in bytes
    pub fn total_bytes(&self) -> u64 {
        self.objects.iter().map(|object| object.size).sum()
    }

    /// Sum of body bytes handed to connections across every object, retries included
    pub fn sent_bytes(&self) -> u64 {
        self.objects.iter().map(|object| object.sent_bytes).sum()
    }

    /// Sum of body bytes acknowledged by the store across every object
    pub fn confirmed_bytes(&self) -> u64 {
        self.objects
            .iter()
            .map(|object| object.confirmed_bytes)
            .sum()
    }

    /// Megabytes per second over [`BulkUploadReport::total_bytes`]
    pub fn mb_per_sec(&self) -> f64 {
        if self.elapsed_secs > 0.0 {
            self.total_bytes() as f64 / 1e6 / self.elapsed_secs
        } else {
            0.0
        }
    }

    /// Whether any object lacks confirmation or has local work pending
    pub fn has_unsettled(&self) -> bool {
        self.objects
            .iter()
            .any(|object| !object.outcome.holds_source() || object.cleanup_pending.is_some())
    }

    /// Objects [`crate::upload::Overwrite::IfChecksumDiffers`] found already stored
    /// ([`UploadOutcome::Skipped`]), which are in [`BulkUploadReport::objects`]; unlike
    /// [`BulkUploadReport::skipped`], which counts objects left out of the plan
    pub fn already_stored(&self) -> usize {
        self.objects
            .iter()
            .filter(|object| {
                matches!(
                    object.outcome,
                    UploadOutcome::Skipped { .. } | UploadOutcome::GcsSkipped { .. }
                )
            })
            .count()
    }
}

#[derive(Clone, Debug)]
pub(crate) enum PreparedWholeFileMode {
    Report { tree: PartTree },
    Metadata { key: MetadataName },
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedWholeFile {
    pub(crate) source: PathBuf,
    pub(crate) file_size: u64,
    pub(crate) jobs: Vec<usize>,
    pub(crate) mode: PreparedWholeFileMode,
}

/// An [`UploadPlan`] validated up front by [`Uploader::prepare_plan`]: every object is
/// feasible, no two objects target the same key, and every [`WholeFileDigest`] group is
/// contiguous and aligned
#[derive(Clone, Debug)]
pub struct PreparedUploadPlan {
    pub(crate) jobs: Vec<PreparedUpload>,
    pub(crate) growing: Vec<PreparedGrowing>,
    pub(crate) whole_files: Vec<PreparedWholeFile>,
    /// For each job index, the index of its [`PreparedWholeFile`] group, if any
    pub(crate) job_whole_file: Vec<Option<usize>>,
}

impl PreparedUploadPlan {
    /// The prepared jobs, in the original plan order
    pub fn jobs(&self) -> &[PreparedUpload] {
        &self.jobs
    }

    /// The prepared growing files, in the original plan order
    pub fn growing(&self) -> &[PreparedGrowing] {
        &self.growing
    }
}

/// Treats S3 targets aimed at `https://storage.googleapis.com` as the same logical store as
/// native `gs://` targets so mixed plans cannot write one object twice under different URL forms
fn logical_endpoint(endpoint: &S3Endpoint) -> String {
    if let Some(url) = &endpoint.endpoint_url
        && url.scheme() == "https"
        && url.port().is_none()
        && url.path().trim_end_matches('/').is_empty()
        && url.host_str().is_some_and(|host| {
            host.trim_end_matches('.')
                .eq_ignore_ascii_case("storage.googleapis.com")
        })
    {
        return "gs".to_owned();
    }
    endpoint_label(endpoint)
}

/// Validates every job, target uniqueness, and whole-file group before any byte is sent
pub(crate) fn prepare_plan(uploader: &Uploader, plan: &UploadPlan) -> Result<PreparedUploadPlan> {
    let config = uploader.config();
    if config.checkpoint_interval.is_zero() {
        bail!("the journal checkpoint interval must be positive");
    }

    // refuse colliding targets up front
    let targets = plan
        .jobs
        .iter()
        .map(|job| &job.target)
        .chain(plan.growing.iter().map(|job| &job.target));
    let count = plan.jobs.len() + plan.growing.len();
    let mut seen_logical: HashSet<(String, String, String)> = HashSet::with_capacity(count);
    let mut seen_urls: HashSet<String> = HashSet::with_capacity(count);
    for (index, target) in targets.enumerate() {
        let (logical, url) = match target {
            super::UploadTarget::S3(t, _) => (
                (
                    logical_endpoint(&t.endpoint),
                    t.bucket.to_string(),
                    t.key.to_string(),
                ),
                t.url(),
            ),
            super::UploadTarget::Gcs(t, _) => (
                (
                    "gs".to_owned(),
                    t.identity().bucket.to_string(),
                    t.identity().object.to_string(),
                ),
                super::gcs::object_url(t),
            ),
        };
        let url = url
            .wrap_err_with(|| format!("plan object {index} ({target})"))?
            .expose()
            .to_string();
        if !seen_logical.insert(logical) || !seen_urls.insert(url) {
            bail!("upload plan targets {target} more than once");
        }
    }

    // validate whole-file groups and collect any forced power-of-two part sizes
    let mut job_whole_file: Vec<Option<usize>> = vec![None; plan.jobs.len()];
    let mut forced_part_size: HashMap<usize, u64> = HashMap::new();
    let mut hashed_ahead: HashSet<usize> = HashSet::new();
    let mut whole_files = Vec::with_capacity(plan.whole_files.len());
    for (group_index, group) in plan.whole_files.iter().enumerate() {
        if group.jobs.is_empty() {
            bail!("whole-file digest group {group_index} has no jobs");
        }
        let mut group_seen = HashSet::with_capacity(group.jobs.len());
        for &job_idx in &group.jobs {
            if job_idx >= plan.jobs.len() {
                bail!(
                    "whole-file digest group {group_index} names job {job_idx}, but the plan has {} jobs",
                    plan.jobs.len()
                );
            }
            if !group_seen.insert(job_idx) {
                bail!("whole-file digest group {group_index} lists job {job_idx} twice");
            }
            if job_whole_file[job_idx].is_some() {
                bail!("job {job_idx} belongs to more than one whole-file digest group");
            }
            job_whole_file[job_idx] = Some(group_index);
        }
        let first = &plan.jobs[group.jobs[0]].source;
        let canonical = first.canonical_path();
        let identity = first.identity();
        let file_size = identity.size;
        let mut cursor = 0u64;
        for (pos, &job_idx) in group.jobs.iter().enumerate() {
            let src = &plan.jobs[job_idx].source;
            if src.canonical_path() != canonical || src.identity() != identity {
                bail!(
                    "whole-file digest group {group_index} mixes different files ({} and {})",
                    first.path().display(),
                    src.path().display()
                );
            }
            if src.offset() != cursor {
                bail!(
                    "whole-file digest group {group_index} for {} is not contiguous at range {pos}: expected offset {cursor}, got {}",
                    first.path().display(),
                    src.offset()
                );
            }
            if src.is_empty() && group.jobs.len() > 1 {
                bail!(
                    "whole-file digest group {group_index} for {} has an empty range at index {pos}",
                    first.path().display()
                );
            }
            cursor = cursor
                .checked_add(src.len())
                .ok_or_else(|| eyre!("whole-file digest group {group_index} length overflow"))?;
        }
        if cursor != file_size {
            bail!(
                "whole-file digest group {group_index} for {} covers {cursor} bytes, not the whole {file_size}-byte file",
                first.path().display()
            );
        }

        let mode = match &group.mode {
            WholeFileDigestMode::Report => {
                let part_size = group_report_part_size(uploader, plan, group_index, &group.jobs)?;
                for &job_idx in &group.jobs {
                    let offset = plan.jobs[job_idx].source.offset();
                    if !offset.is_multiple_of(part_size) {
                        bail!(
                            "whole-file BLAKE3 report for {} needs range offsets to be multiples of the {} part size, but job {job_idx} starts at offset {offset}",
                            first.path().display(),
                            format_bytes(part_size)
                        );
                    }
                    forced_part_size.insert(job_idx, part_size);
                }
                let tree = PartTree::new(file_size, part_size)?;
                PreparedWholeFileMode::Report { tree }
            }
            WholeFileDigestMode::Metadata { key } => {
                for &job_idx in &group.jobs {
                    hashed_ahead.insert(job_idx);
                    let job = &plan.jobs[job_idx];
                    let mut extra: Vec<(&MetadataName, usize)> = vec![(key, BLAKE3_HEX_LEN)];
                    if let Some(obj_key) = job.digest.metadata_key() {
                        extra.push((obj_key, BLAKE3_HEX_LEN));
                    }
                    job.metadata.check_additional(&extra).wrap_err_with(|| {
                        format!(
                            "whole-file digest metadata on job {job_idx} ({})",
                            job.target
                        )
                    })?;
                }
                PreparedWholeFileMode::Metadata { key: key.clone() }
            }
        };
        whole_files.push(PreparedWholeFile {
            source: first.path().to_path_buf(),
            file_size,
            jobs: group.jobs.clone(),
            mode,
        });
    }

    let mut prepared_jobs = Vec::with_capacity(plan.jobs.len());
    for (index, job) in plan.jobs.iter().enumerate() {
        job.source.check_unchanged().wrap_err_with(|| {
            format!(
                "preparing plan job {index} ({} to {})",
                job.source.path().display(),
                job.target
            )
        })?;
        let terms = PlanTerms {
            part_size: forced_part_size.get(&index).copied(),
            hashed_ahead: hashed_ahead.contains(&index),
        };
        let prepared = uploader
            .prepare_inner(job.clone(), terms)
            .wrap_err_with(|| format!("preparing plan job {index} ({})", job.target))?;
        prepared_jobs.push(prepared);
    }

    let growing = plan
        .growing
        .iter()
        .enumerate()
        .map(|(index, job)| {
            uploader
                .prepare_growing(job.clone())
                .wrap_err_with(|| format!("preparing growing file {index} ({})", job.target))
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(PreparedUploadPlan {
        jobs: prepared_jobs,
        growing,
        whole_files,
        job_whole_file,
    })
}

/// Computes the uniform power-of-two part size `S` for a [`WholeFileDigestMode::Report`] group
fn group_report_part_size(
    uploader: &Uploader,
    plan: &UploadPlan,
    group_index: usize,
    job_indices: &[usize],
) -> Result<u64> {
    let config = uploader.config();
    let mut part_size = config
        .budget
        .part_size()
        .get()
        .checked_next_power_of_two()
        .ok_or_else(|| eyre!("part size overflow rounding to power of two"))?;
    let mut any_multipart = false;
    for &job_idx in job_indices {
        let job = &plan.jobs[job_idx];
        let len = job.source.len();
        let (provider, is_multipart) = match &job.target {
            super::UploadTarget::S3(target, _) => {
                let single_max = config
                    .single_put_max
                    .get()
                    .min(target.provider.max_request());
                (
                    super::Provider::from(target.provider),
                    !(len <= single_max && uploader.pool_fits(len)),
                )
            }
            super::UploadTarget::Gcs(_, policy) => (
                super::Provider::Gcs,
                super::gcs::multipart_for_report(uploader, len, *policy),
            ),
        };
        if is_multipart {
            any_multipart = true;
            while len.div_ceil(part_size) > u64::from(MAX_PARTS) {
                part_size = part_size
                    .checked_mul(2)
                    .ok_or_else(|| eyre!("part size overflow in whole-file group {group_index}"))?;
            }
            if part_size > provider.max_request() {
                bail!(
                    "whole-file BLAKE3 report group {group_index} needs {} power-of-two parts, larger than the {} one {provider} request takes",
                    format_bytes(part_size),
                    format_bytes(provider.max_request())
                );
            }
        }
    }
    // a gRPC stream hashes larger subtrees incrementally when every range can use that grid
    let grpc_only = uploader.transport().config().gcs_transport.grpc()
        && job_indices
            .iter()
            .all(|&i| matches!(plan.jobs[i].target, super::UploadTarget::Gcs(_, _)));
    if grpc_only {
        let mut grid = job_indices
            .iter()
            .map(|&i| super::gcs::shard_grid(plan.jobs[i].source.len()))
            .max()
            .unwrap_or(part_size);
        while grid > part_size
            && job_indices
                .iter()
                .any(|&i| !plan.jobs[i].source.offset().is_multiple_of(grid))
        {
            grid /= 2;
        }
        part_size = part_size.max(grid);
    }
    if any_multipart && !uploader.pool_fits(part_size) {
        bail!(
            "whole-file BLAKE3 report group {group_index} needs {} power-of-two parts, which is more than the {} memory budget; raise the memory budget",
            format_bytes(part_size),
            format_bytes(config.budget.memory())
        );
    }
    Ok(part_size)
}

/// One regular file found by [`walk_tree`]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeFile {
    /// Absolute or root-joined path on disk
    pub path: PathBuf,
    /// `/`-separated UTF-8 path relative to the walked directory
    pub rel_path: String,
}

/// Recursively collects every regular file under `dir`, sorted by relative path
///
/// Refuses symlinks (entries under `dir`; `dir` itself may be a symlink), non-regular files
/// (sockets, FIFOs, devices), and non-UTF-8 file or directory names
pub fn walk_tree(dir: &Path) -> Result<Vec<TreeFile>> {
    let meta =
        std::fs::metadata(dir).wrap_err_with(|| format!("reading directory {}", dir.display()))?;
    if !meta.is_dir() {
        bail!("{} is not a directory", dir.display());
    }
    let mut files = Vec::new();
    walk_dir(dir, "", &mut files)?;
    files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    Ok(files)
}

fn walk_dir(dir: &Path, rel_prefix: &str, out: &mut Vec<TreeFile>) -> Result<()> {
    let entries =
        std::fs::read_dir(dir).wrap_err_with(|| format!("reading directory {}", dir.display()))?;
    for entry in entries {
        let entry = entry.wrap_err_with(|| format!("reading entry in {}", dir.display()))?;
        let name_os = entry.file_name();
        let name = name_os.to_str().ok_or_else(|| {
            eyre!(
                "non-UTF-8 filename {:?} under {}; put-tree requires valid UTF-8 names",
                name_os,
                dir.display()
            )
        })?;
        let path = entry.path();
        let file_type = entry
            .file_type()
            .wrap_err_with(|| format!("reading file type of {}", path.display()))?;
        if file_type.is_symlink() {
            bail!(
                "{} is a symlink; put-tree refuses symlinks under the source directory",
                path.display()
            );
        }
        let rel = if rel_prefix.is_empty() {
            name.to_string()
        } else {
            format!("{rel_prefix}/{name}")
        };
        if file_type.is_dir() {
            walk_dir(&path, &rel, out)?;
        } else if file_type.is_file() {
            out.push(TreeFile {
                path,
                rel_path: rel,
            });
        } else {
            bail!(
                "{} is not a regular file; put-tree uploads only regular files",
                path.display()
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    use super::*;

    #[test]
    fn walk_tree_collects_regular_files_and_refuses_symlinks_and_non_utf8() {
        let root = tempfile::tempdir().unwrap();
        let tree = root.path().join("src");
        std::fs::create_dir_all(tree.join("sub/deep")).unwrap();
        std::fs::write(tree.join("b.txt"), b"b").unwrap();
        std::fs::write(tree.join("sub/a.txt"), b"a").unwrap();
        std::fs::write(tree.join("sub/deep/c.txt"), b"c").unwrap();

        let files = walk_tree(&tree).unwrap();
        let rels: Vec<&str> = files.iter().map(|f| f.rel_path.as_str()).collect();
        assert_eq!(rels, ["b.txt", "sub/a.txt", "sub/deep/c.txt"]);

        // symlink inside tree is refused
        let link = tree.join("sub/link");
        std::os::unix::fs::symlink(tree.join("b.txt"), &link).unwrap();
        let err = walk_tree(&tree).unwrap_err();
        assert!(format!("{err:#}").contains("symlink"), "{err:#}");
        std::fs::remove_file(&link).unwrap();

        // root itself may be a symlink
        let linked_root = root.path().join("linked");
        std::os::unix::fs::symlink(&tree, &linked_root).unwrap();
        assert_eq!(walk_tree(&linked_root).unwrap().len(), 3);

        // non-UTF-8 filename is refused with a clear error (APFS rejects creating non-UTF-8
        // names with EILSEQ, so only assert when the filesystem allows them)
        let bad = tree.join(OsString::from_vec(vec![b'x', 0xff, b'y']));
        match std::fs::write(&bad, b"bad") {
            Ok(()) => {
                let err = walk_tree(&tree).unwrap_err();
                assert!(format!("{err:#}").contains("UTF-8"), "{err:#}");
            }
            Err(err) if err.raw_os_error() == Some(libc::EILSEQ) => {}
            Err(err) => panic!("unexpected error creating non-UTF-8 test file: {err}"),
        }
    }

    #[test]
    fn mixed_plan_rejects_s3_gcs_interop_and_native_gcs_same_object() {
        use crate::gcs::GcsBucketTarget;
        use crate::gcs_auth::GcsAuth;
        use crate::source::{Addressing, BearerToken, S3Auth};
        use crate::upload::{
            ContentDigest, GcsWritePolicy, ObjectMetadata, Overwrite, S3BucketTarget, StateDir,
            UploadConfig, UploadSource, UploadTarget, WritePrecondition,
        };

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.bin");
        std::fs::write(&file, b"hello").unwrap();

        let uploader = Uploader::new(
            UploadConfig::new(StateDir::new(dir.path().join("state")).unwrap()),
            crate::upload::silent(),
        )
        .unwrap();
        let s3_bucket = S3BucketTarget {
            endpoint: S3Endpoint::new(
                Some("https://storage.googleapis.com"),
                "auto",
                Addressing::Auto,
            )
            .unwrap(),
            bucket: "shared-bucket".parse().unwrap(),
            auth: S3Auth::Unsigned,
        };
        let gcs_bucket = GcsBucketTarget::new(
            "shared-bucket".parse().unwrap(),
            GcsAuth::static_token(BearerToken::parse("token").unwrap()),
        );
        let plan = UploadPlan {
            jobs: vec![
                UploadJob {
                    source: UploadSource::deferred(&file).unwrap(),
                    target: UploadTarget::s3(
                        s3_bucket.object("dir/object.bin".parse().unwrap()),
                        Overwrite::Always,
                    ),
                    metadata: ObjectMetadata::new(),
                    digest: ContentDigest::None,
                },
                UploadJob {
                    source: UploadSource::deferred(&file).unwrap(),
                    target: UploadTarget::gcs(
                        gcs_bucket.object("dir/object.bin".parse().unwrap()),
                        GcsWritePolicy::Write(WritePrecondition::Unconditional),
                    ),
                    metadata: ObjectMetadata::new(),
                    digest: ContentDigest::None,
                },
            ],
            ..UploadPlan::default()
        };
        let err = prepare_plan(&uploader, &plan).unwrap_err();
        assert!(format!("{err:#}").contains("more than once"), "{err:#}");
    }
}

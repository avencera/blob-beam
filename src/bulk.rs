//! Many-file downloads under one connection budget, plus split-file joins, shared by
//! `manifest`, `pull-stage` and `sync`

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io::{self, Read, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use eyre::{Result, WrapErr, bail, eyre};
use futures::StreamExt;
use serde::Serialize;

use crate::cache::drop_page_cache;
use crate::digest::{StreamHasher, digest_file_like};
use crate::engine::{
    DownloadJob, DownloadReport, Fetcher, PARTIAL_SUFFIX, Verification, WORKING_SUFFIXES,
    remove_if_exists, with_suffix,
};
use crate::source::RemoteObject;
use crate::types::{ExpectedDigest, SafeRelPath};
use crate::workfile::open_locked;

/// The buffer size for joining parts (large so BLAKE3 can spread each buffer over cores)
const JOIN_BUFFER: usize = 64 << 20;

/// One file of a bulk download
#[derive(Clone, Debug)]
pub struct BulkFile {
    /// Where from
    pub object: RemoteObject,
    /// Where to, under the output directory
    pub rel_path: SafeRelPath,
    /// The content check
    pub verification: Verification,
    /// The expected size, when known
    pub size: Option<u64>,
}

/// A file joined from downloaded parts, in order
#[derive(Clone, Debug)]
pub struct BulkJoin {
    /// The joined file
    pub rel_path: SafeRelPath,
    /// The parts, in order; each must be one of the plan's files
    pub parts: Vec<SafeRelPath>,
    /// The check on the joined file
    pub verification: Verification,
}

/// Everything one bulk run downloads and joins
#[derive(Clone, Debug, Default)]
pub struct BulkPlan {
    /// Files to download
    pub files: Vec<BulkFile>,
    /// Files to join afterwards
    pub joins: Vec<BulkJoin>,
}

/// Run settings
#[derive(Clone, Copy, Debug)]
pub struct BulkOptions {
    /// Files downloaded at once (their range workers share the fetcher's connection budget)
    pub file_concurrency: NonZeroUsize,
    /// Keep `.part-NNNN` files once every join that reads them has succeeded
    pub keep_parts: bool,
    /// Download even files that already look complete
    pub force: bool,
}

/// What a bulk run did
#[derive(Clone, Debug, Default, Serialize)]
pub struct BulkReport {
    /// One report per downloaded (or already present) file
    pub files: Vec<DownloadReport>,
    /// Parts not fetched because every joined file made from them was already in place
    pub skipped_parts: Vec<SafeRelPath>,
    /// Joined files and whether each was built now (`true`) or already present
    pub joined: Vec<(SafeRelPath, bool)>,
}

impl BulkReport {
    /// Bytes fetched over the network
    pub fn fetched_bytes(&self) -> u64 {
        self.files.iter().map(|report| report.fetched_bytes).sum()
    }
}

/// Checks that no two outputs collide: no duplicate paths, no path that is another's working
/// file (`.blob-beam.part`, `.blob-beam.state.json`, `.blob-beam.state.json.tmp`,
/// `.blob-beam.partial`), and no path whose directory is another path or its working file
pub fn check_layout<'a>(paths: impl IntoIterator<Item = &'a SafeRelPath>) -> Result<()> {
    let mut seen = HashSet::new();
    for path in paths {
        if !seen.insert(path.as_str()) {
            bail!("{path} is listed twice");
        }
    }
    // what each taken name is: a listed file, or the working file of one
    let mut taken: HashMap<String, String> = HashMap::new();
    for path in &seen {
        for suffix in WORKING_SUFFIXES {
            let working = format!("{path}{suffix}");
            if seen.contains(working.as_str()) {
                bail!("{working} collides with the working file of {path}");
            }
            taken.insert(working, format!("the working file of {path}"));
        }
        taken.insert(path.to_string(), "a listed file".to_string());
    }
    for path in &seen {
        let segments: Vec<&str> = path.split('/').collect();
        for depth in 1..segments.len() {
            let dir = segments[..depth].join("/");
            if let Some(what) = taken.get(&dir) {
                bail!("{dir} is both {what} and the directory of {path}");
            }
        }
    }
    Ok(())
}

/// Fails when an existing component of `rel` under `out_dir`, the file itself included, is a
/// symlink, so names from a manifest or bucket can never write outside `out_dir`; `out_dir`
/// itself may be a symlink
pub fn check_no_symlinks(out_dir: &Path, rel: &SafeRelPath) -> Result<()> {
    let mut path = out_dir.to_path_buf();
    for segment in rel.as_str().split('/') {
        path.push(segment);
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.file_type().is_symlink() => bail!(
                "{} is a symlink; blob-beam never writes through one under the output directory",
                path.display()
            ),
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err).wrap_err_with(|| format!("checking {}", path.display())),
        }
    }
    Ok(())
}

/// Downloads every file of `plan` under `out_dir`, then joins split files
///
/// Every file is attempted even when some fail; failures are then reported together (rerunning
/// resumes them). A part is not fetched again when every joined file that reads it is already
/// in place, and parts are removed (unless `keep_parts`) only once every join has succeeded
pub async fn run_bulk(
    fetcher: &Fetcher,
    plan: BulkPlan,
    out_dir: &Path,
    options: BulkOptions,
) -> Result<BulkReport> {
    check_layout(
        plan.files
            .iter()
            .map(|file| &file.rel_path)
            .chain(plan.joins.iter().map(|join| &join.rel_path)),
    )?;
    let listed: HashSet<&SafeRelPath> = plan.files.iter().map(|file| &file.rel_path).collect();
    for join in &plan.joins {
        if join.parts.is_empty() {
            bail!("{} has no parts", join.rel_path);
        }
        if let Some(missing) = join.parts.iter().find(|part| !listed.contains(part)) {
            bail!(
                "{} needs part {missing}, which is not in the file list",
                join.rel_path
            );
        }
    }
    for path in plan
        .files
        .iter()
        .map(|file| &file.rel_path)
        .chain(plan.joins.iter().map(|join| &join.rel_path))
    {
        check_no_symlinks(out_dir, path)?;
    }
    std::fs::create_dir_all(out_dir).wrap_err_with(|| format!("creating {}", out_dir.display()))?;

    let drop_cache = fetcher.config().drop_page_cache;
    let mut report = BulkReport::default();
    let mut joined_ready = HashSet::new();
    for join in &plan.joins {
        let dest = join.rel_path.join_under(out_dir);
        if !options.force
            && dest.is_file()
            && joined_file_ok(&dest, &join.verification, drop_cache).await?
        {
            joined_ready.insert(&join.rel_path);
            report.joined.push((join.rel_path.clone(), false));
        }
    }
    // a part shared by several joins is fetched while any of them still needs building
    let mut needed: HashMap<&SafeRelPath, bool> = HashMap::new();
    for join in &plan.joins {
        let ready = joined_ready.contains(&join.rel_path);
        for part in &join.parts {
            *needed.entry(part).or_default() |= !ready;
        }
    }
    let skip: BTreeSet<SafeRelPath> = needed
        .into_iter()
        .filter(|(_, needed)| !needed)
        .map(|(part, _)| part.clone())
        .collect();
    report.skipped_parts = skip.iter().cloned().collect();

    let jobs: Vec<(SafeRelPath, DownloadJob)> = plan
        .files
        .iter()
        .filter(|file| !skip.contains(&file.rel_path))
        .map(|file| {
            (
                file.rel_path.clone(),
                DownloadJob {
                    object: file.object.clone(),
                    dest: file.rel_path.join_under(out_dir),
                    verification: file.verification,
                    size: file.size,
                    force: options.force,
                },
            )
        })
        .collect();
    let total = jobs.len();
    let results: Vec<(SafeRelPath, Result<DownloadReport>)> = futures::stream::iter(jobs)
        .map(|(rel_path, job)| async move { (rel_path, fetcher.download(&job).await) })
        .buffer_unordered(options.file_concurrency.get())
        .collect()
        .await;
    let mut failures = BTreeMap::new();
    for (rel_path, result) in results {
        match result {
            Ok(file_report) => report.files.push(file_report),
            Err(err) => {
                failures.insert(rel_path, format!("{err:#}"));
            }
        }
    }
    if !failures.is_empty() {
        let list: Vec<String> = failures
            .iter()
            .map(|(path, err)| format!("  {path}: {err}"))
            .collect();
        bail!(
            "{} of {total} downloads failed; rerun to resume them:\n{}",
            failures.len(),
            list.join("\n")
        );
    }
    report.files.sort_by(|a, b| a.dest.cmp(&b.dest));

    for join in plan
        .joins
        .iter()
        .filter(|join| !joined_ready.contains(&join.rel_path))
    {
        let dest = join.rel_path.join_under(out_dir);
        let parts: Vec<PathBuf> = join
            .parts
            .iter()
            .map(|part| part.join_under(out_dir))
            .collect();
        let verification = join.verification;
        tokio::task::spawn_blocking(move || join_parts(&dest, &parts, &verification, drop_cache))
            .await?
            .wrap_err_with(|| format!("joining {}", join.rel_path))?;
        report.joined.push((join.rel_path.clone(), true));
    }
    // every join has succeeded, so no part is still needed
    if !options.keep_parts {
        for part in plan.joins.iter().flat_map(|join| &join.parts) {
            remove_if_exists(&part.join_under(out_dir))?;
        }
    }
    Ok(report)
}

async fn joined_file_ok(
    dest: &Path,
    verification: &Verification,
    drop_cache: bool,
) -> Result<bool> {
    match verification {
        Verification::None => Ok(true),
        Verification::Digest(expected) => {
            let dest = dest.to_path_buf();
            let expected = *expected;
            let actual =
                tokio::task::spawn_blocking(move || digest_file_like(&dest, &expected, drop_cache))
                    .await??;
            Ok(actual == expected)
        }
    }
}

/// Streams `parts` in order into a locked `<dest>.blob-beam.partial`, hashing in the same
/// pass, checks the digest and renames into place; the parts are left for the caller
pub fn join_parts(
    dest: &Path,
    parts: &[PathBuf],
    verification: &Verification,
    drop_cache: bool,
) -> Result<()> {
    if let Some(parent) = dest
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)
            .wrap_err_with(|| format!("creating {}", parent.display()))?;
    }
    let partial = with_suffix(dest, PARTIAL_SUFFIX);
    // held until the rename, so two joins of the same file never write one partial
    let mut out = open_locked(&partial, "download of the same file")?;
    out.set_len(0)?;
    let mut hasher = verification.digest().map(StreamHasher::like);
    let mut buffer = vec![0u8; JOIN_BUFFER];
    for part in parts {
        let mut input =
            File::open(part).wrap_err_with(|| format!("opening part {}", part.display()))?;
        loop {
            let read = match input.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => read,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    return Err(err).wrap_err_with(|| format!("reading {}", part.display()));
                }
            };
            out.write_all(&buffer[..read])?;
            if let Some(hasher) = hasher.as_mut() {
                hasher.update(&buffer[..read]);
            }
        }
        if drop_cache {
            drop_page_cache(&input, 0, 0);
        }
    }
    out.sync_data()?;
    if drop_cache {
        drop_page_cache(&out, 0, 0);
    }
    if let (Some(hasher), Some(expected)) = (hasher, verification.digest()) {
        let actual: ExpectedDigest = hasher.finish();
        if actual != *expected {
            remove_if_exists(&partial)?;
            return Err(eyre!(
                "{} does not match its {} once joined: expected {expected}, got {actual}",
                dest.display(),
                expected.algorithm()
            ));
        }
    }
    std::fs::rename(&partial, dest)
        .wrap_err_with(|| format!("moving {} into place", partial.display()))?;
    drop(out);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn paths(names: &[&str]) -> Vec<SafeRelPath> {
        names.iter().map(|name| name.parse().unwrap()).collect()
    }

    #[test]
    fn layout_rejects_collisions() {
        assert!(check_layout(&paths(&["a", "b/c", "b/d"])).is_ok());
        assert!(check_layout(&paths(&["a", "a"])).is_err());
        // plain `.part` and `.partial` names are ordinary files now
        assert!(check_layout(&paths(&["a", "a.part", "big", "big.partial"])).is_ok());
        assert!(check_layout(&paths(&["a", "a.blob-beam.part"])).is_err());
        assert!(check_layout(&paths(&["a", "a.blob-beam.state.json"])).is_err());
        assert!(check_layout(&paths(&["a", "a.blob-beam.state.json.tmp"])).is_err());
        assert!(check_layout(&paths(&["big", "big.blob-beam.partial"])).is_err());
        assert!(check_layout(&paths(&["b", "b/c"])).is_err());
        assert!(check_layout(&paths(&["x/b", "x/b/c/d"])).is_err());
        // a working file can not be the directory of another output either
        assert!(check_layout(&paths(&["a", "a.blob-beam.part/b"])).is_err());
    }

    #[test]
    fn symlinked_components_are_refused() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let out = root.path().join("out");
        std::fs::create_dir_all(out.join("real")).unwrap();
        std::os::unix::fs::symlink(outside.path(), out.join("escape")).unwrap();
        std::os::unix::fs::symlink(outside.path().join("f"), out.join("file")).unwrap();
        let rel = |text: &str| text.parse::<SafeRelPath>().unwrap();
        assert!(check_no_symlinks(&out, &rel("real/new/x")).is_ok());
        assert!(check_no_symlinks(&out, &rel("missing/x")).is_ok());
        assert!(check_no_symlinks(&out, &rel("escape/x")).is_err());
        assert!(check_no_symlinks(&out, &rel("file")).is_err());
        // the output directory itself may be a symlink
        let linked_out = root.path().join("linked");
        std::os::unix::fs::symlink(&out, &linked_out).unwrap();
        assert!(check_no_symlinks(&linked_out, &rel("real/x")).is_ok());
    }
}

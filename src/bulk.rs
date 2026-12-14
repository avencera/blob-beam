//! Many-file downloads under one connection budget, plus split-file joins, shared by
//! `manifest`, `pull-stage` and `sync`

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::fs::File;
use std::io;
use std::num::NonZeroUsize;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use eyre::{Result, WrapErr, bail, eyre};
use futures::StreamExt;
use serde::Serialize;

use crate::cache::drop_page_cache;
use crate::digest::digest_file_like;
use crate::engine::{
    DownloadJob, DownloadReport, Fetcher, JoinedJob, PARTIAL_SUFFIX, PartPaths, ProbedSource,
    Verification, WORKING_SUFFIXES, remove_if_exists, with_suffix,
};
use crate::source::RemoteObject;
use crate::transport::LaneCap;
use crate::types::{ExpectedDigest, SafeRelPath};
use crate::workfile::open_locked;

/// The buffer size for joining parts where the kernel cannot copy them itself
const JOIN_BUFFER: usize = 8 << 20;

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

/// Small files downloaded at once by default, beside the large ones
pub const DEFAULT_SMALL_STREAMS: usize = 64;

/// Run settings
#[derive(Clone, Copy, Debug)]
pub struct BulkOptions {
    /// Large files downloaded at once (their range workers share the fetcher's connection
    /// budget), largest first
    pub file_concurrency: NonZeroUsize,
    /// Small files (at or below [`crate::FetchConfig::min_parallel_size`], one request each)
    /// downloaded at once beside the large ones; while any remain, the large files leave them
    /// `min(small_streams, connections / 4)` of the connections
    pub small_streams: NonZeroUsize,
    /// Keep `.part-NNNN` files once every join that reads them has succeeded
    pub keep_parts: bool,
    /// Download even files that already look complete
    pub force: bool,
}

impl Default for BulkOptions {
    /// 4 large files and [`DEFAULT_SMALL_STREAMS`] small ones at once, parts removed once
    /// joined, complete files kept
    fn default() -> Self {
        Self {
            file_concurrency: NonZeroUsize::new(4).expect("non-zero"),
            small_streams: NonZeroUsize::new(DEFAULT_SMALL_STREAMS).expect("non-zero"),
            keep_parts: false,
            force: false,
        }
    }
}

/// What a bulk run did
#[derive(Clone, Debug, Default, Serialize)]
pub struct BulkReport {
    /// One report per downloaded (or already present) file; a file joined straight from its
    /// parts appears once, with [`DownloadReport::sources`] counting them, and its parts do not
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
///
/// Names compare without regard to case, since on a case-insensitive file system (APFS and
/// HFS+ as macOS formats them, casefolded ext4) `Data/A.bin` and `data/a.bin` are one file and
/// `Dir` is the directory of `dir/x`: a plan is refused everywhere rather than writing a
/// different tree on each host. [`SafeRelPath`] is ASCII, so ASCII case folding is exact
pub fn check_layout<'a>(paths: impl IntoIterator<Item = &'a SafeRelPath>) -> Result<()> {
    // every listed path by its case-folded name
    let mut listed: HashMap<String, &SafeRelPath> = HashMap::new();
    for path in paths {
        if let Some(earlier) = listed.insert(path.as_str().to_ascii_lowercase(), path) {
            if earlier == path {
                bail!("{path} is listed twice");
            }
            bail!(
                "{earlier} and {path} differ only in case, so they are one file on a case-insensitive file system"
            );
        }
    }
    // what each taken (case-folded) name is: a listed file, or the working file of one
    let mut taken: HashMap<String, String> = HashMap::new();
    for (folded, path) in &listed {
        for suffix in WORKING_SUFFIXES {
            let working = format!("{folded}{}", suffix.to_ascii_lowercase());
            if let Some(other) = listed.get(&working) {
                bail!("{other} collides with the working file of {path}");
            }
            taken.insert(working, format!("the working file of {path}"));
        }
        taken.insert(folded.clone(), format!("the listed file {path}"));
    }
    for (folded, path) in &listed {
        // folding keeps every byte where it was, so a folded directory's length cuts the
        // listed path at the same place
        for (end, _) in folded.match_indices('/') {
            if let Some(what) = taken.get(&folded[..end]) {
                bail!(
                    "{} is both {what} and the directory of {path}",
                    &path.as_str()[..end]
                );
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
/// in place, and parts are removed (unless `keep_parts`) only once every join has succeeded.
///
/// Files run in two lanes under the fetcher's one connection budget. Large files (and joined
/// files) start largest first, `file_concurrency` at a time; small files, at or below
/// [`crate::FetchConfig::min_parallel_size`], run `small_streams` at a time, and while any
/// remain the large lane leaves them `min(small_streams, connections / 4)` of the connections,
/// so they never queue behind large chunks. A file of unknown size is probed first to find its
/// lane, and a small file of known size is fetched with one `GET`.
///
/// A joined file whose parts are only ever read by it, none of which is on disk yet, is
/// downloaded straight into place when parts are not kept: each part's bytes land at their
/// offset of the joined file, which is checked once (from the chunk hashes, for a BLAKE3) and
/// resumes like any download. This needs the join to carry a digest, or no part to carry one.
/// Other joins copy their downloaded parts in parallel, several files at once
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
    let listed: HashMap<&SafeRelPath, &BulkFile> = plan
        .files
        .iter()
        .map(|file| (&file.rel_path, file))
        .collect();
    for join in &plan.joins {
        if join.parts.is_empty() {
            bail!("{} has no parts", join.rel_path);
        }
        if let Some(missing) = join.parts.iter().find(|part| !listed.contains_key(part)) {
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
            && (join.verification.digest().is_some()
                || join
                    .parts
                    .iter()
                    .all(|part| listed[part].object.gcs().is_none()))
            && joined_file_ok(&dest, &join.verification, drop_cache).await?
        {
            joined_ready.insert(&join.rel_path);
            report.joined.push((join.rel_path.clone(), false));
        }
    }
    // a part shared by several joins is fetched while any of them still needs building
    let mut needed: HashMap<&SafeRelPath, bool> = HashMap::new();
    let mut readers: HashMap<&SafeRelPath, usize> = HashMap::new();
    for join in &plan.joins {
        let ready = joined_ready.contains(&join.rel_path);
        for part in &join.parts {
            *needed.entry(part).or_default() |= !ready;
            *readers.entry(part).or_default() += 1;
        }
    }
    let skip: BTreeSet<SafeRelPath> = needed
        .into_iter()
        .filter(|(_, needed)| !needed)
        .map(|(part, _)| part.clone())
        .collect();
    report.skipped_parts = skip.iter().cloned().collect();

    // joins written straight into place, and the parts they take over
    let mut in_place: Vec<&BulkJoin> = Vec::new();
    let mut taken: HashSet<&SafeRelPath> = HashSet::new();
    if !options.keep_parts {
        for join in plan
            .joins
            .iter()
            .filter(|join| !joined_ready.contains(&join.rel_path))
        {
            let parts: Vec<&BulkFile> = join.parts.iter().map(|part| listed[part]).collect();
            let exclusive = join.parts.iter().all(|part| readers[part] == 1)
                && join.parts.iter().collect::<HashSet<_>>().len() == join.parts.len();
            let checked = join.verification.digest().is_some()
                || parts
                    .iter()
                    .all(|part| part.verification.digest().is_none());
            let untouched = parts.iter().all(|part| {
                let dest = part.rel_path.join_under(out_dir);
                !dest.exists() && !PartPaths::for_dest(&dest).part.exists()
            });
            if exclusive && checked && untouched {
                taken.extend(&join.parts);
                in_place.push(join);
            }
        }
    }

    let mut work: Vec<Work<'_>> = plan
        .files
        .iter()
        .filter(|file| !skip.contains(&file.rel_path) && !taken.contains(&file.rel_path))
        .map(|file| {
            let job = DownloadJob {
                object: file.object.clone(),
                dest: file.rel_path.join_under(out_dir),
                verification: file.verification,
                size: file.size,
                force: options.force,
            };
            Work::File {
                rel_path: file.rel_path.clone(),
                job,
            }
        })
        .collect();
    work.extend(in_place.iter().map(|join| Work::Joined {
        join,
        parts: join.parts.iter().map(|part| listed[part]).collect(),
        out_dir,
        force: options.force,
    }));
    let results = run_lanes(fetcher, work, options).await;
    // a join that falls back to downloading its parts returns one outcome per part
    let total = results.len();

    let mut failures = BTreeMap::new();
    let mut joined_now = HashSet::new();
    for (rel_path, result) in results {
        match result {
            Ok(Finished::File(file_report)) => report.files.push(file_report),
            Ok(Finished::Joined(file_report)) => {
                joined_now.insert(rel_path.clone());
                report.joined.push((rel_path, true));
                report.files.push(file_report);
            }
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

    // joins whose parts were downloaded as files (kept parts, shared parts, a part already on
    // disk, or a part that cannot be fetched in ranges) copy them, several files at once
    let copies: Vec<&BulkJoin> = plan
        .joins
        .iter()
        .filter(|join| {
            !joined_ready.contains(&join.rel_path) && !joined_now.contains(&join.rel_path)
        })
        .collect();
    let joined: Vec<Result<SafeRelPath>> = futures::stream::iter(copies)
        .map(|join| {
            let dest = join.rel_path.join_under(out_dir);
            let parts: Vec<PathBuf> = join
                .parts
                .iter()
                .map(|part| part.join_under(out_dir))
                .collect();
            let verification = join.verification;
            async move {
                tokio::task::spawn_blocking(move || {
                    join_parts(&dest, &parts, &verification, drop_cache)?;
                    drop_in_place_leftovers(&dest)
                })
                .await?
                .wrap_err_with(|| format!("joining {}", join.rel_path))?;
                Ok(join.rel_path.clone())
            }
        })
        .buffer_unordered(JOIN_CONCURRENCY)
        .collect()
        .await;
    for joined in joined {
        report.joined.push((joined?, true));
    }
    report.joined.sort();
    // every join has succeeded, so no part is still needed
    if !options.keep_parts {
        for part in plan.joins.iter().flat_map(|join| &join.parts) {
            remove_if_exists(&part.join_under(out_dir))?;
        }
    }
    Ok(report)
}

/// Joins copied at once; each copies its parts on [`COPY_THREADS`] threads
const JOIN_CONCURRENCY: usize = 4;
/// Parts of one join copied at once
const COPY_THREADS: usize = 8;

/// One unit of a bulk run's downloads
enum Work<'a> {
    /// One file
    File {
        rel_path: SafeRelPath,
        job: DownloadJob,
    },
    /// A joined file written straight from its parts
    Joined {
        join: &'a BulkJoin,
        parts: Vec<&'a BulkFile>,
        out_dir: &'a Path,
        force: bool,
    },
}

/// What one unit produced
enum Finished {
    File(DownloadReport),
    Joined(DownloadReport),
}

/// A unit's lane, as far as is known before it runs
enum Lane {
    Small,
    /// Large, with its size when known (joined files of unknown size come first)
    Large(Option<u64>),
    /// To be probed for its size first
    Unknown,
}

impl Work<'_> {
    fn lane(&self, small_max: u64) -> Lane {
        match self {
            // a file already in place is checked in the lane its size calls for, since a check
            // that fails downloads it there
            Self::File { job, .. } => match job.size {
                Some(size) if size <= small_max => Lane::Small,
                Some(size) => Lane::Large(Some(size)),
                None => Lane::Unknown,
            },
            // sizes past u64::MAX order as unknown; the download reports them
            Self::Joined { parts, .. } => Lane::Large(
                parts
                    .iter()
                    .try_fold(0u64, |total, part| total.checked_add(part.size?)),
            ),
        }
    }

    async fn run(self, fetcher: &Fetcher, lane: Option<&Arc<LaneCap>>) -> Vec<Outcome> {
        match self {
            Self::File { rel_path, job } => {
                let result = fetcher.download_in(&job, lane).await.map(Finished::File);
                vec![(rel_path, result)]
            }
            Self::Joined {
                join,
                parts,
                out_dir,
                force,
            } => join_in_place(fetcher, join, &parts, out_dir, force, lane).await,
        }
    }
}

type Outcome = (SafeRelPath, Result<Finished>);

/// Runs every unit in its lane and returns what each produced
async fn run_lanes(fetcher: &Fetcher, work: Vec<Work<'_>>, options: BulkOptions) -> Vec<Outcome> {
    let small_max = fetcher.config().min_parallel_size;
    let mut small = Vec::new();
    let mut large = Vec::new();
    let mut unknown = Vec::new();
    for unit in work {
        match unit.lane(small_max) {
            Lane::Small => small.push(unit),
            Lane::Large(size) => large.push((size, unit)),
            Lane::Unknown => unknown.push(unit),
        }
    }

    let connections = fetcher.transport().config().connections.get();
    let reserve = options.small_streams.get().min(connections / 4);
    let cap = LaneCap::new(connections);
    let small_work = !small.is_empty() || !unknown.is_empty();
    if small_work {
        cap.set_limit(connections - reserve);
    }

    // largest first, so the biggest file never starts last: the large lane takes the largest
    // unit queued when a slot frees, including files whose probes have finished by then
    let queue = LargeQueue::default();
    for (size, unit) in large {
        queue.push(size, unit);
    }
    let (small_tx, small_rx) = futures::channel::mpsc::unbounded::<Work<'_>>();
    for unit in small {
        let _ = small_tx.unbounded_send(unit);
    }

    // a file of unknown size is probed (one HEAD) and joins the lane its size calls for; a
    // small one then takes one GET with the size it was seen at, and a large one is probed
    // again by its download, since the probe only orders it; a probe that fails sends the
    // unit on to report the failure
    let probe = {
        let (queue, small_tx) = (&queue, small_tx);
        async move {
            futures::stream::iter(unknown)
                .map(|mut unit| async move {
                    let size = match &mut unit {
                        Work::File { job, .. } => fetcher.probe_size(&mut job.object).await,
                        Work::Joined { .. } => None,
                    };
                    (unit, size)
                })
                .buffer_unordered(options.small_streams.get())
                .for_each(|(mut unit, size)| {
                    match (&mut unit, size) {
                        (Work::File { job, .. }, Some(size)) if size <= small_max => {
                            job.size = Some(size);
                            let _ = small_tx.unbounded_send(unit);
                        }
                        _ => queue.push(size, unit),
                    }
                    futures::future::ready(())
                })
                .await;
            queue.close();
        }
    };
    let large_lane = queue
        .stream()
        .map(|unit| unit.run(fetcher, Some(&cap)))
        .buffer_unordered(options.file_concurrency.get())
        .collect::<Vec<_>>();
    let small_lane = async {
        let done = small_rx
            .map(|unit| unit.run(fetcher, None))
            .buffer_unordered(options.small_streams.get())
            .collect::<Vec<_>>()
            .await;
        // nothing small is left, so the large lane gets every connection back
        cap.set_limit(connections);
        done
    };
    let ((), large_done, small_done) = futures::join!(probe, large_lane, small_lane);
    large_done.into_iter().chain(small_done).flatten().collect()
}

/// The large lane's queue: the largest unit first (unknown sizes before all), in the order
/// queued among equals, until closed and empty
#[derive(Default)]
struct LargeQueue<'a> {
    inner: std::sync::Mutex<LargeQueueInner<'a>>,
    ready: tokio::sync::Notify,
}

#[derive(Default)]
struct LargeQueueInner<'a> {
    heap: BinaryHeap<Queued<'a>>,
    queued: usize,
    closed: bool,
}

struct Queued<'a> {
    size: u64,
    seq: usize,
    unit: Work<'a>,
}

impl Queued<'_> {
    fn key(&self) -> (u64, Reverse<usize>) {
        (self.size, Reverse(self.seq))
    }
}

impl PartialEq for Queued<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for Queued<'_> {}

impl PartialOrd for Queued<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Queued<'_> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key().cmp(&other.key())
    }
}

impl<'a> LargeQueue<'a> {
    fn push(&self, size: Option<u64>, unit: Work<'a>) {
        let mut inner = self.inner.lock().expect("queue lock");
        let seq = inner.queued;
        inner.queued += 1;
        inner.heap.push(Queued {
            size: size.unwrap_or(u64::MAX),
            seq,
            unit,
        });
        // one consumer, and a stored permit covers a push before it waits
        self.ready.notify_one();
    }

    /// No more units come
    fn close(&self) {
        self.inner.lock().expect("queue lock").closed = true;
        self.ready.notify_one();
    }

    /// The units, largest first as of each pull
    fn stream(&self) -> impl futures::Stream<Item = Work<'a>> + '_ {
        futures::stream::unfold(self, |queue| async move {
            loop {
                {
                    let mut inner = queue.inner.lock().expect("queue lock");
                    if let Some(next) = inner.heap.pop() {
                        return Some((next.unit, queue));
                    }
                    if inner.closed {
                        return None;
                    }
                }
                queue.ready.notified().await;
            }
        })
    }
}

/// Downloads a joined file straight from its parts; when a part cannot be fetched in ranges
/// safely, downloads the parts as files instead, for the copy that follows
async fn join_in_place(
    fetcher: &Fetcher,
    join: &BulkJoin,
    parts: &[&BulkFile],
    out_dir: &Path,
    force: bool,
    lane: Option<&Arc<LaneCap>>,
) -> Vec<Outcome> {
    let probed: Vec<Result<Option<ProbedSource>>> = futures::stream::iter(parts)
        .map(|part| async {
            let probed = fetcher
                .probe_part(&part.object, &join.verification, lane)
                .await?;
            if let (Some(probed), Some(expected)) = (&probed, part.size)
                && probed.meta.total() != expected
            {
                bail!(
                    "{} is {} bytes but {expected} were expected",
                    part.object.url(),
                    probed.meta.total()
                );
            }
            Ok(probed)
        })
        .buffered(PROBE_CONCURRENCY)
        .collect()
        .await;
    let probed: Result<Vec<Option<ProbedSource>>> = probed.into_iter().collect();
    match probed.map(|sources| sources.into_iter().collect::<Option<Vec<_>>>()) {
        Err(err) => vec![(join.rel_path.clone(), Err(err))],
        Ok(Some(sources)) => {
            let job = JoinedJob {
                dest: join.rel_path.join_under(out_dir),
                sources,
                verification: join.verification,
            };
            let result = fetcher
                .download_joined(job, lane)
                .await
                .map(Finished::Joined);
            vec![(join.rel_path.clone(), result)]
        }
        Ok(None) => {
            futures::stream::iter(parts)
                .map(|part| async move {
                    let job = DownloadJob {
                        object: part.object.clone(),
                        dest: part.rel_path.join_under(out_dir),
                        verification: part.verification,
                        size: part.size,
                        force,
                    };
                    let result = fetcher.download_in(&job, lane).await.map(Finished::File);
                    (part.rel_path.clone(), result)
                })
                .buffer_unordered(PART_DOWNLOADS)
                .collect()
                .await
        }
    }
}

/// Parts of one joined file probed at once
const PROBE_CONCURRENCY: usize = 8;
/// Parts of one joined file downloaded at once when they cannot be written in place
const PART_DOWNLOADS: usize = 8;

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

/// Removes what an interrupted in-place download of `dest` left beside it (its part file and
/// resume state), once `dest` was joined from kept parts instead; a run still holding that
/// part file's lock keeps both
fn drop_in_place_leftovers(dest: &Path) -> Result<()> {
    let paths = PartPaths::for_dest(dest);
    if !paths.part.exists() {
        return Ok(());
    }
    let Ok(_held) = open_locked(&paths.part, "download of the same file") else {
        return Ok(());
    };
    remove_if_exists(&paths.state)?;
    remove_if_exists(&paths.part)
}

/// Copies `parts` in order into a locked `<dest>.blob-beam.partial`, each at its offset and
/// several at once (`copy_file_range` on Linux, which clones on file systems that share
/// extents), checks the digest and renames into place; the parts are left for the caller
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
    let out = Arc::new(open_locked(&partial, "download of the same file")?);
    out.set_len(0)?;
    // parts are opened by the copy threads, so a join holds at most one descriptor per thread
    // however many parts it has
    let mut inputs = Vec::with_capacity(parts.len());
    let mut offset = 0u64;
    for part in parts {
        let len = std::fs::metadata(part)
            .wrap_err_with(|| format!("reading part {}", part.display()))?
            .len();
        inputs.push((part.as_path(), offset, len));
        offset = offset
            .checked_add(len)
            .ok_or_else(|| eyre!("the parts of {} overflow a file", dest.display()))?;
    }
    out.set_len(offset)?;
    // declared after `out` so the tmpfs reservation drops before the locked descriptor, while
    // staying alive across every scoped copy thread
    let _tmpfs_guard = crate::writer::reserve_tmpfs_file(&out, offset)
        .wrap_err_with(|| format!("reserving space for {}", partial.display()))?;
    let next = AtomicUsize::new(0);
    let copy = || -> Result<()> {
        while let Some(&(path, at, len)) = inputs.get(next.fetch_add(1, Ordering::Relaxed)) {
            let input =
                File::open(path).wrap_err_with(|| format!("opening part {}", path.display()))?;
            let now = input
                .metadata()
                .wrap_err_with(|| format!("reading part {}", path.display()))?
                .len();
            if now != len {
                bail!("part {} changed size while joining", path.display());
            }
            copy_range(&input, &out, at, len)
                .wrap_err_with(|| format!("copying {}", path.display()))?;
            if drop_cache {
                drop_page_cache(&input, 0, 0);
            }
        }
        Ok(())
    };
    let threads = COPY_THREADS.min(inputs.len());
    std::thread::scope(|scope| {
        let handles: Vec<_> = (1..threads).map(|_| scope.spawn(copy)).collect();
        let mut result = copy();
        for handle in handles {
            let joined = handle
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            result = result.and(joined);
        }
        result
    })?;
    if let Some(expected) = verification.digest() {
        // hashed before the pages go, while the copy is still in the page cache
        let actual: ExpectedDigest = digest_file_like(&partial, expected, false)?;
        if actual != *expected {
            remove_if_exists(&partial)?;
            return Err(eyre!(
                "{} does not match its {} once joined: expected {expected}, got {actual}",
                dest.display(),
                expected.algorithm()
            ));
        }
    }
    out.sync_data()?;
    if drop_cache {
        drop_page_cache(&out, 0, 0);
    }
    std::fs::rename(&partial, dest)
        .wrap_err_with(|| format!("moving {} into place", partial.display()))?;
    drop(_tmpfs_guard);
    drop(out);
    Ok(())
}

/// Copies `len` bytes of `input` from its start to `at` in `out`, failing if `input` is shorter
fn copy_range(input: &File, out: &File, at: u64, len: u64) -> io::Result<()> {
    let mut done = 0u64;
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        while done < len {
            let mut from = libc::loff_t::try_from(done).map_err(io::Error::other)?;
            let mut to = libc::loff_t::try_from(at + done).map_err(io::Error::other)?;
            let want = usize::try_from(len - done)
                .unwrap_or(usize::MAX)
                .min(1 << 30);
            // SAFETY: both descriptors are open for the call and the offsets are owned locals
            let copied = unsafe {
                libc::copy_file_range(
                    input.as_raw_fd(),
                    &mut from,
                    out.as_raw_fd(),
                    &mut to,
                    want,
                    0,
                )
            };
            match usize::try_from(copied) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(copied) => done += copied as u64,
                Err(_) => {
                    let err = io::Error::last_os_error();
                    match err.raw_os_error() {
                        Some(libc::EINTR) => {}
                        // no in-kernel copy between these files: copy the rest by hand
                        Some(libc::EXDEV | libc::ENOSYS | libc::EOPNOTSUPP | libc::EINVAL) => break,
                        _ => return Err(err),
                    }
                }
            }
        }
    }
    let mut buffer = vec![0u8; JOIN_BUFFER.min(usize::try_from(len - done).unwrap_or(JOIN_BUFFER))];
    while done < len {
        let take = usize::try_from(len - done)
            .unwrap_or(usize::MAX)
            .min(buffer.len());
        input.read_exact_at(&mut buffer[..take], done)?;
        out.write_all_at(&buffer[..take], at + done)?;
        done += take as u64;
    }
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
    fn layout_rejects_names_that_differ_only_in_case() {
        let error = |names: &[&str]| format!("{:#}", check_layout(&paths(names)).unwrap_err());
        assert!(check_layout(&paths(&["a/Foo", "a/bar", "B/foo", "README", "readme.md"])).is_ok());
        // one file on a case-insensitive file system
        assert!(error(&["a/Foo", "A/foo"]).contains("differ only in case"));
        assert!(error(&["data.BIN", "data.bin"]).contains("differ only in case"));
        // a file that is also the directory of another, in any case
        assert_eq!(
            error(&["Dir", "dir/child"]),
            "dir is both the listed file Dir and the directory of dir/child"
        );
        assert!(error(&["x/Sub", "X/sub/deep/f"]).contains("and the directory of X/sub/deep/f"));
        // a working file in another case
        assert!(error(&["a", "A.BLOB-BEAM.PART"]).contains("working file of a"));
        assert!(error(&["Big", "big.blob-beam.partial/x"]).contains("working file of Big"));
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

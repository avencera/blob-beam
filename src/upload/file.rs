//! The local bytes an upload sends: one open file, a range checked against that file's size,
//! and the file's identity, so a file changed during the upload is caught before it is
//! committed

use std::fs::{File, Metadata};
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use eyre::{Result, WrapErr, bail, eyre};
use serde::{Deserialize, Serialize};

use crate::cache::drop_page_cache;
use crate::types::Blake3Hex;

/// The largest single `pread`; big parts are read in slices so one read never pins the kernel
/// for a whole 5 GiB part
const READ_SLICE: usize = 8 << 20;

/// Chunk size for positional `pread` + rayon BLAKE3 hashing: large enough to feed every core
/// while avoiding `mmap`'s `SIGBUS` hazard if a source file is truncated mid-hash
const HASH_CHUNK: usize = 16 << 20;

/// Threshold above which [`blake3::Hasher::update_rayon`] beats single-threaded `update`
const RAYON_THRESHOLD: usize = 128 << 10;

/// A byte range of a local file as asked for, before it is checked against the file
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalRange {
    /// The first byte
    pub offset: u64,
    /// The number of bytes, possibly zero
    pub len: u64,
}

/// What identifies a file's contents without reading them: device, inode, size, and the
/// modification and status-change times in nanoseconds
///
/// Writing through any descriptor moves `mtime` and `ctime`, and `ctime` cannot be set back, so
/// a file that compares equal has not been written in between (to the timestamp resolution of
/// the filesystem)
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileIdentity {
    /// The device
    pub dev: u64,
    /// The inode
    pub ino: u64,
    /// The size in bytes
    pub size: u64,
    /// The last modification, in nanoseconds since the epoch
    pub mtime_ns: i128,
    /// The last status change, in nanoseconds since the epoch
    pub ctime_ns: i128,
}

impl FileIdentity {
    pub(crate) fn of(meta: &Metadata) -> Self {
        let ns = |secs: i64, nanos: i64| i128::from(secs) * 1_000_000_000 + i128::from(nanos);
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.len(),
            mtime_ns: ns(meta.mtime(), meta.mtime_nsec()),
            ctime_ns: ns(meta.ctime(), meta.ctime_nsec()),
        }
    }
}

/// One local regular file and the range of it to upload; every read goes through one open
/// descriptor while the upload runs, so renaming or replacing the path mid-upload cannot mix
/// two files' bytes
///
/// [`UploadSource::open`] and [`UploadSource::open_range`] keep that descriptor open from the
/// start. [`UploadSource::deferred`] and [`UploadSource::deferred_range`] record the file's
/// identity at plan time and open the descriptor only while the job is active (checking the
/// identity still matches), so a plan of thousands of files stays within `RLIMIT_NOFILE`.
///
/// Clones share the descriptor when open
#[derive(Clone, Debug)]
pub struct UploadSource {
    file: Option<Arc<File>>,
    path: PathBuf,
    canonical: PathBuf,
    whole: bool,
    offset: u64,
    len: u64,
    identity: FileIdentity,
}

impl UploadSource {
    /// Opens a whole file
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path.as_ref(), None, true)
    }

    /// Opens a file and checks that `range` lies inside it
    pub fn open_range(path: impl AsRef<Path>, range: LocalRange) -> Result<Self> {
        Self::open_inner(path.as_ref(), Some(range), true)
    }

    /// Checks a whole file's metadata now without keeping its descriptor open until the upload
    /// runs; the descriptor is opened when the upload starts and verified against the recorded
    /// [`FileIdentity`]
    pub fn deferred(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path.as_ref(), None, false)
    }

    /// Like [`UploadSource::deferred`], for a byte range of the file
    pub fn deferred_range(path: impl AsRef<Path>, range: LocalRange) -> Result<Self> {
        Self::open_inner(path.as_ref(), Some(range), false)
    }

    fn open_inner(path: &Path, range: Option<LocalRange>, keep_open: bool) -> Result<Self> {
        // always open once up front so unreadable files fail at prepare time before any byte is
        // sent; deferred sources drop the descriptor immediately to stay within RLIMIT_NOFILE
        let file = File::open(path).wrap_err_with(|| format!("opening {}", path.display()))?;
        let meta = file
            .metadata()
            .wrap_err_with(|| format!("reading the metadata of {}", path.display()))?;
        let file = keep_open.then(|| Arc::new(file));
        if !meta.is_file() {
            bail!("{} is not a regular file", path.display());
        }
        let identity = FileIdentity::of(&meta);
        let canonical = std::fs::canonicalize(path)
            .wrap_err_with(|| format!("resolving {}", path.display()))?;
        let LocalRange { offset, len } = range.unwrap_or(LocalRange {
            offset: 0,
            len: identity.size,
        });
        if offset
            .checked_add(len)
            .is_none_or(|end| end > identity.size)
        {
            bail!(
                "range of {len} bytes at offset {offset} is past the end of {} ({} bytes)",
                path.display(),
                identity.size
            );
        }
        Ok(Self {
            file,
            path: path.to_path_buf(),
            canonical,
            whole: range.is_none(),
            offset,
            len,
            identity,
        })
    }

    /// Returns a handle with an open descriptor verified against the recorded [`FileIdentity`];
    /// if this source already holds a descriptor, checks it is unchanged and clones it
    pub(crate) fn activate(&self) -> Result<Self> {
        if let Some(file) = &self.file {
            check_file_unchanged(file, &self.path, self.identity)?;
            return Ok(self.clone());
        }
        let file =
            File::open(&self.path).wrap_err_with(|| format!("opening {}", self.path.display()))?;
        check_file_unchanged(&file, &self.path, self.identity)?;
        Ok(Self {
            file: Some(Arc::new(file)),
            path: self.path.clone(),
            canonical: self.canonical.clone(),
            whole: self.whole,
            offset: self.offset,
            len: self.len,
            identity: self.identity,
        })
    }

    fn open_file(&self) -> Result<&File> {
        self.file.as_deref().ok_or_else(|| {
            eyre!(
                "source {} was not activated before reading",
                self.path.display()
            )
        })
    }

    /// The path the file was opened from
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The path with symlinks and `..` resolved when the file was opened; an upload's journal is
    /// keyed by it, so two spellings of one path resume the same upload
    pub fn canonical_path(&self) -> &Path {
        &self.canonical
    }

    /// Whether this is the whole file (opened with [`UploadSource::open`]) rather than a range
    /// of it; a whole file's journal is found again after the file changes length
    pub fn is_whole_file(&self) -> bool {
        self.whole
    }

    /// Where the range starts in the file
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// The range length, which is the object size
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether the range is empty (an empty object)
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The file's identity when it was opened
    pub fn identity(&self) -> FileIdentity {
        self.identity
    }

    /// Fails if the file's identity differs from when it was opened
    pub(crate) fn check_unchanged(&self) -> Result<()> {
        match &self.file {
            Some(file) => check_file_unchanged(file, &self.path, self.identity),
            None => {
                let meta = std::fs::metadata(&self.path).wrap_err_with(|| {
                    format!("re-reading the metadata of {}", self.path.display())
                })?;
                check_meta_unchanged(&meta, &self.path, self.identity)
            }
        }
    }

    /// Fills `buf` from `offset` within the range, blocking; a short file is an error, since it
    /// means the file shrank
    pub(crate) fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let file = self.open_file()?;
        read_file_exact_at(file, &self.path, buf, self.offset + offset)
    }

    /// Drops `[offset, offset + len)` of the range from the page cache, once it is acknowledged
    pub(crate) fn drop_cache(&self, offset: u64, len: u64) {
        if len > 0
            && let Some(file) = &self.file
        {
            drop_page_cache(file, self.offset + offset, len);
        }
    }

    /// Hashes one or more file-relative `(offset, len)` ranges of this source's open file with
    /// BLAKE3 using bounded positional reads and rayon, checking `stopped` between chunks and
    /// verifying the file did not change afterwards; returns `Ok(None)` if `stopped` fires
    pub(crate) fn blake3_file_ranges(
        &self,
        ranges: &[(u64, u64)],
        stopped: Option<&AtomicBool>,
    ) -> Result<Option<Vec<Blake3Hex>>> {
        let is_stopped = || stopped.is_some_and(|flag| flag.load(Ordering::Acquire));
        if is_stopped() {
            return Ok(None);
        }
        let active = self.activate()?;
        let file = active.open_file()?;
        let mut hashers: Vec<blake3::Hasher> =
            (0..ranges.len()).map(|_| blake3::Hasher::new()).collect();
        let bounds: Vec<(u64, u64)> = ranges
            .iter()
            .map(|&(offset, len)| (offset, offset.saturating_add(len)))
            .collect();

        // merge overlapping or adjacent non-empty ranges so whole-file + split ranges are read
        // from disk in a single sequential pass without reading gaps
        let mut intervals: Vec<(u64, u64)> = bounds
            .iter()
            .copied()
            .filter(|(start, end)| end > start)
            .collect();
        intervals.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(intervals.len());
        for (start, end) in intervals {
            if let Some(last) = merged.last_mut()
                && start <= last.1
            {
                last.1 = last.1.max(end);
            } else {
                merged.push((start, end));
            }
        }

        let max_interval = merged
            .iter()
            .map(|(start, end)| end - start)
            .max()
            .unwrap_or(0);
        if max_interval > 0 {
            let buf_len =
                usize::try_from(max_interval.min(HASH_CHUNK as u64)).expect("at most HASH_CHUNK");
            let mut buf = vec![0u8; buf_len];
            for (interval_start, interval_end) in merged {
                let mut pos = interval_start;
                while pos < interval_end {
                    if is_stopped() {
                        return Ok(None);
                    }
                    let take = usize::try_from((interval_end - pos).min(buf.len() as u64))
                        .expect("fits hash chunk buffer");
                    read_file_exact_at(file, &active.path, &mut buf[..take], pos)?;
                    let chunk_end = pos + take as u64;
                    for (hasher, &(r_start, r_end)) in hashers.iter_mut().zip(&bounds) {
                        if r_end <= pos || r_start >= chunk_end {
                            continue;
                        }
                        let ov_start = pos.max(r_start);
                        let ov_end = chunk_end.min(r_end);
                        let slice = &buf[(ov_start - pos) as usize..(ov_end - pos) as usize];
                        if slice.len() >= RAYON_THRESHOLD {
                            hasher.update_rayon(slice);
                        } else {
                            hasher.update(slice);
                        }
                    }
                    pos = chunk_end;
                }
            }
        }

        if is_stopped() {
            return Ok(None);
        }
        active.check_unchanged()?;
        let results = hashers
            .into_iter()
            .map(|hasher| Blake3Hex::from_bytes(*hasher.finalize().as_bytes()))
            .collect();
        Ok(Some(results))
    }

    /// Hashes this source's own range `[offset, offset + len)` with BLAKE3 using bounded
    /// positional reads and rayon; returns `Ok(None)` if `stopped` fires
    pub(crate) fn blake3_range(&self, stopped: Option<&AtomicBool>) -> Result<Option<Blake3Hex>> {
        Ok(self
            .blake3_file_ranges(&[(self.offset, self.len)], stopped)?
            .map(|hashes| hashes[0]))
    }
}

fn check_file_unchanged(file: &File, path: &Path, expected: FileIdentity) -> Result<()> {
    let meta = file
        .metadata()
        .wrap_err_with(|| format!("re-reading the metadata of {}", path.display()))?;
    check_meta_unchanged(&meta, path, expected)
}

fn check_meta_unchanged(meta: &Metadata, path: &Path, expected: FileIdentity) -> Result<()> {
    let now = FileIdentity::of(meta);
    if now != expected {
        bail!(
            "{} changed during the upload (size {} -> {}, mtime {} -> {}, ctime {} -> {}); nothing was committed",
            path.display(),
            expected.size,
            now.size,
            expected.mtime_ns,
            now.mtime_ns,
            expected.ctime_ns,
            now.ctime_ns
        );
    }
    Ok(())
}

pub(crate) fn read_file_exact_at(
    file: &File,
    path: &Path,
    buf: &mut [u8],
    mut at: u64,
) -> Result<()> {
    for slice in buf.chunks_mut(READ_SLICE) {
        file.read_exact_at(slice, at).map_err(|err| {
            if err.kind() == io::ErrorKind::UnexpectedEof {
                eyre!(
                    "{} shrank during the upload; nothing was committed",
                    path.display()
                )
            } else {
                eyre!("reading {}: {err}", path.display())
            }
        })?;
        at += slice.len() as u64;
    }
    Ok(())
}

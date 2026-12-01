//! The local bytes an upload sends: one open file, a range checked against that file's size,
//! and the file's identity, so a file changed during the upload is caught before it is
//! committed

use std::fs::{File, Metadata};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use eyre::{Result, WrapErr, bail, eyre};
use serde::{Deserialize, Serialize};

use crate::cache::drop_page_cache;
use crate::types::Blake3Hex;

/// The largest single `pread`; big parts are read in slices so one read never pins the kernel
/// for a whole 5 GiB part
const READ_SLICE: usize = 8 << 20;

/// Ranges smaller than this are read with `pread` instead of `mmap`, matching `blake3`'s own
/// heuristic
const MIN_MMAP_LEN: u64 = 16 << 10;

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
    fn of(meta: &Metadata) -> Self {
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
        let (file, meta) = if keep_open {
            let file = File::open(path).wrap_err_with(|| format!("opening {}", path.display()))?;
            let meta = file
                .metadata()
                .wrap_err_with(|| format!("reading the metadata of {}", path.display()))?;
            (Some(Arc::new(file)), meta)
        } else {
            let meta = std::fs::metadata(path)
                .wrap_err_with(|| format!("reading the metadata of {}", path.display()))?;
            (None, meta)
        };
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
    /// BLAKE3 (mmap + rayon, falling back to `pread`), then verifies the file did not change
    pub(crate) fn blake3_file_ranges(&self, ranges: &[(u64, u64)]) -> Result<Vec<Blake3Hex>> {
        let active = self.activate()?;
        let file = active.open_file()?;
        let mut results = Vec::with_capacity(ranges.len());
        // when multiple ranges share a file (for example, whole-file + split ranges), map the
        // spanning window once when it is large enough and fits in memory space
        let span = ranges.iter().filter(|(_, len)| *len > 0).fold(
            None,
            |acc: Option<(u64, u64)>, &(offset, len)| {
                let end = offset.saturating_add(len);
                Some(match acc {
                    Some((min_start, max_end)) => (min_start.min(offset), max_end.max(end)),
                    None => (offset, end),
                })
            },
        );
        let mapped = span.and_then(|(start, end)| {
            let span_len = end - start;
            (span_len >= MIN_MMAP_LEN)
                .then(|| MmapSlice::map(file, start, span_len))
                .flatten()
                .map(|map| (start, map))
        });
        for &(offset, len) in ranges {
            if len == 0 {
                results.push(Blake3Hex::digest(b""));
                continue;
            }
            let hash = if let Some((map_start, ref map)) = mapped {
                let rel_start = usize::try_from(offset - map_start)
                    .map_err(|_| eyre!("range offset exceeds address space"))?;
                let rel_len = usize::try_from(len)
                    .map_err(|_| eyre!("range length exceeds address space"))?;
                let mut hasher = blake3::Hasher::new();
                hasher.update_rayon(&map.as_slice()[rel_start..rel_start + rel_len]);
                Blake3Hex::from_bytes(*hasher.finalize().as_bytes())
            } else {
                hash_pread(file, &active.path, offset, len)?
            };
            results.push(hash);
        }
        drop(mapped);
        active.check_unchanged()?;
        Ok(results)
    }

    /// Hashes this source's own range `[offset, offset + len)` with BLAKE3 (mmap + rayon)
    pub(crate) fn blake3_range(&self) -> Result<Blake3Hex> {
        let hashes = self.blake3_file_ranges(&[(self.offset, self.len)])?;
        Ok(hashes[0])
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

fn read_file_exact_at(file: &File, path: &Path, buf: &mut [u8], mut at: u64) -> Result<()> {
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

fn hash_pread(file: &File, path: &Path, mut offset: u64, mut remaining: u64) -> Result<Blake3Hex> {
    let mut hasher = blake3::Hasher::new();
    let buf_len = usize::try_from(remaining.min(READ_SLICE as u64)).expect("at most READ_SLICE");
    let mut buf = vec![0u8; buf_len];
    while remaining > 0 {
        let take = usize::try_from(remaining.min(buf.len() as u64)).expect("fits buffer");
        read_file_exact_at(file, path, &mut buf[..take], offset)?;
        if take >= MIN_MMAP_LEN as usize {
            hasher.update_rayon(&buf[..take]);
        } else {
            hasher.update(&buf[..take]);
        }
        offset += take as u64;
        remaining -= take as u64;
    }
    Ok(Blake3Hex::from_bytes(*hasher.finalize().as_bytes()))
}

/// A read-only private mapping of `[offset, offset + len)` from an open file descriptor,
/// unmapped on drop
struct MmapSlice {
    ptr: *mut libc::c_void,
    map_len: usize,
    delta: usize,
    len: usize,
}

impl MmapSlice {
    fn map(file: &File, offset: u64, len: u64) -> Option<Self> {
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let page = u64::try_from(page).ok().filter(|&p| p > 0)?;
        let aligned = offset - (offset % page);
        let delta = usize::try_from(offset - aligned).ok()?;
        let len_usize = usize::try_from(len).ok()?;
        let map_len = delta.checked_add(len_usize)?;
        if map_len == 0 || map_len > isize::MAX as usize {
            return None;
        }
        let off = libc::off_t::try_from(aligned).ok()?;
        // SAFETY: read-only private mapping of a live file descriptor; the returned pointer is
        // only read as a `&[u8]` inside `blake3_file_ranges` (identical to blake3's own
        // `update_mmap_rayon`) and unmapped in `Drop`
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                map_len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                file.as_raw_fd(),
                off,
            )
        };
        if ptr == libc::MAP_FAILED {
            return None;
        }
        Some(Self {
            ptr,
            map_len,
            delta,
            len: len_usize,
        })
    }

    fn as_slice(&self) -> &[u8] {
        // SAFETY: `ptr` points to `map_len >= delta + len` readable bytes for the lifetime of `self`
        unsafe {
            let base = (self.ptr as *const u8).add(self.delta);
            std::slice::from_raw_parts(base, self.len)
        }
    }
}

impl Drop for MmapSlice {
    fn drop(&mut self) {
        // SAFETY: `ptr` and `map_len` came from a successful `libc::mmap`
        unsafe {
            libc::munmap(self.ptr, self.map_len);
        }
    }
}

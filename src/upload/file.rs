//! The local bytes an upload sends: one open file, a range checked against that file's size,
//! and the file's identity, so a file changed during the upload is caught before it is
//! committed
//!
//! # Direct reads
//!
//! A multipart upload reads its parts around the page cache when it can ([`ReadMode::Direct`]):
//! `O_DIRECT` on Linux, `F_NOCACHE` on macOS. Many workers reading parts of one large file
//! through the page cache contend on that file's page-cache lock, inserting pages and then
//! dropping them again; a direct read lands in the part buffer with neither, and without the
//! copy out of the cache. `RWF_DONTCACHE` (Linux 6.14) still inserts and removes every page
//! under that lock, so it saves only the separate drop.
//!
//! [`UploadSource::part_reads`] decides when the upload is prepared. On Linux it asks `statx`
//! for the file's direct-I/O alignment (`STATX_DIOALIGN`, Linux 6.1): a file system that
//! reports none (tmpfs, most network and FUSE file systems, an older kernel) is read buffered,
//! as is a range offset or part size that is not a multiple of the alignment. Every direct
//! read then starts on an aligned offset, and the tail of a range that ends off the alignment
//! reads up to the next multiple of it into the (larger) buffer, keeping only the range's
//! bytes; past the end of the file the read is short, and anything shorter than the range is
//! the file having shrunk, as for a buffered read.

use std::fs::{File, Metadata, OpenOptions};
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use eyre::{Result, WrapErr, bail, eyre};
use serde::{Deserialize, Serialize};

use crate::cache::drop_page_cache;
use crate::upload::digest::{ChunkedHash, HashRange, RangeDigest};
use crate::upload::pool::PoolBuffer;

/// The largest single `pread`; big parts are read in slices so one read never pins the kernel
/// for a whole 5 GiB part
const READ_SLICE: usize = 8 << 20;

/// How an upload reads its file; [`crate::upload::UploadConfig::read_mode`] asks for one, and
/// each prepared upload settles on what its file allows
///
/// Only multipart parts read directly. They read buffered instead on a file system that
/// reports no direct-I/O alignment (on Linux, `statx` `STATX_DIOALIGN`, which tmpfs, most
/// network and FUSE file systems and kernels before 6.1 lack), when the range offset or the
/// part size is off that alignment, when the file cannot be opened for direct reads, and when
/// the object was hashed ahead for a metadata digest, so the upload reads the pages the hash
/// just read. `O_DIRECT` and `F_NOCACHE` skip the page cache, so many workers reading one
/// large file neither contend on its page-cache lock nor fill the cache only to drop it
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadMode {
    /// Around the page cache: `O_DIRECT` into aligned buffers on Linux, `F_NOCACHE` on macOS
    #[default]
    Direct,
    /// Through the page cache
    Buffered,
}

/// The file-offset alignment of a direct read; a power of two no larger than [`READ_SLICE`]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DirectAlign(u64);

/// How a prepared upload reads its parts, settled when it was prepared
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartReads {
    /// Direct reads at file offsets and of lengths that are multiples of the alignment
    Direct(DirectAlign),
    Buffered,
}

impl PartReads {
    pub(crate) fn mode(self) -> ReadMode {
        match self {
            Self::Direct(_) => ReadMode::Direct,
            Self::Buffered => ReadMode::Buffered,
        }
    }
}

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

    /// How parts of `part_size` bytes of this range can be read when `wanted` asks for
    /// [`ReadMode::Direct`]: directly where the file system reports a direct-I/O alignment that
    /// the range offset, the part size and the pool's buffers all meet, and buffered otherwise
    pub(crate) fn part_reads(&self, wanted: ReadMode, part_size: u64) -> PartReads {
        if wanted == ReadMode::Buffered {
            return PartReads::Buffered;
        }
        match direct_align(&self.path) {
            Some(align)
                if self.offset.is_multiple_of(align.0) && part_size.is_multiple_of(align.0) =>
            {
                PartReads::Direct(align)
            }
            _ => PartReads::Buffered,
        }
    }

    /// Activates this source (see [`UploadSource::activate`]) to be read as `reads` says; a
    /// direct read goes through a second descriptor on the same file, checked against the
    /// recorded identity like the first, and reads fall back to the first descriptor when
    /// that second one cannot be opened
    pub(crate) fn activate_reads(&self, reads: PartReads) -> Result<ActiveFile> {
        let source = self.activate()?;
        let reads = match reads {
            PartReads::Buffered => ActiveReads::Buffered,
            PartReads::Direct(align) => match open_direct(source.open_file()?, &source.path) {
                // no /proc mounted, or a file system that refuses the flag at open: the
                // checked buffered descriptor reads the same range
                Err(_) => ActiveReads::Buffered,
                Ok(file) => {
                    check_file_unchanged(&file, &source.path, source.identity)?;
                    ActiveReads::Direct {
                        file: Arc::new(file),
                        align,
                    }
                }
            },
        };
        Ok(ActiveFile { source, reads })
    }

    /// The BLAKE3 (and the CRC-64/NVME, where asked) of each file-relative range of this
    /// source's file, hashed in parallel chunks ([`ChunkedHash::UPLOAD`]) through the
    /// descriptor checked against the recorded identity, and checked again afterwards; returns
    /// `Ok(None)` once `stopped` is set, which is checked before every chunk
    pub(crate) fn digest_file_ranges(
        &self,
        ranges: &[HashRange],
        stopped: Option<&AtomicBool>,
    ) -> Result<Option<Vec<RangeDigest>>> {
        let is_stopped = || stopped.is_some_and(|flag| flag.load(Ordering::Acquire));
        if is_stopped() {
            return Ok(None);
        }
        let active = self.activate()?;
        let file = active.open_file()?;
        let Some(hashes) = ChunkedHash::UPLOAD.hash_ranges(
            ranges,
            |buf, at| read_file_exact_at(file, &active.path, buf, at),
            is_stopped,
        )?
        else {
            return Ok(None);
        };
        if is_stopped() {
            return Ok(None);
        }
        active.check_unchanged()?;
        Ok(Some(hashes))
    }

    /// The BLAKE3 of this source's own range, and its CRC-64/NVME when `crc` asks, as
    /// [`UploadSource::digest_file_ranges`] hashes them
    pub(crate) fn digest_range(
        &self,
        crc: bool,
        stopped: Option<&AtomicBool>,
    ) -> Result<Option<RangeDigest>> {
        let range = HashRange {
            range: LocalRange {
                offset: self.offset,
                len: self.len,
            },
            crc,
        };
        Ok(self
            .digest_file_ranges(&[range], stopped)?
            .map(|digests| digests[0]))
    }
}

/// An activated source with the descriptor its parts are read through
#[derive(Clone)]
pub(crate) struct ActiveFile {
    source: UploadSource,
    reads: ActiveReads,
}

#[derive(Clone)]
enum ActiveReads {
    /// Through the source's own descriptor
    Buffered,
    /// Through a descriptor opened for direct reads
    Direct { file: Arc<File>, align: DirectAlign },
}

impl ActiveFile {
    pub(crate) fn source(&self) -> &UploadSource {
        &self.source
    }

    pub(crate) fn mode(&self) -> ReadMode {
        match self.reads {
            ActiveReads::Buffered => ReadMode::Buffered,
            ActiveReads::Direct { .. } => ReadMode::Direct,
        }
    }

    /// The buffer a read of `len` bytes needs: `len`, or for a direct read `len` rounded up to
    /// the alignment, so an unaligned tail reads whole blocks
    pub(crate) fn buffer_len(&self, len: u64) -> u64 {
        match self.reads {
            ActiveReads::Buffered => len,
            ActiveReads::Direct { align, .. } => len.next_multiple_of(align.0),
        }
    }

    /// Reads `len` bytes at `offset` within the range into `buffer`, which is
    /// [`ActiveFile::buffer_len`] long, and leaves it `len` long; blocking. A file that ends
    /// first is an error, since it means the file shrank
    pub(crate) fn read_into(&self, buffer: &mut PoolBuffer, offset: u64, len: u64) -> Result<()> {
        let path = &self.source.path;
        let at = self.source.offset + offset;
        let (file, direct) = match &self.reads {
            ActiveReads::Buffered => (self.source.open_file()?, false),
            ActiveReads::Direct { file, align } => {
                if !at.is_multiple_of(align.0) || !(buffer.len() as u64).is_multiple_of(align.0) {
                    bail!(
                        "a direct read of {} at offset {at} into {} bytes is not aligned to {}",
                        path.display(),
                        buffer.len(),
                        align.0
                    );
                }
                (file.as_ref(), true)
            }
        };
        // SAFETY: `pread_full` returns how many bytes `pread` wrote from the start of `spare`
        unsafe {
            buffer.fill(|spare| {
                pread_full(file, spare, at, direct)
                    .map_err(|err| eyre!("reading {}: {err}", path.display()))
            })?;
        }
        if (buffer.len() as u64) < len {
            bail!(
                "{} shrank during the upload; nothing was committed",
                path.display()
            );
        }
        buffer.truncate(usize::try_from(len).map_err(|_| eyre!("read too large"))?);
        Ok(())
    }

    /// Drops the whole range from the page cache when it was read buffered; a direct read
    /// never filled it
    pub(crate) fn drop_cache(&self) {
        if matches!(self.reads, ActiveReads::Buffered)
            && self.source.len > 0
            && let Some(file) = &self.source.file
        {
            drop_page_cache(file, self.source.offset, self.source.len);
        }
    }
}

/// Reads into `buf` from file offset `at` until it is full or the file ends, returning the
/// bytes read; a direct read's offset and length are aligned, and a short direct read is the
/// end of the file (the next offset would not be aligned)
fn pread_full(
    file: &File,
    buf: &mut [MaybeUninit<u8>],
    at: u64,
    direct: bool,
) -> io::Result<usize> {
    let mut done = 0;
    while done < buf.len() {
        let want = (buf.len() - done).min(READ_SLICE);
        let offset = libc::off_t::try_from(at + done as u64)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let slice = &mut buf[done..done + want];
        // SAFETY: `slice` is `want` bytes that pread may write, and `file` keeps the descriptor
        // open for the call
        let read =
            unsafe { libc::pread(file.as_raw_fd(), slice.as_mut_ptr().cast(), want, offset) };
        let Ok(read) = usize::try_from(read) else {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        };
        done += read;
        if read == 0 || (direct && read < want) {
            break;
        }
    }
    Ok(done)
}

/// The direct-I/O alignment `statx` reports for `path`, if the file allows direct reads into
/// pool buffers at all
#[cfg(target_os = "linux")]
fn direct_align(path: &Path) -> Option<DirectAlign> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    use crate::upload::pool::BUFFER_ALIGN;

    let path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stx = MaybeUninit::<libc::statx>::zeroed();
    // SAFETY: `path` is NUL-terminated and `stx` is a writable statx buffer
    let status = unsafe {
        libc::statx(
            libc::AT_FDCWD,
            path.as_ptr(),
            0,
            libc::STATX_DIOALIGN,
            stx.as_mut_ptr(),
        )
    };
    if status != 0 {
        return None;
    }
    // SAFETY: statx succeeded, and the zeroed buffer is a valid statx either way
    let stx = unsafe { stx.assume_init() };
    let memory = usize::try_from(stx.stx_dio_mem_align).ok()?;
    let offset = u64::from(stx.stx_dio_offset_align);
    let usable = stx.stx_mask & libc::STATX_DIOALIGN != 0
        && memory > 0
        && memory <= BUFFER_ALIGN
        && offset.is_power_of_two()
        && offset <= READ_SLICE as u64;
    usable.then_some(DirectAlign(offset))
}

/// `F_NOCACHE` has no alignment to meet
#[cfg(target_os = "macos")]
fn direct_align(_path: &Path) -> Option<DirectAlign> {
    Some(DirectAlign(1))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn direct_align(_path: &Path) -> Option<DirectAlign> {
    None
}

/// A second descriptor on the file `file` has open, for direct reads: `/proc/self/fd` reopens
/// that same file with `O_DIRECT` (whatever its path names now)
#[cfg(target_os = "linux")]
fn open_direct(file: &File, _path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

/// The path opened again with `F_NOCACHE` set; the caller checks it is still the same file
#[cfg(target_os = "macos")]
fn open_direct(_file: &File, path: &Path) -> io::Result<File> {
    let file = OpenOptions::new().read(true).open(path)?;
    // SAFETY: the descriptor is owned by `file`, and F_NOCACHE only sets a flag on it
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(file)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn open_direct(_file: &File, _path: &Path) -> io::Result<File> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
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

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::upload::pool::BufferPool;

    const MIB: u64 = 1 << 20;

    fn write_file(path: &Path, len: u64) -> Vec<u8> {
        let bytes: Vec<u8> = (0..len).map(|i| (i * 31 % 251) as u8).collect();
        std::fs::write(path, &bytes).unwrap();
        bytes
    }

    /// A temporary directory in the crate's own checkout rather than `TMPDIR`, which may be a
    /// tmpfs that refuses direct reads
    fn direct_dir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix(".direct-test")
            .tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .unwrap()
    }

    /// Reads `len` bytes at `offset` of `file`'s range as a part would be read
    async fn read(pool: &BufferPool, file: &ActiveFile, offset: u64, len: u64) -> Result<Vec<u8>> {
        let mut buffer = pool.acquire_capped(file.buffer_len(len), None).await?;
        file.read_into(&mut buffer, offset, len)?;
        Ok(buffer.freeze().to_vec())
    }

    #[tokio::test]
    async fn direct_reads_return_an_unaligned_tail_and_fail_once_the_file_shrinks() {
        let dir = direct_dir();
        let path = dir.path().join("a.bin");
        let len = 3 * MIB + 12_345;
        let bytes = write_file(&path, len);
        let source = UploadSource::open(&path).unwrap();
        let reads = source.part_reads(ReadMode::Direct, MIB);
        if cfg!(any(target_os = "linux", target_os = "macos")) {
            assert!(
                matches!(reads, PartReads::Direct(_)),
                "{} should take direct reads",
                dir.path().display()
            );
        }
        assert_eq!(
            source.part_reads(ReadMode::Buffered, MIB),
            PartReads::Buffered
        );
        let file = source.activate_reads(reads).unwrap();
        assert_eq!(file.mode(), reads.mode());
        let pool = BufferPool::new(8 * MIB);

        // a whole part, then the tail, which reads whole blocks into a larger buffer
        let at = |offset: u64, len: u64| &bytes[offset as usize..(offset + len) as usize];
        assert_eq!(read(&pool, &file, MIB, MIB).await.unwrap(), at(MIB, MIB));
        if cfg!(target_os = "linux") {
            assert!(file.buffer_len(12_345) > 12_345);
        }
        assert_eq!(
            read(&pool, &file, 3 * MIB, 12_345).await.unwrap(),
            at(3 * MIB, 12_345)
        );

        // once the file shrinks, the tail is an error rather than fewer bytes
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(3 * MIB + 100)
            .unwrap();
        let err = read(&pool, &file, 3 * MIB, 12_345).await.unwrap_err();
        assert!(err.to_string().contains("shrank"), "{err:#}");
    }

    #[test]
    fn a_range_off_the_alignment_reads_buffered() {
        let dir = direct_dir();
        let path = dir.path().join("a.bin");
        write_file(&path, 4 * MIB);
        let range = |offset, len| UploadSource::open_range(&path, LocalRange { offset, len });
        let aligned = range(MIB, 2 * MIB).unwrap();
        let unaligned = range(1, 2 * MIB).unwrap();
        let direct = |source: &UploadSource, part_size| {
            matches!(
                source.part_reads(ReadMode::Direct, part_size),
                PartReads::Direct(_)
            )
        };
        let linux_or_mac = cfg!(any(target_os = "linux", target_os = "macos"));
        assert_eq!(direct(&aligned, MIB), linux_or_mac);
        // F_NOCACHE has no alignment, O_DIRECT does
        let offsets_matter = cfg!(target_os = "linux");
        assert_eq!(direct(&unaligned, MIB), linux_or_mac && !offsets_matter);
        assert_eq!(direct(&aligned, MIB + 1), linux_or_mac && !offsets_matter);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn tmpfs_reads_buffered() {
        let dir = tempfile::tempdir_in("/dev/shm").expect("a tmpfs at /dev/shm");
        let path = dir.path().join("a.bin");
        write_file(&path, 2 * MIB);
        let source = UploadSource::open(&path).unwrap();
        assert_eq!(
            source.part_reads(ReadMode::Direct, MIB),
            PartReads::Buffered
        );
    }

    /// Hash throughput of the file at `BLOB_BEAM_HASH_BENCH_FILE`, whole and as a split group
    /// (the whole file plus three ranges, two hashes per byte), from disk and from page cache;
    /// run with `just bench-hash <file>`
    #[test]
    #[ignore = "local hash benchmark; run with `just bench-hash <file>`"]
    fn bench_hash_throughput() {
        let path =
            std::env::var_os("BLOB_BEAM_HASH_BENCH_FILE").expect("BLOB_BEAM_HASH_BENCH_FILE");
        let source = UploadSource::open(&path).unwrap();
        let len = source.len();
        let split = len.div_ceil(3).next_multiple_of(16 << 20);
        let whole = |range| HashRange { range, crc: false };
        let mut group = vec![whole(LocalRange { offset: 0, len })];
        let mut offset = 0;
        while offset < len {
            let range_len = split.min(len - offset);
            group.push(whole(LocalRange {
                offset,
                len: range_len,
            }));
            offset += range_len;
        }
        let gib = len as f64 / f64::from(1u32 << 30);
        for (shape, ranges) in [("whole", &group[..1]), ("group", &group[..])] {
            for cache in ["disk", "cached"] {
                if cache == "disk" {
                    drop_page_cache(source.open_file().unwrap(), 0, 0);
                }
                let started = Instant::now();
                let hashes = source.digest_file_ranges(ranges, None).unwrap().unwrap();
                let secs = started.elapsed().as_secs_f64();
                let first = hashes[0].blake3;
                println!(
                    "{shape:>5} {cache:>6}: {gib:.2} GiB in {secs:.2}s = {:.2} GiB/s, {} hashes, whole {first}",
                    gib / secs,
                    hashes.len()
                );
            }
        }
    }
}

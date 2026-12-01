//! The local bytes an upload sends: one open file, a range checked against that file's size,
//! and the file's identity, so a file changed during the upload is caught before it is
//! committed

use std::fs::{File, Metadata};
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use eyre::{Result, WrapErr, bail, eyre};
use serde::{Deserialize, Serialize};

use crate::cache::drop_page_cache;

/// The largest single `pread`; big parts are read in slices so one read never pins the kernel
/// for a whole 5 GiB part
const READ_SLICE: usize = 8 << 20;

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

/// One open regular file and the range of it to upload; every read goes through this one
/// descriptor, so renaming or replacing the path mid-upload cannot mix two files' bytes
///
/// Clones share the descriptor
#[derive(Clone, Debug)]
pub struct UploadSource {
    file: Arc<File>,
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
        Self::open_inner(path.as_ref(), None)
    }

    /// Opens a file and checks that `range` lies inside it
    pub fn open_range(path: impl AsRef<Path>, range: LocalRange) -> Result<Self> {
        Self::open_inner(path.as_ref(), Some(range))
    }

    fn open_inner(path: &Path, range: Option<LocalRange>) -> Result<Self> {
        let file = File::open(path).wrap_err_with(|| format!("opening {}", path.display()))?;
        let meta = file
            .metadata()
            .wrap_err_with(|| format!("reading the metadata of {}", path.display()))?;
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
            file: Arc::new(file),
            path: path.to_path_buf(),
            canonical,
            whole: range.is_none(),
            offset,
            len,
            identity,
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
        let now = FileIdentity::of(
            &self
                .file
                .metadata()
                .wrap_err_with(|| format!("re-reading the metadata of {}", self.path.display()))?,
        );
        if now != self.identity {
            bail!(
                "{} changed during the upload (size {} -> {}, mtime {} -> {}, ctime {} -> {}); nothing was committed",
                self.path.display(),
                self.identity.size,
                now.size,
                self.identity.mtime_ns,
                now.mtime_ns,
                self.identity.ctime_ns,
                now.ctime_ns
            );
        }
        Ok(())
    }

    /// Fills `buf` from `offset` within the range, blocking; a short file is an error, since it
    /// means the file shrank
    pub(crate) fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let mut at = self.offset + offset;
        for slice in buf.chunks_mut(READ_SLICE) {
            self.file.read_exact_at(slice, at).map_err(|err| {
                if err.kind() == io::ErrorKind::UnexpectedEof {
                    eyre!(
                        "{} shrank during the upload; nothing was committed",
                        self.path.display()
                    )
                } else {
                    eyre!("reading {}: {err}", self.path.display())
                }
            })?;
            at += slice.len() as u64;
        }
        Ok(())
    }

    /// Drops `[offset, offset + len)` of the range from the page cache, once it is acknowledged
    pub(crate) fn drop_cache(&self, offset: u64, len: u64) {
        if len > 0 {
            drop_page_cache(&self.file, self.offset + offset, len);
        }
    }
}

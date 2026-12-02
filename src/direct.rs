//! Direct I/O around the page cache, shared by upload reads and download writes
//!
//! On Linux a file system reports the alignment direct I/O needs through `statx`
//! (`STATX_DIOALIGN`, Linux 6.1); tmpfs, most network and FUSE file systems and older kernels
//! report none, and their files are read and written through the page cache instead. A direct
//! descriptor is a second open of a file already open, through `/proc/self/fd`, so it names the
//! same file whatever its path names now. On macOS `F_NOCACHE` has no alignment to meet

use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::path::Path;

/// The largest offset alignment used; one direct I/O never needs more than a few MiB
#[cfg(target_os = "linux")]
const MAX_ALIGN: u64 = 8 << 20;

/// The file-offset (and length) alignment of a direct read or write; a power of two no larger
/// than 8 MiB
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DirectAlign(pub(crate) u64);

impl DirectAlign {
    /// The alignment in bytes
    pub(crate) fn get(self) -> u64 {
        self.0
    }

    /// `value` rounded down to the alignment
    pub(crate) fn floor(self, value: u64) -> u64 {
        value - value % self.0
    }
}

/// What a direct descriptor is opened for
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Access {
    Read,
    Write,
}

/// The direct-I/O alignment `statx` reports for `path`, if the file allows direct I/O into
/// pool buffers at all
#[cfg(target_os = "linux")]
pub(crate) fn direct_align(path: &Path) -> Option<DirectAlign> {
    use std::ffi::CString;
    use std::mem::MaybeUninit;
    use std::os::unix::ffi::OsStrExt;

    use crate::pool::BUFFER_ALIGN;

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
        && offset <= MAX_ALIGN;
    usable.then_some(DirectAlign(offset))
}

/// `F_NOCACHE` has no alignment to meet
#[cfg(target_os = "macos")]
pub(crate) fn direct_align(_path: &Path) -> Option<DirectAlign> {
    Some(DirectAlign(1))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn direct_align(_path: &Path) -> Option<DirectAlign> {
    None
}

/// A second descriptor on the file `file` has open, for direct I/O: `/proc/self/fd` reopens
/// that same file with `O_DIRECT` (whatever its path names now)
#[cfg(target_os = "linux")]
pub(crate) fn open_direct(file: &File, _path: &Path, access: Access) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    OpenOptions::new()
        .read(access == Access::Read)
        .write(access == Access::Write)
        .custom_flags(libc::O_DIRECT)
        .open(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

/// The path opened again with `F_NOCACHE` set, refusing a symlink; the caller checks it is
/// still the same file
#[cfg(target_os = "macos")]
pub(crate) fn open_direct(_file: &File, path: &Path, access: Access) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    let file = OpenOptions::new()
        .read(access == Access::Read)
        .write(access == Access::Write)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    // SAFETY: the descriptor is owned by `file`, and F_NOCACHE only sets a flag on it
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(file)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn open_direct(_file: &File, _path: &Path, _access: Access) -> io::Result<File> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}

/// Whether two descriptors name the same file (device and inode)
pub(crate) fn same_file(a: &File, b: &File) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    let (a, b) = (a.metadata()?, b.metadata()?);
    Ok(a.dev() == b.dev() && a.ino() == b.ino())
}

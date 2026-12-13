//! A shared writable mapping of the locked part file, for [`Sink::Mmap`](super::Sink::Mmap)
//! writes on Linux tmpfs
//!
//! Every `unsafe` call for these writes lives here. [`map_tmpfs`] reserves unallocated space on
//! the target tmpfs for this process and maps the whole file `MAP_SHARED`, so a byte copied into
//! the mapping is the file's byte in the page cache, which on tmpfs is the file itself;
//! [`MmapRegion::write_at`] copies into it, and dropping the region unmaps it before releasing
//! the space reservation and locked file handle.
//!
//! Two failures of a mapped file are fatal to the process rather than errors: a page past the
//! file's end after someone truncates it, and a page tmpfs has no room for when it is first
//! written, each raise `SIGBUS`. The writer owns the locked file inside the mapping so no mapped
//! copy can outlive the lock even after cancellation, drops the mapping before resizing the file,
//! and tracks in-process unallocated space per tmpfs device across mapped downloads, buffered
//! downloads, unreserved buffered writes, and checkpoint storage plus 64 MiB headroom:
//! - File-backed reservations read each live part file's current `st_blocks` during admission
//!   checks, so bytes already allocated in tmpfs are never double-counted against `f_bavail` and
//!   overwritten chunks (rewinds) never under-count.
//! - Checkpoint reservations stay alive on the part file until all state writes finish (after
//!   unmap, final checkpointer flush, and any post-unmap error save).
//! - A concurrent buffered download or unreserved write on that tmpfs holds its own reservation
//!   across the write (visible even before any mapping starts) and fails with
//!   [`io::ErrorKind::StorageFull`] instead of stealing space reserved by a live mapping.
//! - An unrelated process filling the same tmpfs during the download can still exhaust it

#[cfg(target_os = "linux")]
use std::collections::HashMap;
use std::fs::File;
use std::io;
#[cfg(any(target_os = "linux", test))]
use std::os::fd::AsRawFd;
use std::ptr::NonNull;
use std::sync::Arc;
#[cfg(target_os = "linux")]
use std::sync::{Mutex, OnceLock, Weak};

use crate::workfile::LockedFile;

/// Free space a tmpfs must keep beyond what downloads in this process still have to allocate, so
/// other small writers on it do not push a live mapping into `SIGBUS` at once
#[cfg(target_os = "linux")]
pub(super) const TMPFS_HEADROOM: u64 = 64 << 20;

#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReservationKind {
    Mapped,
    Buffered,
}

/// How an active in-process tmpfs reservation measures its remaining unallocated bytes
#[cfg(target_os = "linux")]
enum TrackedBytes {
    /// A file-backed download whose unallocated data bytes shrink as `st_blocks * 512` grows
    File {
        file: Weak<LockedFile>,
        total_data: u64,
    },
    /// Fixed byte count (checkpoint storage, one in-flight unreserved buffered write, or a
    /// deterministic test entry)
    Fixed(u64),
}

#[cfg(target_os = "linux")]
impl TrackedBytes {
    fn remaining(&self) -> u64 {
        use std::os::unix::fs::MetadataExt;

        match self {
            Self::Fixed(bytes) => *bytes,
            Self::File { file, total_data } => {
                let allocated = file
                    .upgrade()
                    .and_then(|file| file.metadata().ok())
                    .map(|meta| meta.blocks().saturating_mul(512))
                    .unwrap_or(0);
                total_data.saturating_sub(allocated)
            }
        }
    }
}

/// Per-device (`st_dev`) unallocated bytes reserved on one Linux tmpfs by live downloads,
/// checkpoint files, and in-flight writes in this process
#[cfg(target_os = "linux")]
#[derive(Default)]
struct DevLedger {
    mapped_count: usize,
    entries: HashMap<u64, TrackedBytes>,
}

#[cfg(target_os = "linux")]
impl DevLedger {
    fn total_reserved(&self) -> Option<u64> {
        self.entries
            .values()
            .try_fold(0u64, |acc, tracked| acc.checked_add(tracked.remaining()))
    }
}

#[cfg(target_os = "linux")]
#[derive(Default)]
struct TmpfsLedger {
    next_id: u64,
    by_dev: HashMap<u64, DevLedger>,
}

/// Outstanding unallocated bytes reserved per Linux tmpfs device (`st_dev`) by live downloads,
/// checkpoint files, and in-flight writes in this process, so concurrent mapped and buffered
/// downloads cannot over-commit tmpfs
#[cfg(target_os = "linux")]
static TMPFS_RESERVED: OnceLock<Mutex<TmpfsLedger>> = OnceLock::new();

#[cfg(target_os = "linux")]
fn ledger() -> &'static Mutex<TmpfsLedger> {
    TMPFS_RESERVED.get_or_init(|| Mutex::new(TmpfsLedger::default()))
}

/// An in-process reservation of unallocated bytes on one Linux tmpfs (`st_dev`), released on drop
#[derive(Debug)]
pub(crate) struct TmpfsReservation {
    #[cfg(target_os = "linux")]
    dev: u64,
    #[cfg(target_os = "linux")]
    id: u64,
    #[cfg(target_os = "linux")]
    kind: ReservationKind,
}

#[cfg(target_os = "linux")]
fn tmpfs_reserved_full() -> io::Error {
    io::Error::new(
        io::ErrorKind::StorageFull,
        "tmpfs free space is reserved by an active mapped download",
    )
}

#[cfg(target_os = "linux")]
impl TmpfsReservation {
    fn try_acquire_mapped(
        dev: u64,
        available: impl FnOnce() -> Option<u64>,
        tracked: TrackedBytes,
    ) -> Option<Self> {
        let mut state = ledger()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let needed = tracked.remaining();
        let already = state
            .by_dev
            .get(&dev)
            .map_or(Some(0), DevLedger::total_reserved)?;
        let required = already.checked_add(needed)?.checked_add(TMPFS_HEADROOM)?;
        if available().is_none_or(|available| available < required) {
            return None;
        }
        state.next_id = state.next_id.wrapping_add(1);
        let id = state.next_id;
        let entry = state.by_dev.entry(dev).or_default();
        entry.mapped_count += 1;
        entry.entries.insert(id, tracked);
        Some(Self {
            dev,
            id,
            kind: ReservationKind::Mapped,
        })
    }

    fn acquire_buffered(
        dev: u64,
        available: impl FnOnce() -> Option<u64>,
        tracked: TrackedBytes,
    ) -> io::Result<Self> {
        let mut state = ledger()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = state.by_dev.get(&dev)
            && entry.mapped_count > 0
        {
            let needed = tracked.remaining();
            let required = entry
                .total_reserved()
                .and_then(|already| already.checked_add(needed))
                .and_then(|total| total.checked_add(TMPFS_HEADROOM));
            let Some(available) = available() else {
                return Err(tmpfs_reserved_full());
            };
            if required.is_none_or(|required| available < required) {
                return Err(tmpfs_reserved_full());
            }
        }
        state.next_id = state.next_id.wrapping_add(1);
        let id = state.next_id;
        let entry = state.by_dev.entry(dev).or_default();
        entry.entries.insert(id, tracked);
        Ok(Self {
            dev,
            id,
            kind: ReservationKind::Buffered,
        })
    }
}

#[cfg(target_os = "linux")]
impl Drop for TmpfsReservation {
    fn drop(&mut self) {
        let mut state = ledger()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = state.by_dev.get_mut(&self.dev) {
            if entry.entries.remove(&self.id).is_some() && self.kind == ReservationKind::Mapped {
                entry.mapped_count = entry.mapped_count.saturating_sub(1);
            }
            if entry.entries.is_empty() {
                state.by_dev.remove(&self.dev);
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
impl Drop for TmpfsReservation {
    fn drop(&mut self) {}
}

/// A `MAP_SHARED`, read-write mapping of a whole locked file, unmapped on drop before the space
/// reservation and file lock are released
#[derive(Debug)]
pub(super) struct MmapRegion {
    ptr: NonNull<u8>,
    len: usize,
    // dropped after `Drop::drop` finishes `munmap`; `_reservation` drops before `_file` so
    // `Weak<LockedFile>` stays valid while registered and the file lock outlives both `munmap`
    // and reservation teardown
    _reservation: Option<TmpfsReservation>,
    _file: Arc<LockedFile>,
}

// SAFETY: `ptr` and `len` never change after `map` and the mapping is only unmapped in `Drop`,
// which needs the last owner; `_file` and `_reservation` are `Send + Sync`; moving the owner
// across threads moves nothing the mapping depends on
unsafe impl Send for MmapRegion {}
// SAFETY: shared access only goes through `write_at`, whose callers promise to write disjoint
// byte ranges, so no two threads ever touch the same mapped byte at once
unsafe impl Sync for MmapRegion {}

impl MmapRegion {
    /// Maps the first `len` bytes of `file` shared and writable; `len` must be positive and fit
    /// `isize`, and `file` must be open for reading and writing and at least `len` bytes long
    #[cfg(any(target_os = "linux", test))]
    pub(super) fn map(
        file: Arc<LockedFile>,
        len: u64,
        reservation: Option<TmpfsReservation>,
    ) -> io::Result<Self> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "unmappable length");
        if len == 0 || isize::try_from(len).is_err() {
            return Err(invalid());
        }
        let len = usize::try_from(len).map_err(|_| invalid())?;
        // SAFETY: a fresh mapping (no fixed address) of an open descriptor; the kernel validates
        // every argument, and `Self` retains `file` until after `munmap`
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let ptr = NonNull::new(ptr.cast::<u8>()).ok_or_else(|| io::Error::other("mmap at null"))?;
        Ok(Self {
            ptr,
            len,
            _reservation: reservation,
            _file: file,
        })
    }

    /// The mapped length in bytes
    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// Copies `data` into the file at `offset`; an out-of-range write is refused
    ///
    /// # Safety
    ///
    /// No other thread may read or write `[offset, offset + data.len())` through this mapping
    /// while the copy runs, and the file must not shrink below the mapped length
    pub(super) unsafe fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let start = usize::try_from(offset).ok();
        let end = start.and_then(|start| start.checked_add(data.len()));
        let (Some(start), Some(end)) = (start, end) else {
            return Err(out_of_range(offset, data.len(), self.len));
        };
        if end > self.len {
            return Err(out_of_range(offset, data.len(), self.len));
        }
        // SAFETY: `start + data.len() <= len`, so the destination lies inside the live mapping;
        // a mapping never overlaps a Rust allocation such as `data`; the caller guarantees no
        // other thread touches these bytes now and that the file still covers them
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), self.ptr.as_ptr().add(start), data.len());
        }
        Ok(())
    }
}

impl Drop for MmapRegion {
    fn drop(&mut self) {
        // SAFETY: unmaps exactly the range `map` returned; dropping needs the last owner, so no
        // copy into it is running or can start; Rust drops `_reservation` and `_file` only after
        // this body returns
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), self.len);
        }
    }
}

fn out_of_range(offset: u64, len: usize, mapped: usize) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("a {len}-byte mapped write at {offset} runs past the {mapped}-byte mapping"),
    )
}

/// The Linux tmpfs device id (`st_dev`) of `file`, or `None` off Linux tmpfs
#[cfg(target_os = "linux")]
pub(super) fn tmpfs_device(file: &File) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;

    on_tmpfs(file).then(|| file.metadata().ok().map(|meta| meta.dev()))?
}

/// No file system outside Linux is a Linux tmpfs
#[cfg(not(target_os = "linux"))]
pub(super) fn tmpfs_device(_file: &File) -> Option<u64> {
    None
}

/// Reserves unallocated space on the file's Linux tmpfs and maps all `total` bytes of `file`
/// `MAP_SHARED`, returning `None` if the file is empty, off tmpfs, of a different length, lacks
/// room (counting concurrent mapped and buffered downloads, checkpoint reserves, and in-flight
/// writes in this process on the same filesystem plus [`TMPFS_HEADROOM`]), or fails to map
#[cfg(target_os = "linux")]
pub(super) fn map_tmpfs(file: Arc<LockedFile>, total: u64) -> Option<MmapRegion> {
    use std::os::unix::fs::MetadataExt;

    if total == 0 || isize::try_from(total).is_err() || !on_tmpfs(&file) {
        return None;
    }
    let meta = file.metadata().ok()?;
    if meta.len() != total {
        return None;
    }
    let tracked = TrackedBytes::File {
        file: Arc::downgrade(&file),
        total_data: total,
    };
    let reservation =
        TmpfsReservation::try_acquire_mapped(meta.dev(), || tmpfs_available(&file), tracked)?;
    MmapRegion::map(file, total, Some(reservation)).ok()
}

/// No file system but Linux tmpfs gets mapped writes
#[cfg(not(target_os = "linux"))]
pub(super) fn map_tmpfs(_file: Arc<LockedFile>, _total: u64) -> Option<MmapRegion> {
    None
}

/// Reserves unallocated bytes for a buffered download of `total` bytes on Linux tmpfs `dev`;
/// fails with [`io::ErrorKind::StorageFull`] when an active mapped download on `dev` holds the
/// remaining space (plus [`TMPFS_HEADROOM`]) so the buffered download cannot push the mapping into
/// `SIGBUS`
#[cfg(target_os = "linux")]
pub(super) fn reserve_tmpfs_buffered(
    file: &Arc<LockedFile>,
    dev: u64,
    total: u64,
) -> io::Result<TmpfsReservation> {
    let tracked = TrackedBytes::File {
        file: Arc::downgrade(file),
        total_data: total,
    };
    TmpfsReservation::acquire_buffered(dev, || tmpfs_available(file), tracked)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn reserve_tmpfs_buffered(
    _file: &Arc<LockedFile>,
    _dev: u64,
    _total: u64,
) -> io::Result<TmpfsReservation> {
    Ok(TmpfsReservation {})
}

/// Reserves a fixed `bytes` allowance on Linux tmpfs `dev` (for checkpoint files or a single
/// in-flight unreserved buffered write), failing with [`io::ErrorKind::StorageFull`] rather than
/// stealing space reserved by a live mapping and keeping the allowance visible to any mapping that
/// starts concurrently
#[cfg(target_os = "linux")]
pub(super) fn reserve_tmpfs_fixed(
    file: &File,
    dev: u64,
    bytes: u64,
) -> io::Result<TmpfsReservation> {
    TmpfsReservation::acquire_buffered(dev, || tmpfs_available(file), TrackedBytes::Fixed(bytes))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn reserve_tmpfs_fixed(
    _file: &File,
    _dev: u64,
    _bytes: u64,
) -> io::Result<TmpfsReservation> {
    Ok(TmpfsReservation {})
}

/// Available bytes on `file`'s filesystem (`f_bavail * f_frsize`)
#[cfg(target_os = "linux")]
pub(super) fn tmpfs_available(file: &File) -> Option<u64> {
    let fd = file.as_raw_fd();
    // SAFETY: a zeroed statvfs is a valid value of the plain C struct
    let mut vfs: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` stays open for the call and `vfs` is a writable statvfs
    if unsafe { libc::fstatvfs(fd, &mut vfs) } != 0 {
        return None;
    }
    let blocks = widen(vfs.f_bavail)?;
    let size = widen(vfs.f_frsize)?;
    Some(blocks.saturating_mul(size))
}

/// Whether `file` sits on a Linux tmpfs
#[cfg(target_os = "linux")]
pub(super) fn on_tmpfs(file: &File) -> bool {
    // SAFETY: a zeroed statfs is a valid value of the plain C struct
    let mut fs: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: the descriptor stays open for the call and `fs` is a writable statfs
    if unsafe { libc::fstatfs(file.as_raw_fd(), &mut fs) } != 0 {
        return false;
    }
    // the field and constant types differ across architectures and C libraries
    matches!(
        (widen(fs.f_type), widen(libc::TMPFS_MAGIC)),
        (Some(kind), Some(tmpfs)) if kind == tmpfs
    )
}

/// `value` as a `u64`, for C fields whose width and sign vary by target
#[cfg(target_os = "linux")]
fn widen<T: TryInto<u64>>(value: T) -> Option<u64> {
    value.try_into().ok()
}

#[cfg(all(test, target_os = "linux"))]
pub(super) fn test_reserve_mapped(
    dev: u64,
    available: u64,
    needed: u64,
) -> Option<TmpfsReservation> {
    TmpfsReservation::try_acquire_mapped(dev, || Some(available), TrackedBytes::Fixed(needed))
}

#[cfg(all(test, target_os = "linux"))]
pub(super) fn test_reserve_buffered(
    dev: u64,
    available: u64,
    needed: u64,
) -> io::Result<TmpfsReservation> {
    TmpfsReservation::acquire_buffered(dev, || Some(available), TrackedBytes::Fixed(needed))
}

#[cfg(all(test, target_os = "linux"))]
pub(super) fn test_reserve_mapped_file(
    dev: u64,
    available: u64,
    file: &Arc<LockedFile>,
    total_data: u64,
) -> Option<TmpfsReservation> {
    let tracked = TrackedBytes::File {
        file: Arc::downgrade(file),
        total_data,
    };
    TmpfsReservation::try_acquire_mapped(dev, || Some(available), tracked)
}

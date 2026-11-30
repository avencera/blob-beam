//! Page-cache hygiene: once bytes no longer need reading back, ask the kernel to drop them so a
//! large download does not evict hot indexes

use std::fs::File;

/// Best-effort `posix_fadvise(POSIX_FADV_DONTNEED)` over `[offset, offset + len)` (`len == 0`
/// means to the end of the file)
///
/// Dirty pages are not dropped until written back, so callers repeat it after `sync_data`.
/// Errors (filesystems without fadvise support) are ignored; on non-Linux targets it is a no-op
pub fn drop_page_cache(file: &File, offset: u64, len: u64) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let (Ok(offset), Ok(len)) = (libc::off_t::try_from(offset), libc::off_t::try_from(len))
        else {
            return;
        };
        // SAFETY: the descriptor is owned by `file`, which outlives the call, and fadvise
        // only reads its arguments
        unsafe {
            libc::posix_fadvise(file.as_raw_fd(), offset, len, libc::POSIX_FADV_DONTNEED);
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, offset, len);
    }
}

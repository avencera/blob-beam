//! Working files (`.blob-beam.part`, `.blob-beam.partial`): opened without following a
//! symlink and held under an exclusive, non-blocking `flock`
//!
//! The lock is taken on an open file description and released explicitly once the last
//! [`LockedFile`] handle in this process drops, including the ones in-flight positional writes
//! hold. A second process (or a second download of the same path in this one) fails at once
//! instead of truncating bytes another writer is still producing
//!
//! Closing the descriptor alone would not be enough: a child process forked by any thread while
//! the lock is held shares the open file description until it execs or exits (`O_CLOEXEC` only
//! acts at `exec`), so the lock would outlive the download that let it go

use std::fs::{File, OpenOptions};
use std::io;
use std::ops::{Deref, DerefMut};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

use eyre::{Result, WrapErr, bail};

/// Attempts at locking a path that keeps being replaced under us
const LOCK_ATTEMPTS: usize = 8;

/// Opens `path` for reading and writing (creating it, never truncating it) without following a
/// symlink, then takes an exclusive `flock` on it; `holder` names what another holder would be
/// in the "locked" error (`"download of the same file"`)
///
/// After locking, the path must still name the locked file: a previous holder may have renamed
/// it into place or removed it between our open and our lock, and locking that inode would let
/// this run truncate a finished file
pub(crate) fn open_locked(path: &Path, holder: &str) -> Result<LockedFile> {
    for _ in 0..LOCK_ATTEMPTS {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .wrap_err_with(|| {
                format!(
                    "opening {} (a symlink is never followed here)",
                    path.display()
                )
            })?;
        // SAFETY: flock only reads the descriptor, which `file` keeps open for the call
        let locked = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if locked != 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
                bail!("{} is locked by another blob-beam {holder}", path.display());
            }
            return Err(err).wrap_err_with(|| format!("locking {}", path.display()));
        }
        let held = file.metadata()?;
        match std::fs::symlink_metadata(path) {
            Ok(named) if named.dev() == held.dev() && named.ino() == held.ino() => {
                return Ok(LockedFile(file));
            }
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err).wrap_err_with(|| format!("checking {}", path.display())),
        }
    }
    bail!(
        "{} kept being replaced while locking it; is another blob-beam {holder} running?",
        path.display()
    )
}

/// A working file under an exclusive `flock` that is released when this handle drops
///
/// Never `try_clone` the inner file to outlive this handle: the clone shares the open file
/// description, and the lock goes with this handle regardless
#[derive(Debug)]
pub(crate) struct LockedFile(File);

impl Deref for LockedFile {
    type Target = File;

    fn deref(&self) -> &File {
        &self.0
    }
}

impl DerefMut for LockedFile {
    fn deref_mut(&mut self) -> &mut File {
        &mut self.0
    }
}

impl Drop for LockedFile {
    fn drop(&mut self) {
        // unlocking acts on the open file description, so it also covers the copies children
        // forked meanwhile still hold; failure leaves only the close below to release it
        // SAFETY: flock only reads the descriptor, which `self.0` keeps open for the call
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_second_lock_fails_and_symlinks_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.blob-beam.part");
        std::fs::write(&path, b"keep").unwrap();
        let first = open_locked(&path, "test").unwrap();
        // never truncated by opening
        assert_eq!(first.metadata().unwrap().len(), 4);
        let err = open_locked(&path, "test").unwrap_err();
        assert!(format!("{err:#}").contains("locked"), "{err:#}");
        drop(first);
        assert!(open_locked(&path, "test").is_ok());

        let target = dir.path().join("elsewhere");
        std::fs::write(&target, b"precious").unwrap();
        let link = dir.path().join("b.blob-beam.part");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(open_locked(&link, "test").is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"precious");
    }

    #[test]
    fn a_forked_child_never_keeps_the_lock_once_its_holder_lets_go() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.blob-beam.part");
        let first = open_locked(&path, "test").unwrap();
        let mut pipe = [0; 2];
        // SAFETY: `pipe` has room for the two descriptors
        assert_eq!(unsafe { libc::pipe(pipe.as_mut_ptr()) }, 0);
        // a child forked by another thread (here, this one) shares the locked file
        // description until it execs or exits; this one holds it until told to go
        // SAFETY: the child only makes async-signal-safe calls before `_exit`
        let child = unsafe { libc::fork() };
        assert!(child >= 0, "fork failed");
        if child == 0 {
            let mut byte = 0u8;
            // SAFETY: reads one byte into `byte`, then exits without unwinding
            unsafe {
                libc::read(pipe[0], (&raw mut byte).cast(), 1);
                libc::_exit(0);
            }
        }
        drop(first);
        let second = open_locked(&path, "test");
        // SAFETY: writes one byte from a live buffer, closes our pipe ends and reaps the child
        unsafe {
            libc::write(pipe[1], b"x".as_ptr().cast(), 1);
            libc::close(pipe[0]);
            libc::close(pipe[1]);
            libc::waitpid(child, std::ptr::null_mut(), 0);
        }
        second.expect("the child's inherited descriptor must not keep the lock");
    }
}

//! Working files (`.blob-beam.part`, `.blob-beam.partial`): opened without following a
//! symlink and held under an exclusive, non-blocking `flock`
//!
//! The lock lives on the open file description, so it lasts until every handle to it closes,
//! including the ones in-flight positional writes hold. A second process (or a second download
//! of the same path in this one) fails at once instead of truncating bytes another writer is
//! still producing

use std::fs::{File, OpenOptions};
use std::io;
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
pub(crate) fn open_locked(path: &Path, holder: &str) -> Result<File> {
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
                return Ok(file);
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
}

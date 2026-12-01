//! Local files under test: generating sources, digesting downloads, and keeping the page cache
//! out of the measurements

use std::fs::File;
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use blob_beam::checksum::Crc64Nvme;
use eyre::{Result, WrapErr};
use rand::RngCore;

use crate::bench::interrupt;
use crate::loopback_s3;
use crate::units::ByteSize;

/// What a source file's bytes are
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceBytes {
    /// Incompressible random bytes, so no tool or link gains from compression
    Random,
    /// loopback-s3's synthetic pattern, so downloads of `synth-<size>` match the file
    Synthetic,
}

/// A local file of known size and BLAKE3
pub struct Source {
    pub path: PathBuf,
    pub blake3: blake3::Hash,
    crc: Option<Crc64Nvme>,
}

impl Source {
    /// Writes the source unless a file of the right size is there already (synthetic sources
    /// only: random ones are always fresh)
    pub fn prepare(dir: &Path, size: ByteSize, bytes: SourceBytes) -> Result<Self> {
        let path = dir.join(match bytes {
            SourceBytes::Random => format!("src-random-{size}"),
            SourceBytes::Synthetic => format!("src-{size}"),
        });
        let reuse = bytes == SourceBytes::Synthetic
            && path.metadata().is_ok_and(|meta| meta.len() == size.bytes());
        if !reuse {
            eprintln!("bench: writing a {} {bytes:?} source", size.label());
            match bytes {
                SourceBytes::Random => write_random(&path, size)?,
                SourceBytes::Synthetic => loopback_s3::generate(size, &path)?,
            }
        }
        let blake3 = blake3_file(&path)?;
        Ok(Self {
            path,
            blake3,
            crc: None,
        })
    }

    /// The whole file's CRC-64/NVME, computed once
    pub fn crc(&mut self) -> Result<Crc64Nvme> {
        if let Some(crc) = self.crc {
            return Ok(crc);
        }
        let crc = crc_file(&self.path)?;
        self.crc = Some(crc);
        Ok(crc)
    }
}

fn write_random(path: &Path, size: ByteSize) -> Result<()> {
    let mut file = BufWriter::new(
        File::create(path).wrap_err_with(|| format!("creating {}", path.display()))?,
    );
    let mut rng = rand::rng();
    let mut block = vec![0u8; 8 << 20];
    let mut left = size.bytes();
    while left > 0 {
        interrupt::check()?;
        let len = usize::try_from(left.min(block.len() as u64))?;
        rng.fill_bytes(&mut block[..len]);
        file.write_all(&block[..len])?;
        left -= len as u64;
    }
    // synced, so evicting it later really empties the page cache and the first tool to read it
    // reads from disk like the rest
    file.into_inner()
        .map_err(std::io::IntoInnerError::into_error)?
        .sync_all()
        .wrap_err_with(|| format!("syncing {}", path.display()))?;
    Ok(())
}

/// The file's BLAKE3, hashed from a memory map on every core
pub fn blake3_file(path: &Path) -> Result<blake3::Hash> {
    let mut hasher = blake3::Hasher::new();
    hasher
        .update_mmap_rayon(path)
        .wrap_err_with(|| format!("hashing {}", path.display()))?;
    Ok(hasher.finalize())
}

fn crc_file(path: &Path) -> Result<Crc64Nvme> {
    let mut file = File::open(path).wrap_err_with(|| format!("opening {}", path.display()))?;
    let mut block = vec![0u8; 8 << 20];
    let mut crc: Option<Crc64Nvme> = None;
    loop {
        let read = file.read(&mut block)?;
        if read == 0 {
            break;
        }
        let piece = Crc64Nvme::of(&block[..read]);
        crc = Some(match crc {
            None => piece,
            Some(crc) => crc.combine(piece, read as u64),
        });
    }
    Ok(crc.unwrap_or_else(|| Crc64Nvme::of(&[])))
}

/// Seconds to fsync a downloaded file: blob-beam syncs before it renames the file into place,
/// the other tools leave dirty pages behind, so a fair get time includes this
pub fn fsync_time(path: &Path) -> Result<Duration> {
    let file = File::open(path)?;
    let start = Instant::now();
    file.sync_all()?;
    Ok(start.elapsed())
}

/// Drops one file's clean pages, so the next read comes from disk
pub fn evict(path: &Path) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        if let Ok(file) = File::open(path) {
            // SAFETY: the descriptor is open for the whole call; the advice changes no memory
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = path;
}

/// Flushes every dirty page in the system
pub fn sync_all() {
    // SAFETY: sync takes no arguments and cannot fail
    unsafe { libc::sync() };
}

/// Removes `path` and any `path.blob-beam.*` part or state file a download left beside it
pub fn remove_download(path: &Path) -> Result<()> {
    let _ = std::fs::remove_file(path);
    let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
        return Ok(());
    };
    let prefix = format!("{}.blob-beam.", name.to_string_lossy());
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with(&prefix) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use blob_beam::checksum::Crc64Nvme;

    use super::{Source, SourceBytes, blake3_file, crc_file, remove_download};

    #[test]
    fn sources_hash_and_checksum_their_bytes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let size = "9MiB".parse().expect("size");
        let mut synthetic = Source::prepare(dir.path(), size, SourceBytes::Synthetic).expect("gen");
        let bytes = std::fs::read(&synthetic.path).expect("read");
        assert_eq!(bytes.len(), 9 << 20);
        assert_eq!(synthetic.blake3, blake3::hash(&bytes));
        assert_eq!(synthetic.crc().expect("crc"), Crc64Nvme::of(&bytes));
        // the same synthetic source is reused, a random one is not
        let again = Source::prepare(dir.path(), size, SourceBytes::Synthetic).expect("reuse");
        assert_eq!(again.blake3, synthetic.blake3);
        let random = Source::prepare(dir.path(), size, SourceBytes::Random).expect("random");
        assert_ne!(random.blake3, synthetic.blake3);
        assert_eq!(blake3_file(&random.path).expect("hash"), random.blake3);
        assert_eq!(crc_file(&dir.path().join("missing")).ok(), None);
    }

    #[test]
    fn removes_a_download_and_its_part_files_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        for name in ["dl", "dl.blob-beam.part", "dl.blob-beam.state", "dl-other"] {
            std::fs::write(dir.path().join(name), b"x").expect("write");
        }
        remove_download(&dir.path().join("dl")).expect("remove");
        let mut left: Vec<String> = std::fs::read_dir(dir.path())
            .expect("list")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        left.sort();
        assert_eq!(left, vec!["dl-other"]);
    }
}

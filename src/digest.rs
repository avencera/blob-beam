//! File hashing: sequential SHA-256 and multi-threaded BLAKE3 (mmap + rayon)

use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

use eyre::{Result, WrapErr};
use sha2::{Digest, Sha256};

use crate::cache::drop_page_cache;
use crate::types::{Blake3Hex, ExpectedDigest, Sha256Hex};

/// The read size for sequential hashing
pub const HASH_BUFFER: usize = 4 << 20;

/// Hashes `path` with the algorithm of `expected`, then drops the file from the page cache when
/// `drop_cache` is set (its bytes are not read again)
pub fn digest_file_like(
    path: &Path,
    expected: &ExpectedDigest,
    drop_cache: bool,
) -> Result<ExpectedDigest> {
    let actual = match expected {
        ExpectedDigest::Sha256(_) => ExpectedDigest::Sha256(sha256_file(path)?),
        ExpectedDigest::Blake3(_) => ExpectedDigest::Blake3(blake3_file(path)?),
    };
    if drop_cache && let Ok(file) = File::open(path) {
        drop_page_cache(&file, 0, 0);
    }
    Ok(actual)
}

/// The SHA-256 of a file, read sequentially in 4 MiB blocks
pub fn sha256_file(path: &Path) -> Result<Sha256Hex> {
    let mut file = File::open(path).wrap_err_with(|| format!("opening {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; HASH_BUFFER];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => hasher.update(&buffer[..read]),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err).wrap_err_with(|| format!("reading {}", path.display())),
        }
    }
    Ok(Sha256Hex::from_bytes(hasher.finalize().into()))
}

/// The BLAKE3 of a file, memory-mapped and hashed on every core
///
/// An empty file is hashed directly, since mapping zero bytes fails
pub fn blake3_file(path: &Path) -> Result<Blake3Hex> {
    let len = std::fs::metadata(path)
        .wrap_err_with(|| format!("reading {}", path.display()))?
        .len();
    if len == 0 {
        return Ok(Blake3Hex::digest(b""));
    }
    let mut hasher = blake3::Hasher::new();
    hasher
        .update_mmap_rayon(path)
        .wrap_err_with(|| format!("hashing {}", path.display()))?;
    Ok(Blake3Hex::from_bytes(*hasher.finalize().as_bytes()))
}

/// A single-pass hasher for streams (part joins), matching an expected digest's algorithm
pub(crate) enum StreamHasher {
    Sha256(Sha256),
    Blake3(Box<blake3::Hasher>),
}

impl StreamHasher {
    pub(crate) fn like(expected: &ExpectedDigest) -> Self {
        match expected {
            ExpectedDigest::Sha256(_) => Self::Sha256(Sha256::new()),
            ExpectedDigest::Blake3(_) => Self::Blake3(Box::new(blake3::Hasher::new())),
        }
    }

    pub(crate) fn update(&mut self, data: &[u8]) {
        match self {
            Self::Sha256(hasher) => hasher.update(data),
            // large join buffers hash across every core
            Self::Blake3(hasher) => {
                hasher.update_rayon(data);
            }
        }
    }

    pub(crate) fn finish(self) -> ExpectedDigest {
        match self {
            Self::Sha256(hasher) => {
                ExpectedDigest::Sha256(Sha256Hex::from_bytes(hasher.finalize().into()))
            }
            Self::Blake3(hasher) => {
                ExpectedDigest::Blake3(Blake3Hex::from_bytes(*hasher.finalize().as_bytes()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_files_including_empty() {
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty");
        std::fs::write(&empty, b"").unwrap();
        assert_eq!(blake3_file(&empty).unwrap(), Blake3Hex::digest(b""));
        assert_eq!(sha256_file(&empty).unwrap(), Sha256Hex::digest(b""));

        let data: Vec<u8> = (0..(5u32 << 20)).map(|index| (index % 251) as u8).collect();
        let big = dir.path().join("big");
        std::fs::write(&big, &data).unwrap();
        assert_eq!(blake3_file(&big).unwrap(), Blake3Hex::digest(&data));
        assert_eq!(sha256_file(&big).unwrap(), Sha256Hex::digest(&data));

        let mut stream = StreamHasher::like(&ExpectedDigest::Blake3(Blake3Hex::digest(b"")));
        stream.update(&data[..100]);
        stream.update(&data[100..]);
        assert_eq!(
            stream.finish(),
            ExpectedDigest::Blake3(Blake3Hex::digest(&data))
        );
    }
}

//! File hashing: sequential SHA-256 and multi-threaded BLAKE3 (mmap + rayon), and the BLAKE3
//! tree of an object hashed in parts
//!
//! # Hashing in parts
//!
//! BLAKE3 splits an input of `n` bytes at [`left_subtree_len`]`(n)`, the largest power of two
//! below `n` (in whole 1 KiB chunks), and recurses on both sides. With parts of a power-of-two
//! size `S` (at least one chunk), every split point of the whole object is a multiple of `S`,
//! so each part is exactly one subtree: its chaining value comes from a hasher started at the
//! part's object offset ([`HasherExt::set_input_offset`]) and finished with
//! [`HasherExt::finalize_non_root`]. Merging those values with the same recursive split
//! ([`merge_subtrees_non_root`], then [`merge_subtrees_root`] at the top) gives what
//! [`blake3::hash`] gives for the whole object. A left fold would not: it builds a different,
//! unbalanced tree. A one-part object is its own root and is hashed with [`blake3::hash`].
//! Uploads hash their part buffers this way, and downloads hash each chunk as it arrives, so
//! neither reads the file again for its BLAKE3

use std::fmt;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

use blake3::Hasher;
use blake3::hazmat::{
    ChainingValue, HasherExt, Mode, left_subtree_len, merge_subtrees_non_root, merge_subtrees_root,
};
use eyre::{Result, WrapErr, bail};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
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

/// Inputs below this hash faster on one thread than through rayon's fork-join
const RAYON_MIN: usize = 128 << 10;

/// One part's piece of an object's BLAKE3: the chaining value of its subtree, or the root
/// hash itself when the part is the whole object; written as 64 lowercase hex digits
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PartHash([u8; 32]);

impl fmt::Debug for PartHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PartHash({})", hex::encode(self.0))
    }
}

impl PartHash {
    /// The BLAKE3 of an object read in one piece, which is its own root
    pub(crate) fn whole(bytes: &[u8]) -> Self {
        Self(*blake3::hash(bytes).as_bytes())
    }

    /// The object's BLAKE3, for a hash from [`PartHash::whole`]
    pub(crate) fn root(self) -> Blake3Hex {
        Blake3Hex::from_bytes(self.0)
    }
}

impl Serialize for PartHash {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&hex::encode(self.0))
    }
}

impl<'de> Deserialize<'de> for PartHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        let hash: Blake3Hex = text.parse().map_err(serde::de::Error::custom)?;
        Ok(Self(*hash.as_bytes()))
    }
}

/// The BLAKE3 tree of one object split into parts of `part_size` bytes (a power of two of at
/// least one chunk), all full but the last
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PartTree {
    len: u64,
    part_size: u64,
}

impl PartTree {
    /// The tree of `len` bytes in parts of `part_size`; refuses a part size whose parts would
    /// not each be one subtree
    pub(crate) fn new(len: u64, part_size: u64) -> Result<Self> {
        if !part_size.is_power_of_two() || part_size < blake3::CHUNK_LEN as u64 {
            bail!(
                "a BLAKE3 report needs power-of-two parts of at least {} bytes, not {part_size}",
                blake3::CHUNK_LEN
            );
        }
        Ok(Self { len, part_size })
    }

    pub(crate) fn parts(&self) -> u64 {
        self.len.div_ceil(self.part_size).max(1)
    }

    pub(crate) fn part_size(&self) -> u64 {
        self.part_size
    }

    /// Hashes part `index` (0-based), whose bytes start at `index * part_size` of the object
    pub(crate) fn hash_part(&self, index: u64, bytes: &[u8]) -> PartHash {
        if self.parts() == 1 {
            return PartHash::whole(bytes);
        }
        Self::hash_subtree(self.part_size, index, bytes)
    }

    /// Like [`PartTree::hash_part`], spreading a large part across every core through rayon
    pub(crate) fn hash_part_rayon(&self, index: u64, bytes: &[u8]) -> PartHash {
        let mut hasher = Hasher::new();
        let root = self.parts() == 1;
        if !root {
            hasher.set_input_offset(index * self.part_size);
        }
        if bytes.len() >= RAYON_MIN {
            hasher.update_rayon(bytes);
        } else {
            hasher.update(bytes);
        }
        PartHash(if root {
            *hasher.finalize().as_bytes()
        } else {
            hasher.finalize_non_root()
        })
    }

    /// A hasher for part `index` (0-based), to be fed the part's bytes in order and closed with
    /// [`PartTree::close`]
    pub(crate) fn part_hasher(&self, index: u64) -> Hasher {
        let mut hasher = Hasher::new();
        if self.parts() > 1 {
            hasher.set_input_offset(index * self.part_size);
        }
        hasher
    }

    /// The hash of a part fed to a [`PartTree::part_hasher`] hasher
    pub(crate) fn close(&self, hasher: &Hasher) -> PartHash {
        PartHash(if self.parts() == 1 {
            *hasher.finalize().as_bytes()
        } else {
            hasher.finalize_non_root()
        })
    }

    /// Hashes part `index` (0-based) of parts of `part_size` (a power of two of at least one
    /// chunk) in an object known to have more than one part, before its length is known: such
    /// a part is never the root, so its chaining value does not depend on the total length
    pub(crate) fn hash_subtree(part_size: u64, index: u64, bytes: &[u8]) -> PartHash {
        let mut hasher = Hasher::new();
        hasher.set_input_offset(index * part_size);
        hasher.update(bytes);
        PartHash(hasher.finalize_non_root())
    }

    /// The object's BLAKE3 from every part's hash, in part order
    pub(crate) fn finish(&self, hashes: &[PartHash]) -> Result<Blake3Hex> {
        let expected = self.parts();
        if hashes.len() as u64 != expected {
            bail!(
                "a BLAKE3 report needs all {expected} part hashes, got {}",
                hashes.len()
            );
        }
        let cvs: Vec<ChainingValue> = hashes.iter().map(|hash| hash.0).collect();
        Ok(Blake3Hex::from_bytes(match cvs.as_slice() {
            [root] => *root,
            _ => {
                let (left, right) = self.split(&cvs, self.len);
                *merge_subtrees_root(&left, &right, Mode::Hash).as_bytes()
            }
        }))
    }

    /// The left and right child values of the subtree of `len` bytes made of `cvs`, split
    /// where BLAKE3 splits it
    fn split(&self, cvs: &[ChainingValue], len: u64) -> (ChainingValue, ChainingValue) {
        let left_len = left_subtree_len(len);
        let left_parts = usize::try_from(left_len / self.part_size).expect("part count fits usize");
        let (left, right) = cvs.split_at(left_parts);
        (
            self.subtree(left, left_len),
            self.subtree(right, len - left_len),
        )
    }

    fn subtree(&self, cvs: &[ChainingValue], len: u64) -> ChainingValue {
        match cvs {
            [cv] => *cv,
            _ => {
                let (left, right) = self.split(cvs, len);
                merge_subtrees_non_root(&left, &right, Mode::Hash)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 251) as u8).collect()
    }

    fn tree_hash(data: &[u8], part_size: u64) -> Blake3Hex {
        let tree = PartTree::new(data.len() as u64, part_size).unwrap();
        let hashes: Vec<PartHash> = if data.is_empty() {
            vec![tree.hash_part(0, data)]
        } else {
            data.chunks(part_size as usize)
                .enumerate()
                .map(|(index, part)| tree.hash_part(index as u64, part))
                .collect()
        };
        tree.finish(&hashes).unwrap()
    }

    #[test]
    fn the_part_tree_equals_blake3_hash_for_every_shape() {
        // whole and uneven last parts, part counts 1 to 17 (powers of two and not), and part
        // sizes of one, two and four chunks
        for part_size in [1024u64, 2048, 4096] {
            for parts in 1..=17u64 {
                for tail in [0u64, 1, part_size / 2, part_size - 1] {
                    let len = if tail == 0 {
                        parts * part_size
                    } else {
                        (parts - 1) * part_size + tail
                    };
                    let data = bytes(len as usize);
                    assert_eq!(
                        tree_hash(&data, part_size),
                        Blake3Hex::digest(&data),
                        "{len} bytes in parts of {part_size}"
                    );
                }
            }
        }
        // an empty object is one empty part, hashed as the root
        assert_eq!(tree_hash(&[], 1024), Blake3Hex::digest(&[]));
    }

    #[test]
    fn subtrees_hashed_before_the_length_is_known_merge_to_blake3_hash() {
        // a stream hashes each part without knowing how many follow; once it ends with more
        // than one part, the tree of its final length merges them into the ordinary hash
        for parts in 2..=9u64 {
            for tail in [1u64, 512, 1024] {
                let len = (parts - 1) * 1024 + tail;
                let data = bytes(len as usize);
                let hashes: Vec<PartHash> = data
                    .chunks(1024)
                    .enumerate()
                    .map(|(index, part)| PartTree::hash_subtree(1024, index as u64, part))
                    .collect();
                let tree = PartTree::new(len, 1024).unwrap();
                assert_eq!(tree.finish(&hashes).unwrap(), Blake3Hex::digest(&data));
            }
        }
    }

    #[test]
    fn shapes_that_cannot_merge_are_refused() {
        assert!(PartTree::new(10, 3000).is_err());
        assert!(PartTree::new(10, 512).is_err());
        let tree = PartTree::new(4096, 1024).unwrap();
        let one = tree.hash_part(0, &[0; 1024]);
        assert!(tree.finish(&[one]).is_err());
        let json = serde_json::to_string(&one).unwrap();
        assert_eq!(serde_json::from_str::<PartHash>(&json).unwrap(), one);
    }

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
    }
}

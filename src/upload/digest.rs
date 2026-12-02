//! BLAKE3 of an uploaded object from the upload's own reads: each part buffer is hashed as one
//! subtree of the object's BLAKE3 tree, and the subtrees are merged in the canonical shape
//!
//! BLAKE3 splits an input of `n` bytes at [`left_subtree_len`]`(n)`, the largest power of two
//! below `n` (in whole 1 KiB chunks), and recurses on both sides. With parts of a power-of-two
//! size `S` (at least one chunk), every split point of the whole object is a multiple of `S`,
//! so each part is exactly one subtree: its chaining value comes from a hasher started at the
//! part's object offset ([`HasherExt::set_input_offset`]) and finished with
//! [`HasherExt::finalize_non_root`]. Merging those values with the same recursive split
//! ([`merge_subtrees_non_root`], then [`merge_subtrees_root`] at the top) gives what
//! [`blake3::hash`] gives for the whole object. A left fold would not: it builds a different,
//! unbalanced tree. A one-part object is its own root and is hashed with [`blake3::hash`]
//!
//! [`ChunkedHash`] uses the same trees to hash byte ranges of a file before upload: each range
//! is cut into power-of-two chunks from its own start, the chunks are read and hashed on
//! several threads at once, and each range's chunk values are merged into its BLAKE3 (and, when
//! asked, its chunk CRC-64/NVMEs into the range's CRC)

use std::collections::BTreeMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use blake3::Hasher;
use blake3::hazmat::{
    ChainingValue, HasherExt, Mode, left_subtree_len, merge_subtrees_non_root, merge_subtrees_root,
};
use eyre::{Result, bail};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::checksum::Crc64Nvme;
use crate::types::Blake3Hex;
use crate::upload::file::LocalRange;
use crate::upload::metadata::MetadataName;

/// Inputs below this hash faster on one thread than through rayon's fork-join
const RAYON_MIN: usize = 128 << 10;

/// Whether an upload also computes the object's BLAKE3
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentDigest {
    /// No BLAKE3; integrity rests on the checksum the store verifies
    #[default]
    None,
    /// Hash every part buffer as it is read (no extra read of the file) and return the object's
    /// BLAKE3 in [`crate::upload::UploadReport::blake3`]; multipart uploads then use
    /// power-of-two part sizes
    Report,
    /// Hash the object's bytes before sending it (4 MiB chunks read positionally and hashed on
    /// several threads, overlapped in a plan's hash-ahead stage), attach the 64-hex BLAKE3 as
    /// `x-amz-meta-<key>`, and return it in [`crate::upload::UploadReport::blake3`]
    Metadata {
        /// The user-metadata name (without `x-amz-meta-`), for example `blake3`
        key: MetadataName,
    },
}

impl ContentDigest {
    /// Convenience constructor for [`ContentDigest::Metadata`] from a metadata name
    pub fn metadata(key: &str) -> Result<Self> {
        Ok(Self::Metadata {
            key: MetadataName::new(key)?,
        })
    }

    /// Whether part buffers must be hashed as BLAKE3 subtrees during upload
    pub(crate) fn is_report(&self) -> bool {
        matches!(self, Self::Report)
    }

    /// The metadata key when pre-upload hashing is requested
    pub(crate) fn metadata_key(&self) -> Option<&MetadataName> {
        match self {
            Self::Metadata { key } => Some(key),
            Self::None | Self::Report => None,
        }
    }
}

/// One part's piece of the object's BLAKE3: the chaining value of its subtree, or the root
/// hash itself when the part is the whole object
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct PartHash([u8; 32]);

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
    fn hash_part_rayon(&self, index: u64, bytes: &[u8]) -> PartHash {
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

/// How byte ranges of one file are hashed before upload: cut into chunks of `chunk` bytes from
/// each range's start, read positionally (never mapped, so a file truncated mid-hash is an
/// error rather than a `SIGBUS`) and hashed on up to `readers` threads at once
///
/// Each reader owns one buffer of at most `chunk` bytes, so hashing holds at most
/// `readers × chunk` bytes of buffers however large the file is. The read plan and chunk
/// hashes add about 270 bytes per chunk per range until the ranges are merged (about 70 MiB
/// per TiB hashed in 4 MiB chunks). Ranges whose chunks start at
/// the same file offset share one read: a split range at a multiple of `chunk` is hashed from
/// the same buffers as the whole file's range, so the file is read from disk once
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ChunkedHash {
    chunk: u64,
    readers: NonZeroUsize,
}

/// A byte range [`ChunkedHash::hash_ranges`] hashes, and whether it also takes the range's
/// CRC-64/NVME in the same pass
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HashRange {
    pub(crate) range: LocalRange,
    pub(crate) crc: bool,
}

/// What [`ChunkedHash::hash_ranges`] gives for one [`HashRange`]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RangeDigest {
    pub(crate) blake3: Blake3Hex,
    /// Set exactly when [`HashRange::crc`] asked for it
    pub(crate) crc: Option<Crc64Nvme>,
}

/// One chunk's BLAKE3 subtree hash and, when its range asked, its CRC-64/NVME
type ChunkValue = (PartHash, Option<Crc64Nvme>);

/// A [`ChunkValue`] with its range index and chunk number in that range
type ChunkDigest = (usize, u64, ChunkValue);

/// One positional read and the range chunks hashed from it
struct ChunkRead {
    start: u64,
    len: usize,
    targets: Vec<ChunkTarget>,
}

/// Chunk `part` of range `range`, the first `len` bytes of its read
struct ChunkTarget {
    range: usize,
    part: u64,
    len: usize,
}

/// One reader's chunk hashes, or why it stopped early
enum ReaderRun {
    Done(Vec<ChunkDigest>),
    Stopped,
}

impl ChunkedHash {
    /// 4 MiB chunks on 32 readers: up to 128 MiB of buffers and 32 reads in flight, enough to
    /// keep an NVMe array busy while rayon hashes each chunk on every core (measured on 24
    /// cores against 16 MiB × 16 and 8 MiB × 32, it reads as fast from disk and hashes as fast
    /// from page cache with less memory). 4 MiB divides any split size that is a multiple of
    /// 4 MiB (spark-pm's 24 GiB ranges), so split ranges share the whole file's reads
    pub(crate) const UPLOAD: Self = Self {
        chunk: 4 << 20,
        readers: NonZeroUsize::new(32).expect("non-zero"),
    };

    /// The BLAKE3 of each range of one input, in order, with the CRC-64/NVME of each range that
    /// asks for it; `read` fills a buffer from a file offset and fails if the input is shorter.
    /// Returns `Ok(None)` once `stopped` says so, checked before every chunk
    pub(crate) fn hash_ranges<R, S>(
        &self,
        ranges: &[HashRange],
        read: R,
        stopped: S,
    ) -> Result<Option<Vec<RangeDigest>>>
    where
        R: Fn(&mut [u8], u64) -> Result<()> + Sync,
        S: Fn() -> bool + Sync,
    {
        let local: Vec<LocalRange> = ranges.iter().map(|hashed| hashed.range).collect();
        let trees = local
            .iter()
            .map(|range| PartTree::new(range.len, self.chunk))
            .collect::<Result<Vec<_>>>()?;
        let reads = self.plan_reads(&local, &trees);
        let buf_len = reads.iter().map(|read| read.len).max().unwrap_or(0);
        let next = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let reader = || -> Result<ReaderRun> {
            let mut buf = vec![0u8; buf_len];
            let mut hashes = Vec::new();
            loop {
                if failed.load(Ordering::Acquire) || stopped() {
                    return Ok(ReaderRun::Stopped);
                }
                let Some(chunk) = reads.get(next.fetch_add(1, Ordering::Relaxed)) else {
                    return Ok(ReaderRun::Done(hashes));
                };
                let bytes = &mut buf[..chunk.len];
                if let Err(error) = read(bytes, chunk.start) {
                    failed.store(true, Ordering::Release);
                    return Err(error);
                }
                for target in &chunk.targets {
                    let bytes = &bytes[..target.len];
                    let hash = trees[target.range].hash_part_rayon(target.part, bytes);
                    let crc = ranges[target.range].crc.then(|| Crc64Nvme::of(bytes));
                    hashes.push((target.range, target.part, (hash, crc)));
                }
            }
        };

        let threads = self.readers.get().min(reads.len());
        let runs: Vec<Result<ReaderRun>> = if threads <= 1 {
            // one chunk (or one reader) needs no threads of its own
            vec![reader()]
        } else {
            std::thread::scope(|scope| {
                // a reader the OS cannot start leaves the work to those that did, or to this
                // thread when none did
                let handles: Vec<_> = (0..threads)
                    .map_while(|_| std::thread::Builder::new().spawn_scoped(scope, reader).ok())
                    .collect();
                if handles.is_empty() {
                    return vec![reader()];
                }
                handles
                    .into_iter()
                    .map(|handle| {
                        handle
                            .join()
                            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                    })
                    .collect()
            })
        };

        let mut parts: Vec<Vec<Option<ChunkValue>>> = trees
            .iter()
            .map(|tree| vec![None; usize::try_from(tree.parts()).expect("part count fits usize")])
            .collect();
        let mut stopped_early = false;
        for run in runs {
            match run? {
                ReaderRun::Done(hashes) => {
                    for (range, part, value) in hashes {
                        parts[range][usize::try_from(part).expect("part index fits usize")] =
                            Some(value);
                    }
                }
                ReaderRun::Stopped => stopped_early = true,
            }
        }
        if stopped_early {
            return Ok(None);
        }
        trees
            .iter()
            .zip(&local)
            .zip(parts)
            .map(|((tree, range), chunks)| {
                let chunks = chunks
                    .into_iter()
                    .collect::<Option<Vec<_>>>()
                    .expect("every chunk of every range was read");
                let hashes: Vec<PartHash> = chunks.iter().map(|&(hash, _)| hash).collect();
                // chunks are cut from the range's start, so each is `chunk` bytes but the last
                let crc = chunks
                    .iter()
                    .enumerate()
                    .map(|(part, &(_, crc))| {
                        let from = part as u64 * self.chunk;
                        crc.map(|crc| (crc, (range.len - from).min(self.chunk)))
                    })
                    .try_fold(None, |whole: Option<Crc64Nvme>, chunk| {
                        let (crc, len) = chunk?;
                        Some(Some(match whole {
                            None => crc,
                            Some(before) => before.combine(crc, len),
                        }))
                    })
                    .flatten();
                Ok(RangeDigest {
                    blake3: tree.finish(&hashes)?,
                    crc,
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }

    /// Every range's chunks as reads in file order, one per distinct start offset, each as long
    /// as the longest chunk starting there
    fn plan_reads(&self, ranges: &[LocalRange], trees: &[PartTree]) -> Vec<ChunkRead> {
        let mut reads: BTreeMap<u64, ChunkRead> = BTreeMap::new();
        for (index, (range, tree)) in ranges.iter().zip(trees).enumerate() {
            for part in 0..tree.parts() {
                let from = part * self.chunk;
                let len = usize::try_from((range.len - from).min(self.chunk))
                    .expect("a chunk fits usize");
                let start = range.offset + from;
                let read = reads.entry(start).or_insert_with(|| ChunkRead {
                    start,
                    len: 0,
                    targets: Vec::new(),
                });
                read.len = read.len.max(len);
                read.targets.push(ChunkTarget {
                    range: index,
                    part,
                    len,
                });
            }
        }
        reads.into_values().collect()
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

    fn range(offset: u64, len: u64) -> LocalRange {
        LocalRange { offset, len }
    }

    fn chunked(chunk: u64, readers: usize) -> ChunkedHash {
        ChunkedHash {
            chunk,
            readers: NonZeroUsize::new(readers).unwrap(),
        }
    }

    /// Every other range of `ranges` (the first, third, ...) also asks for its CRC
    fn hash_ranges(ranges: &[LocalRange]) -> Vec<HashRange> {
        ranges
            .iter()
            .enumerate()
            .map(|(index, &range)| HashRange {
                range,
                crc: index % 2 == 0,
            })
            .collect()
    }

    /// Hashes `ranges` of `data` read from memory, failing a read past the end like a shrunk
    /// file
    fn hash_in_memory(hash: ChunkedHash, data: &[u8], ranges: &[LocalRange]) -> Vec<RangeDigest> {
        hash.hash_ranges(
            &hash_ranges(ranges),
            |buf, at| {
                let at = usize::try_from(at).unwrap();
                let Some(bytes) = data.get(at..at + buf.len()) else {
                    bail!("read past the end");
                };
                buf.copy_from_slice(bytes);
                Ok(())
            },
            || false,
        )
        .unwrap()
        .unwrap()
    }

    fn expected(data: &[u8], ranges: &[LocalRange]) -> Vec<RangeDigest> {
        hash_ranges(ranges)
            .iter()
            .map(|hashed| {
                let start = hashed.range.offset as usize;
                let bytes = &data[start..start + hashed.range.len as usize];
                RangeDigest {
                    blake3: Blake3Hex::from_bytes(*blake3::hash(bytes).as_bytes()),
                    crc: hashed.crc.then(|| Crc64Nvme::of(bytes)),
                }
            })
            .collect()
    }

    #[test]
    fn chunked_hashes_equal_blake3_hash_of_each_range() {
        let chunk = 1024u64;
        let data = bytes(40 * 1024 + 700);
        let total = data.len() as u64;
        let cases: Vec<(&str, Vec<LocalRange>)> = vec![
            ("empty input", vec![range(0, 0)]),
            ("single partial chunk", vec![range(0, 700)]),
            ("exactly one chunk", vec![range(0, chunk)]),
            ("one chunk and one byte", vec![range(0, chunk + 1)]),
            ("whole input with an uneven tail", vec![range(0, total)]),
            ("whole input of whole chunks", vec![range(0, 32 * chunk)]),
            (
                "non-zero aligned offset",
                vec![range(8 * chunk, 13 * chunk + 5)],
            ),
            (
                "non-zero misaligned offset",
                vec![range(777, 9 * chunk + 3)],
            ),
            (
                // a split file: the whole-file range and its contiguous split ranges, which
                // share reads at their aligned offsets
                "split file",
                vec![
                    range(0, total),
                    range(0, 16 * chunk),
                    range(16 * chunk, 16 * chunk),
                    range(32 * chunk, total - 32 * chunk),
                ],
            ),
            (
                "empty range inside a split file",
                vec![range(0, total), range(4 * chunk, 0), range(5 * chunk, 1)],
            ),
        ];
        for (name, ranges) in cases {
            for readers in [1, 3, 16] {
                assert_eq!(
                    hash_in_memory(chunked(chunk, readers), &data, &ranges),
                    expected(&data, &ranges),
                    "{name} with {readers} readers"
                );
            }
        }
    }

    #[test]
    fn chunks_large_enough_for_rayon_hash_to_blake3_hash() {
        // 256 KiB chunks go through `update_rayon`, at a subtree offset and as a lone root
        let chunk = 256 << 10;
        let data = bytes(5 * chunk as usize + 12_345);
        let total = data.len() as u64;
        let ranges = [
            range(0, total),
            range(0, chunk),
            range(chunk, 2 * chunk),
            range(3 * chunk, total - 3 * chunk),
        ];
        assert_eq!(
            hash_in_memory(chunked(chunk, 4), &data, &ranges),
            expected(&data, &ranges)
        );
    }

    #[test]
    fn aligned_split_ranges_share_the_whole_files_reads() {
        let hash = chunked(1024, 4);
        let ranges = [
            range(0, 10 * 1024 + 9),
            range(0, 4 * 1024),
            range(4 * 1024, 6 * 1024 + 9),
        ];
        let trees: Vec<PartTree> = ranges
            .iter()
            .map(|r| PartTree::new(r.len, 1024).unwrap())
            .collect();
        let reads = hash.plan_reads(&ranges, &trees);
        // 11 chunks of the file, each read once for both of its ranges
        assert_eq!(reads.len(), 11);
        assert!(reads.iter().all(|read| read.targets.len() == 2));
        assert_eq!(reads.last().unwrap().len, 9);
    }

    #[test]
    fn a_short_input_fails_and_a_stop_returns_none() {
        let data = bytes(8 * 1024);
        let hash = chunked(1024, 4);
        let short = hash.hash_ranges(
            &hash_ranges(&[range(0, 9 * 1024)]),
            |buf, at| {
                let at = usize::try_from(at).unwrap();
                let Some(bytes) = data.get(at..at + buf.len()) else {
                    bail!("read past the end");
                };
                buf.copy_from_slice(bytes);
                Ok(())
            },
            || false,
        );
        assert!(format!("{:#}", short.unwrap_err()).contains("past the end"));

        // stop after a few chunks: the readers finish the chunk in hand and return nothing
        let reads = AtomicUsize::new(0);
        let stopped = hash
            .hash_ranges(
                &hash_ranges(&[range(0, 8 * 1024)]),
                |buf, _| {
                    reads.fetch_add(1, Ordering::Relaxed);
                    buf.fill(0);
                    Ok(())
                },
                || reads.load(Ordering::Relaxed) >= 2,
            )
            .unwrap();
        assert!(stopped.is_none());
        assert!(reads.load(Ordering::Relaxed) < 8);
    }
}

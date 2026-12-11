//! BLAKE3 for uploads: whether an upload computes one ([`ContentDigest`]), and
//! [`ChunkedHash`], which hashes byte ranges of a file before upload: each range is cut into
//! power-of-two chunks from its own start, the chunks are read and hashed on several threads at
//! once, and each range's chunk values are merged into its BLAKE3 with [`PartTree`] (and, when
//! asked, its chunk checksums into the range's CRC)

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use eyre::Result;
use serde::{Deserialize, Serialize};

use super::ChecksumMode;
use crate::checksum::{Crc32c, Crc64Nvme};
pub(crate) use crate::digest::{PartHash, PartTree};
use crate::types::Blake3Hex;
use crate::upload::file::LocalRange;
use crate::upload::metadata::MetadataName;

/// The checksum requested for an upload or a hash pass
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum UploadChecksum {
    /// No checksum
    None,
    /// S3 full-object checksum
    Crc64Nvme,
    /// Google Cloud Storage full-object checksum
    Crc32c,
}

impl From<ChecksumMode> for UploadChecksum {
    fn from(value: ChecksumMode) -> Self {
        match value {
            ChecksumMode::None => Self::None,
            ChecksumMode::Crc64Nvme => Self::Crc64Nvme,
        }
    }
}
impl UploadChecksum {
    fn compute(self, bytes: &[u8]) -> RangeChecksum {
        match self {
            Self::None => RangeChecksum::None,
            Self::Crc64Nvme => RangeChecksum::Nvme(Crc64Nvme::of(bytes)),
            Self::Crc32c => RangeChecksum::Castagnoli(Crc32c::of(bytes)),
        }
    }
}

/// The checksum of exactly one contiguous range
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangeChecksum {
    /// No checksum requested
    None,
    /// CRC-64/NVME
    Nvme(Crc64Nvme),
    /// CRC-32C
    Castagnoli(Crc32c),
}
impl RangeChecksum {
    fn combine(self, next: Self, len: u64) -> Result<Self> {
        Ok(match (self, next) {
            (Self::None, Self::None) => Self::None,
            (Self::Nvme(a), Self::Nvme(b)) => Self::Nvme(a.combine(b, len)),
            (Self::Castagnoli(a), Self::Castagnoli(b)) => Self::Castagnoli(a.combine(b, len)),
            _ => eyre::bail!("inconsistent checksum algorithms within one range"),
        })
    }
}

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
    hashing: ChunkHashing,
}

/// Where each chunk read is hashed
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChunkHashing {
    /// Spread across rayon's global pool from the reader; the caller must not be a rayon
    /// worker, since it blocks on readers that wait for that pool
    Rayon,
    /// On the reader thread that read it, so the readers are the parallelism and hashing never
    /// waits on rayon's pool (safe to call from inside a rayon task); only file hashing uses
    /// it, which the `mmap` feature replaces
    #[cfg(any(not(feature = "mmap"), test))]
    OnReader,
}

/// A byte range [`ChunkedHash::hash_ranges`] hashes, and whether it also takes the range's
/// provider checksum in the same pass
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HashRange {
    pub(crate) range: LocalRange,
    pub(crate) crc: UploadChecksum,
}

/// What [`ChunkedHash::hash_ranges`] gives for one [`HashRange`]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RangeDigest {
    pub(crate) blake3: Blake3Hex,
    /// Set exactly when [`HashRange::crc`] asked for it
    pub(crate) crc: RangeChecksum,
}

/// One chunk's BLAKE3 subtree hash and, when its range asked, its provider checksum
type ChunkValue = (PartHash, RangeChecksum);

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
    /// 4 MiB (such as 24 GiB ranges), so split ranges share the whole file's reads
    pub(crate) const UPLOAD: Self = Self {
        chunk: 4 << 20,
        readers: NonZeroUsize::new(32).expect("non-zero"),
        hashing: ChunkHashing::Rayon,
    };

    /// 4 MiB chunks on 32 readers, each hashing its own chunks: a library call such as
    /// [`crate::digest::blake3_file`] may run on a rayon worker, where blocking on readers that
    /// wait for the same pool could deadlock. From disk it reads as fast as a memory map; from
    /// page cache the 32 readers hash on every core
    #[cfg(any(not(feature = "mmap"), test))]
    pub(crate) const FILE: Self = Self {
        chunk: 4 << 20,
        readers: NonZeroUsize::new(32).expect("non-zero"),
        hashing: ChunkHashing::OnReader,
    };

    /// The BLAKE3 of each range of one input, in order, with the checksum of each range that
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
                    let tree = &trees[target.range];
                    let hash = match self.hashing {
                        ChunkHashing::Rayon => tree.hash_part_rayon(target.part, bytes),
                        #[cfg(any(not(feature = "mmap"), test))]
                        ChunkHashing::OnReader => tree.hash_part(target.part, bytes),
                    };
                    let crc = ranges[target.range].crc.compute(bytes);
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
                let crc = chunks.iter().enumerate().skip(1).try_fold(
                    chunks[0].1,
                    |whole, (part, &(_, crc))| {
                        let from = part as u64 * self.chunk;
                        whole.combine(crc, (range.len - from).min(self.chunk))
                    },
                )?;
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
    use eyre::bail;

    use super::*;

    fn bytes(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 251) as u8).collect()
    }

    fn range(offset: u64, len: u64) -> LocalRange {
        LocalRange { offset, len }
    }

    fn chunked(chunk: u64, readers: usize) -> ChunkedHash {
        ChunkedHash {
            chunk,
            readers: NonZeroUsize::new(readers).unwrap(),
            hashing: ChunkHashing::Rayon,
        }
    }

    /// Rotate through both checksums and the hash-only mode
    fn hash_ranges(ranges: &[LocalRange]) -> Vec<HashRange> {
        ranges
            .iter()
            .enumerate()
            .map(|(index, &range)| HashRange {
                range,
                crc: match index % 3 {
                    0 => UploadChecksum::Crc64Nvme,
                    1 => UploadChecksum::Crc32c,
                    _ => UploadChecksum::None,
                },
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
                    crc: hashed.crc.compute(bytes),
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

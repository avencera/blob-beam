//! Bounded-memory positional writes into `<dest>.blob-beam.part`
//!
//! Network bytes are copied into aligned buffers from the fetcher's [`BufferPool`] and written
//! with `pwrite` on the blocking pool, so disk I/O never stalls a network read; the pool's
//! budget bounds the buffers being filled or written across every file. A writer takes a buffer
//! only while its request holds a connection, and [`ChunkWriter::park`] hands it to a write
//! before the connection goes back, so a writer waiting to reconnect holds no pool memory and
//! the buffers of the requests on the wire always find room as earlier writes land.
//!
//! # Direct writes
//!
//! With [`Sink::Direct`], writes go through a second descriptor opened with `O_DIRECT` (Linux)
//! or `F_NOCACHE` (macOS), around the page cache: many range workers writing one large file
//! through the cache contend on its mapping lock while inserting pages that are only dropped
//! again. A direct write starts on an aligned offset and covers whole aligned blocks, so a
//! writer submits only the aligned prefix of what it holds and carries the rest (less than one
//! block) into its next buffer. The file's unaligned last block is the only one written through
//! the page cache, by the locked descriptor, so no direct write ever overlaps a cached page. A
//! direct write the file system refuses (`EINVAL`) is written again through the cache.
//!
//! # Hashing
//!
//! A writer given a BLAKE3 hasher feeds it every byte it accepts, in order, on the blocking
//! pool just before each write, so a chunk's hash is ready when its last write lands and the
//! file is never read back to check it. The hasher travels with each write and comes back once
//! it has hashed, so hashing one buffer overlaps the network filling the next

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::checksum::Crc32c;
use blake3::Hasher;
use bytes::Bytes;
use eyre::Result;
use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinHandle;

use crate::cache::drop_page_cache;
use crate::direct::{Access, DirectAlign, direct_align, open_direct, same_file};
use crate::engine::WriteMode;
use crate::pool::{BUFFER_ALIGN, BufferPool, PoolBuffer};
use crate::workfile::{LockedFile, open_locked};

/// Writes one file can have in flight; [`PartFile::quiesce`] takes them all to wait for the rest
const MAX_IN_FLIGHT: u32 = 1 << 16;

/// The locked `.blob-beam.part` file shared by every range worker of one download
#[derive(Debug)]
pub(crate) struct PartFile {
    /// The locked descriptor, which writes through the page cache
    file: Arc<LockedFile>,
    /// A descriptor on the same file that writes around the page cache, when the file system
    /// allows it and the download asked for it
    direct: Option<DirectFile>,
    pool: BufferPool,
    /// One permit per write submitted to the blocking pool and not yet landed
    in_flight: Arc<Semaphore>,
    /// Serializes buffered `pwrite` calls on this file so concurrent range workers do not
    /// contend on the kernel's exclusive per-inode write lock (`i_rwsem` on Linux `tmpfs`/ext4)
    buffered_write: Arc<Semaphore>,
    /// Whether any write has landed, and whether any went around the page cache
    wrote: Arc<Wrote>,
}

/// What this run's writes to a file have done so far
#[derive(Debug, Default)]
struct Wrote {
    any: AtomicBool,
    direct: AtomicBool,
}

#[derive(Debug)]
struct DirectFile {
    file: Arc<File>,
    align: DirectAlign,
}

/// Where a writer's bytes go
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Sink {
    /// Through the page cache
    Buffered,
    /// Around it, in blocks of this alignment; only for files with a direct descriptor
    Direct(DirectAlign),
}

impl PartFile {
    /// Opens and locks `path` without truncating it, so a resume can inspect it first; fails
    /// at once while another download holds it. With `direct`, also opens the descriptor for
    /// [`Sink::Direct`] writes, when the file system reports a direct-I/O alignment and allows
    /// one; [`PartFile::direct_align`] says whether it did
    pub(crate) fn lock(path: &Path, pool: BufferPool, direct: bool) -> Result<Self> {
        let file = open_locked(path, "download of the same file")?;
        let direct = direct.then(|| open_direct_writer(&file, path)).flatten();
        Ok(Self {
            file: Arc::new(file),
            direct,
            pool,
            in_flight: Arc::new(Semaphore::new(MAX_IN_FLIGHT as usize)),
            buffered_write: Arc::new(Semaphore::new(1)),
            wrote: Arc::default(),
        })
    }

    /// How this run's writes to the file went: around the page cache if any did, through it
    /// if all did, and `None` when nothing was written (a resume that found every chunk done)
    pub(crate) fn written_mode(&self) -> Option<WriteMode> {
        if self.wrote.direct.load(Ordering::Relaxed) {
            Some(WriteMode::Direct)
        } else if self.wrote.any.load(Ordering::Relaxed) {
            Some(WriteMode::Buffered)
        } else {
            None
        }
    }

    /// The alignment of direct writes, when this file has a direct descriptor
    pub(crate) fn direct_align(&self) -> Option<DirectAlign> {
        self.direct.as_ref().map(|direct| direct.align)
    }

    /// The current length
    pub(crate) fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    /// Throws away the contents and pre-sizes the file to `size` when known; callers
    /// [`quiesce`](Self::quiesce) first so no earlier write lands afterwards
    pub(crate) fn reset(&self, size: Option<u64>) -> io::Result<()> {
        self.file.set_len(0)?;
        if let Some(size) = size {
            self.file.set_len(size)?;
        }
        Ok(())
    }

    /// Waits until every write submitted so far, by any writer, has landed
    pub(crate) async fn quiesce(&self) {
        // the semaphore is never closed, so this only waits
        let _all = self.in_flight.acquire_many(MAX_IN_FLIGHT).await;
    }

    /// Flushes written data to disk
    pub(crate) async fn sync(&self) -> io::Result<()> {
        let file = self.file.clone();
        tokio::task::spawn_blocking(move || file.sync_data())
            .await
            .map_err(io::Error::other)?
    }

    /// Truncates or extends the file to `size`
    pub(crate) fn set_len(&self, size: u64) -> io::Result<()> {
        self.file.set_len(size)
    }

    /// Asks the kernel to drop cached pages of `[offset, offset + len)`; `len == 0` means to the end
    pub(crate) fn drop_cache(&self, offset: u64, len: u64) {
        drop_page_cache(&self.file, offset, len);
    }

    /// A writer for consecutive bytes starting at `offset`, in buffers of about `coalesce`
    /// bytes, feeding `hasher` (when given) every byte it accepts; a [`Sink::Direct`] writer
    /// must start on an aligned offset, and its unaligned remainder is written through the cache
    /// when it finishes
    pub(crate) fn writer(
        &self,
        offset: u64,
        coalesce: usize,
        sink: Sink,
        hasher: ChunkHasher,
    ) -> ChunkWriter<'_> {
        let block = match sink {
            Sink::Direct(align) => {
                debug_assert!(
                    self.direct.is_some(),
                    "a direct sink needs a direct descriptor"
                );
                debug_assert_eq!(offset % align.get(), 0, "direct writes start aligned");
                usize::try_from(align.get()).unwrap_or(BUFFER_ALIGN)
            }
            Sink::Buffered => 1,
        };
        ChunkWriter {
            part: self,
            sink,
            buffer_len: coalesce.max(1).next_multiple_of(block.max(BUFFER_ALIGN)),
            buffer: None,
            filled: 0,
            carry: Vec::new(),
            next_offset: offset,
            pending: Vec::new(),
            hasher: hasher.slot(),
        }
    }
}

/// The descriptor for direct writes to `file`: on the file system's alignment, the same file
fn open_direct_writer(file: &File, path: &Path) -> Option<DirectFile> {
    let align = direct_align(path)?;
    let direct = open_direct(file, path, Access::Write).ok()?;
    same_file(file, &direct).ok()?.then(|| DirectFile {
        file: Arc::new(direct),
        align,
    })
}

/// Hash state handed from one write to the next in file order
pub(crate) struct ChunkHasher {
    pub(crate) blake3: Option<Hasher>,
    pub(crate) crc: Option<Crc32c>,
}

impl ChunkHasher {
    pub(crate) fn new(blake3: Option<Hasher>, gcs: bool) -> Self {
        Self {
            blake3,
            crc: gcs.then(Crc32c::default),
        }
    }

    fn slot(self) -> Option<HasherSlot> {
        (self.blake3.is_some() || self.crc.is_some()).then(|| HasherSlot::Idle(Box::new(self)))
    }

    pub(crate) fn update(&mut self, data: &[u8]) {
        if let Some(hasher) = &mut self.blake3 {
            hasher.update(data);
        }
        if let Some(crc) = &mut self.crc {
            *crc = crc.combine(Crc32c::of(data), data.len() as u64);
        }
    }
}

/// A writer's hasher: in hand, or out with a write that is hashing its buffer
enum HasherSlot {
    Idle(Box<ChunkHasher>),
    Busy(oneshot::Receiver<Box<ChunkHasher>>),
}

/// Copies one range's bytes into pool buffers and submits them as positional writes
pub(crate) struct ChunkWriter<'a> {
    part: &'a PartFile,
    sink: Sink,
    buffer_len: usize,
    /// The buffer being filled and how much of it is; it starts at `next_offset - filled`
    buffer: Option<PoolBuffer>,
    filled: usize,
    /// Accepted bytes held outside the pool between requests: a direct writer's unaligned
    /// remainder, which goes in front of its next buffer or is written when it finishes
    carry: Vec<u8>,
    /// The offset just past every byte accepted so far (held or submitted)
    next_offset: u64,
    pending: Vec<JoinHandle<io::Result<()>>>,
    hasher: Option<HasherSlot>,
}

impl ChunkWriter<'_> {
    /// The offset the next accepted byte goes to
    pub(crate) fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// Accepts bytes, submitting a write whenever a buffer fills; waits for pool memory when
    /// every buffer is taken
    pub(crate) async fn push(&mut self, mut data: &[u8]) -> io::Result<()> {
        self.next_offset += data.len() as u64;
        while !data.is_empty() {
            let mut buffer = match self.buffer.take() {
                Some(buffer) => buffer,
                None => {
                    let mut buffer = self
                        .part
                        .pool
                        .acquire_capped(self.buffer_len as u64, None)
                        .await
                        .map_err(io::Error::other)?;
                    // a direct writer's remainder from its last request goes first
                    buffer.copy_in(0, &self.carry);
                    self.filled = self.carry.len();
                    self.carry.clear();
                    buffer
                }
            };
            let take = (self.buffer_len - self.filled).min(data.len());
            buffer.copy_in(self.filled, &data[..take]);
            self.filled += take;
            data = &data[take..];
            if self.filled == self.buffer_len {
                self.filled = 0;
                buffer.truncate(self.buffer_len);
                let offset = self.next_offset - data.len() as u64 - self.buffer_len as u64;
                self.submit(buffer.freeze(), offset, self.sink).await?;
            } else {
                self.buffer = Some(buffer);
            }
        }
        Ok(())
    }

    /// Hands the buffer being filled to a write before its request lets the connection go:
    /// everything for a buffered writer, the aligned prefix for a direct one, whose remainder
    /// is carried outside the pool until the next request or [`ChunkWriter::finish`]
    pub(crate) async fn park(&mut self) -> io::Result<()> {
        let Some(mut buffer) = self.buffer.take() else {
            return Ok(());
        };
        let filled = std::mem::take(&mut self.filled);
        let start = self.next_offset - filled as u64;
        let submit = match self.sink {
            Sink::Buffered => filled,
            Sink::Direct(align) => {
                usize::try_from(align.floor(filled as u64)).expect("within the buffer")
            }
        };
        buffer.truncate(filled);
        let bytes = buffer.freeze();
        self.carry.extend_from_slice(&bytes[submit..]);
        if submit > 0 {
            self.submit(bytes.slice(..submit), start, self.sink).await?;
        }
        Ok(())
    }

    /// Hashes `data` (when this writer hashes) and writes it at `offset` on the blocking pool
    async fn submit(&mut self, data: Bytes, offset: u64, sink: Sink) -> io::Result<()> {
        let in_flight = self
            .part
            .in_flight
            .clone()
            .acquire_owned()
            .await
            .map_err(io::Error::other)?;
        let hasher = match self.hasher.take() {
            None => None,
            Some(slot) => {
                let hasher = take_hasher(slot).await?;
                let (back, slot) = oneshot::channel();
                self.hasher = Some(HasherSlot::Busy(slot));
                Some((hasher, back))
            }
        };
        let buffered = self.part.file.clone();
        let wrote = self.part.wrote.clone();
        let direct = match sink {
            Sink::Direct(_) => self.part.direct.as_ref().map(|direct| direct.file.clone()),
            Sink::Buffered => None,
        };
        if let Some(direct) = direct {
            self.pending.push(tokio::task::spawn_blocking(move || {
                if let Some((mut hasher, back)) = hasher {
                    hasher.update(&data);
                    // the writer may be gone after a failed request; its hash goes with it
                    let _ = back.send(hasher);
                }
                let result = match direct.write_all_at(&data, offset) {
                    Ok(()) => {
                        wrote.direct.store(true, Ordering::Relaxed);
                        Ok(())
                    }
                    // a file system that refuses this direct write takes it through the cache;
                    // no direct write ever covers these bytes again unless this range is
                    // fetched again, and a direct write first drops any cached page it covers
                    Err(err) if err.raw_os_error() == Some(libc::EINVAL) => {
                        buffered.write_all_at(&data, offset)
                    }
                    Err(err) => Err(err),
                };
                if result.is_ok() {
                    wrote.any.store(true, Ordering::Relaxed);
                }
                // the handles go before the in-flight permit: once `quiesce` returns, no write
                // still holds the locked file open, so a download that gives up releases its lock
                // at once
                drop((buffered, direct, data));
                drop(in_flight);
                result
            }));
        } else {
            let buffered_write = self.part.buffered_write.clone();
            self.pending.push(tokio::spawn(async move {
                // declare `in_flight` first so `buffered` drops before it if this task exits early
                let in_flight = in_flight;
                let buffered = buffered;
                let data = if let Some((mut hasher, back)) = hasher {
                    tokio::task::spawn_blocking(move || {
                        hasher.update(&data);
                        // the writer may be gone after a failed request; its hash goes with it
                        let _ = back.send(hasher);
                        data
                    })
                    .await
                    .map_err(io::Error::other)?
                } else {
                    data
                };
                let write_permit = buffered_write
                    .acquire_owned()
                    .await
                    .map_err(io::Error::other)?;
                tokio::task::spawn_blocking(move || {
                    let result = buffered.write_all_at(&data, offset);
                    if result.is_ok() {
                        wrote.any.store(true, Ordering::Relaxed);
                    }
                    drop((buffered, data));
                    drop(write_permit);
                    drop(in_flight);
                    result
                })
                .await
                .map_err(io::Error::other)?
            }));
        }
        // reap finished writes so the list stays short on long ranges
        if self.pending.len() >= 16 {
            let (done, running): (Vec<_>, Vec<_>) =
                self.pending.drain(..).partition(JoinHandle::is_finished);
            self.pending = running;
            for handle in done {
                handle.await.map_err(io::Error::other)??;
            }
        }
        Ok(())
    }

    /// Waits for this writer's submitted writes, returning the first failure
    pub(crate) async fn settle(&mut self) -> io::Result<()> {
        let mut first = Ok(());
        for handle in self.pending.drain(..) {
            let result = handle.await.map_err(io::Error::other).and_then(|done| done);
            if first.is_ok() {
                first = result;
            }
        }
        first
    }

    /// Drops held bytes, waits for submitted writes, and continues at `offset` with a fresh
    /// `hasher`
    pub(crate) async fn rewind(&mut self, offset: u64, hasher: ChunkHasher) -> io::Result<()> {
        self.buffer = None;
        self.filled = 0;
        self.carry.clear();
        let settled = self.settle().await;
        // a hash still running belongs to the bytes thrown away
        self.hasher = hasher.slot();
        settled?;
        self.next_offset = offset;
        Ok(())
    }

    /// Submits the rest (a direct writer's unaligned remainder through the cache), waits for
    /// every write of this range to land, and returns the hasher once it has hashed every byte
    pub(crate) async fn finish(mut self) -> io::Result<ChunkHasher> {
        let mut result = self.park().await;
        if result.is_ok() && !self.carry.is_empty() {
            let carry = Bytes::from(std::mem::take(&mut self.carry));
            let offset = self.next_offset - carry.len() as u64;
            result = self.submit(carry, offset, Sink::Buffered).await;
        }
        let settled = self.settle().await;
        result.and(settled)?;
        match self.hasher.take() {
            None => Ok(ChunkHasher::new(None, false)),
            Some(slot) => Ok(*take_hasher(slot).await?),
        }
    }
}

/// The hasher, once the write that took it has hashed its buffer
async fn take_hasher(slot: HasherSlot) -> io::Result<Box<ChunkHasher>> {
    match slot {
        HasherSlot::Idle(hasher) => Ok(hasher),
        HasherSlot::Busy(back) => back
            .await
            .map_err(|_| io::Error::other("a write's hashing task failed")),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[tokio::test]
    async fn concurrent_buffered_writers_serialize_pwrite_and_preserve_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.part");
        let chunk = 64 * 1024usize;
        let chunks = 16usize;
        let total = (chunk * chunks) as u64;
        let pool = BufferPool::new(total);
        let part = Arc::new(PartFile::lock(&path, pool, false).unwrap());
        part.reset(Some(total)).unwrap();

        let mut handles = Vec::new();
        for i in 0..chunks {
            let part = part.clone();
            handles.push(tokio::spawn(async move {
                let payload = vec![(i as u8).wrapping_mul(17).wrapping_add(3); chunk];
                let mut writer = part.writer(
                    (i * chunk) as u64,
                    16 * 1024,
                    Sink::Buffered,
                    ChunkHasher::new(Some(Hasher::new()), true),
                );
                writer.push(&payload[..20_000]).await.unwrap();
                writer.push(&payload[20_000..]).await.unwrap();
                let hashed = writer.finish().await.unwrap();
                assert_eq!(hashed.blake3.unwrap().finalize(), blake3::hash(&payload));
                assert_eq!(hashed.crc.unwrap(), Crc32c::of(&payload));
                (i, payload)
            }));
        }

        let mut expected = vec![0u8; chunk * chunks];
        for handle in handles {
            let (i, payload) = handle.await.unwrap();
            expected[i * chunk..(i + 1) * chunk].copy_from_slice(&payload);
        }
        part.quiesce().await;
        assert_eq!(part.written_mode(), Some(WriteMode::Buffered));
        assert_eq!(std::fs::read(&path).unwrap(), expected);
    }
}

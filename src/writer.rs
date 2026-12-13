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

use std::cmp::Ordering as CmpOrdering;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::checksum::Crc32c;
use blake3::Hasher;
use bytes::Bytes;
use eyre::Result;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinHandle;

use crate::cache::drop_page_cache;
use crate::direct::{Access, DirectAlign, direct_align, open_direct, same_file};
use crate::engine::WriteMode;
use crate::pool::{BUFFER_ALIGN, BufferPool, PoolBuffer};
use crate::workfile::{LockedFile, open_locked};

/// Writes one file can have in flight; [`PartFile::quiesce`] takes them all to wait for the rest
const MAX_IN_FLIGHT: u32 = 1 << 16;

/// Largest buffer coalesced per buffered `pwrite` so buffers passed to [`BufferedQueue::drain`]
/// stay hot in L2/L3 cache across cores; direct (`O_DIRECT`) writes keep the caller's full
/// `write_buffer`
const BUFFERED_WRITE_MAX: usize = 512 * 1024;

/// Maximum queued buffered write-ahead per file (in `BUFFER_ALIGN` pages), so one slow buffered
/// inode cannot hoard the fetcher's shared [`BufferPool`] or leave a long drain tail
const BUFFERED_QUEUE_BYTES: usize = 8 * 1024 * 1024;
const BUFFERED_QUEUE_PAGES: u32 = (BUFFERED_QUEUE_BYTES / BUFFER_ALIGN) as u32;

fn buffered_pages(len: usize) -> u32 {
    let pages = len.div_ceil(BUFFER_ALIGN).max(1);
    u32::try_from(pages)
        .unwrap_or(BUFFERED_QUEUE_PAGES)
        .min(BUFFERED_QUEUE_PAGES)
}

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
    /// Bounds queued buffered writes per file before submitting to [`Self::buffered_queue`]
    buffered_slots: Arc<Semaphore>,
    /// Self-draining serial writer for buffered `pwrite` calls on this file, avoiding kernel
    /// `i_rwsem` contention across threads and per-buffer blocking-thread hops
    buffered_queue: Arc<BufferedQueue>,
    /// Whether any write has landed, and whether any went around the page cache
    wrote: Arc<Wrote>,
}

/// One queued buffered write drained by [`BufferedQueue`]
struct BufferedWrite {
    offset: u64,
    seq: u64,
    data: Bytes,
    reply: oneshot::Sender<io::Result<()>>,
    /// Released after `data` drops so pool memory returns before another write queues
    slot: OwnedSemaphorePermit,
    /// Released only after the writer drops its handle to the locked file
    in_flight: OwnedSemaphorePermit,
}

impl PartialEq for BufferedWrite {
    fn eq(&self, other: &Self) -> bool {
        self.offset == other.offset && self.seq == other.seq
    }
}

impl Eq for BufferedWrite {}

impl PartialOrd for BufferedWrite {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for BufferedWrite {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        // min-heap by file offset (then FIFO sequence) for sequential page-cache locality
        other
            .offset
            .cmp(&self.offset)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

#[derive(Default)]
struct BufferedQueueState {
    running: bool,
    next_seq: u64,
    pending: BinaryHeap<BufferedWrite>,
}

/// Drains buffered writes for one [`PartFile`] sequentially on a single blocking worker while
/// queued writes exist, then exits so idle files hold no blocking thread or file handle
#[derive(Default)]
struct BufferedQueue {
    state: Mutex<BufferedQueueState>,
}

impl std::fmt::Debug for BufferedQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BufferedQueue").finish_non_exhaustive()
    }
}

impl BufferedQueue {
    fn enqueue(
        self: &Arc<Self>,
        file: Arc<LockedFile>,
        wrote: Arc<Wrote>,
        mut write: BufferedWrite,
    ) {
        let start = {
            let mut state = self.state.lock().expect("buffered queue lock");
            write.seq = state.next_seq;
            state.next_seq = write.seq.wrapping_add(1);
            state.pending.push(write);
            if state.running {
                false
            } else {
                state.running = true;
                true
            }
        };
        if start {
            let queue = self.clone();
            tokio::task::spawn_blocking(move || queue.drain(file, wrote));
        }
    }

    fn drain(self: Arc<Self>, file: Arc<LockedFile>, wrote: Arc<Wrote>) {
        // if a write ever panicked, clear `running` and drop pending replies so `settle` and
        // `quiesce` fail cleanly instead of hanging
        struct DrainGuard<'a> {
            queue: &'a BufferedQueue,
            armed: bool,
        }
        impl Drop for DrainGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let drained = {
                        let mut state = self
                            .queue
                            .state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        state.running = false;
                        std::mem::take(&mut state.pending)
                    };
                    drop(drained);
                }
            }
        }

        // declare `last_in_flight` before `file` so `file` drops first even on unwind; once
        // `PartFile::quiesce` returns, no drain task still holds the locked file open
        let mut last_in_flight: Option<OwnedSemaphorePermit> = None;
        let file = file;
        let mut guard = DrainGuard {
            queue: &self,
            armed: true,
        };
        loop {
            let next = {
                let mut state = self.state.lock().expect("buffered queue lock");
                match state.pending.pop() {
                    Some(write) => Some(write),
                    None => {
                        state.running = false;
                        guard.armed = false;
                        None
                    }
                }
            };
            let Some(write) = next else {
                drop(file);
                drop(last_in_flight);
                return;
            };
            // drop the previous write's permit now that this write's permit keeps quiesce waiting
            drop(last_in_flight);
            let result = file.write_all_at(&write.data, write.offset);
            if result.is_ok() {
                wrote.any.store(true, Ordering::Relaxed);
            }
            // release pool memory first, then the per-file queue slot, then notify the writer
            drop(write.data);
            drop(write.slot);
            let _ = write.reply.send(result);
            last_in_flight = Some(write.in_flight);
        }
    }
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
            buffered_slots: Arc::new(Semaphore::new(BUFFERED_QUEUE_PAGES as usize)),
            buffered_queue: Arc::default(),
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
        let (buffer_len, hasher, inline_crc) = match sink {
            Sink::Direct(align) => {
                debug_assert!(
                    self.direct.is_some(),
                    "a direct sink needs a direct descriptor"
                );
                debug_assert_eq!(offset % align.get(), 0, "direct writes start aligned");
                let block = usize::try_from(align.get()).unwrap_or(BUFFER_ALIGN);
                let len = coalesce.max(1).next_multiple_of(block.max(BUFFER_ALIGN));
                (len, hasher.slot(), None)
            }
            Sink::Buffered => {
                let len = coalesce
                    .clamp(1, BUFFERED_WRITE_MAX)
                    .next_multiple_of(BUFFER_ALIGN);
                let (hasher, inline_crc) = split_buffered_hasher(hasher);
                (len, hasher, inline_crc)
            }
        };
        ChunkWriter {
            part: self,
            sink,
            buffer_len,
            buffer: None,
            filled: 0,
            carry: Vec::new(),
            next_offset: offset,
            pending: Vec::new(),
            hasher,
            inline_crc,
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

/// Keeps hardware-accelerated CRC32C inline on L1-hot slices when a buffered writer has no
/// BLAKE3 digest to compute, avoiding a `spawn_blocking` hop per buffer
fn split_buffered_hasher(hasher: ChunkHasher) -> (Option<HasherSlot>, Option<Crc32c>) {
    if hasher.blake3.is_none() {
        (None, hasher.crc)
    } else {
        (hasher.slot(), None)
    }
}

/// A submitted write awaiting completion
enum PendingWrite {
    Direct(JoinHandle<io::Result<()>>),
    Buffered(oneshot::Receiver<io::Result<()>>),
}

impl PendingWrite {
    async fn finish(self) -> io::Result<()> {
        match self {
            Self::Direct(handle) => handle.await.map_err(io::Error::other)?,
            Self::Buffered(reply) => reply
                .await
                .map_err(|_| io::Error::other("a buffered write task failed"))?,
        }
    }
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
    pending: Vec<PendingWrite>,
    hasher: Option<HasherSlot>,
    /// Inline CRC32C computed as bytes are copied in, used for buffered writers without BLAKE3
    inline_crc: Option<Crc32c>,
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
            let slice = &data[..take];
            buffer.copy_in(self.filled, slice);
            if let Some(crc) = &mut self.inline_crc {
                *crc = crc.combine(Crc32c::of(slice), take as u64);
            }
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
        let direct = match sink {
            Sink::Direct(_) => self.part.direct.as_ref().map(|direct| direct.file.clone()),
            Sink::Buffered => None,
        };
        // bound queued buffered writes per file before taking an in-flight permit or hashing
        let buffered_slot = if direct.is_none() {
            Some(
                self.part
                    .buffered_slots
                    .clone()
                    .acquire_many_owned(buffered_pages(data.len()))
                    .await
                    .map_err(io::Error::other)?,
            )
        } else {
            None
        };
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
        if let Some(direct) = direct {
            self.pending
                .push(PendingWrite::Direct(tokio::task::spawn_blocking(
                    move || {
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
                    },
                )));
        } else {
            let slot = buffered_slot.expect("buffered write holds a queue slot");
            let queue = self.part.buffered_queue.clone();
            let (reply_tx, reply_rx) = oneshot::channel();
            if let Some((mut hasher, back)) = hasher {
                tokio::task::spawn_blocking(move || {
                    // declare `in_flight` before `buffered` so `buffered` drops first on unwind
                    let in_flight = in_flight;
                    let buffered = buffered;
                    hasher.update(&data);
                    // the writer may be gone after a failed request; its hash goes with it
                    let _ = back.send(hasher);
                    queue.enqueue(
                        buffered,
                        wrote,
                        BufferedWrite {
                            offset,
                            seq: 0,
                            data,
                            reply: reply_tx,
                            slot,
                            in_flight,
                        },
                    );
                });
            } else {
                queue.enqueue(
                    buffered,
                    wrote,
                    BufferedWrite {
                        offset,
                        seq: 0,
                        data,
                        reply: reply_tx,
                        slot,
                        in_flight,
                    },
                );
            }
            self.pending.push(PendingWrite::Buffered(reply_rx));
        }
        // reap finished writes so the list stays short on long ranges
        if self.pending.len() >= 16 {
            let mut running = Vec::with_capacity(self.pending.len());
            let mut first_error = None;
            for write in self.pending.drain(..) {
                match write {
                    PendingWrite::Direct(handle) if handle.is_finished() => {
                        let result = handle.await.map_err(io::Error::other).and_then(|done| done);
                        if let Err(err) = result
                            && first_error.is_none()
                        {
                            first_error = Some(err);
                        }
                    }
                    PendingWrite::Buffered(mut reply) => match reply.try_recv() {
                        Ok(result) => {
                            if let Err(err) = result
                                && first_error.is_none()
                            {
                                first_error = Some(err);
                            }
                        }
                        Err(oneshot::error::TryRecvError::Empty) => {
                            running.push(PendingWrite::Buffered(reply));
                        }
                        Err(oneshot::error::TryRecvError::Closed) => {
                            if first_error.is_none() {
                                first_error =
                                    Some(io::Error::other("a buffered write task failed"));
                            }
                        }
                    },
                    other => running.push(other),
                }
            }
            self.pending = running;
            if let Some(err) = first_error {
                return Err(err);
            }
        }
        Ok(())
    }

    /// Waits for this writer's submitted writes, returning the first failure
    pub(crate) async fn settle(&mut self) -> io::Result<()> {
        let mut first = Ok(());
        for write in self.pending.drain(..) {
            let result = write.finish().await;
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
        match self.sink {
            Sink::Buffered => {
                let (hasher, inline_crc) = split_buffered_hasher(hasher);
                self.hasher = hasher;
                self.inline_crc = inline_crc;
            }
            Sink::Direct(_) => {
                self.hasher = hasher.slot();
                self.inline_crc = None;
            }
        }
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
            None => Ok(ChunkHasher {
                blake3: None,
                crc: self.inline_crc,
            }),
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

    #[tokio::test]
    async fn buffered_writer_works_without_blake3_and_releases_slots_before_quiesce() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nohash.part");
        let block = 16 * 1024usize;
        let count = 32usize;
        let total = (block * count) as u64;
        let pool = BufferPool::new((block * 12) as u64);
        let part = Arc::new(PartFile::lock(&path, pool, false).unwrap());
        part.reset(Some(total)).unwrap();

        let mut handles = Vec::new();
        for i in (0..count).rev() {
            let part = part.clone();
            handles.push(tokio::spawn(async move {
                let payload = vec![(i as u8).wrapping_mul(31).wrapping_add(7); block];
                let with_crc = i % 2 == 0;
                let mut writer = part.writer(
                    (i * block) as u64,
                    block,
                    Sink::Buffered,
                    ChunkHasher::new(None, with_crc),
                );
                writer.push(&payload).await.unwrap();
                let hashed = writer.finish().await.unwrap();
                assert!(hashed.blake3.is_none());
                if with_crc {
                    assert_eq!(hashed.crc.unwrap(), Crc32c::of(&payload));
                } else {
                    assert!(hashed.crc.is_none());
                }
                (i, payload)
            }));
        }

        let mut expected = vec![0u8; block * count];
        for handle in handles {
            let (i, payload) = handle.await.unwrap();
            expected[i * block..(i + 1) * block].copy_from_slice(&payload);
        }
        part.quiesce().await;
        assert_eq!(
            part.buffered_slots.available_permits(),
            BUFFERED_QUEUE_PAGES as usize
        );
        assert_eq!(part.written_mode(), Some(WriteMode::Buffered));
        assert_eq!(std::fs::read(&path).unwrap(), expected);
    }

    #[tokio::test]
    async fn buffered_writer_caps_write_size_and_resets_inline_crc_on_rewind() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rewind.part");
        let total = (BUFFERED_WRITE_MAX + 12_345) as u64;
        let pool = BufferPool::new((BUFFERED_WRITE_MAX * 4) as u64);
        let part = Arc::new(PartFile::lock(&path, pool, false).unwrap());
        part.reset(Some(total)).unwrap();

        let mut writer = part.writer(
            0,
            4 * 1024 * 1024,
            Sink::Buffered,
            ChunkHasher::new(None, true),
        );
        assert_eq!(writer.buffer_len, BUFFERED_WRITE_MAX);

        let wrong = vec![0xAAu8; 32 * 1024];
        writer.push(&wrong).await.unwrap();
        writer.park().await.unwrap();
        writer
            .rewind(0, ChunkHasher::new(None, true))
            .await
            .unwrap();

        let payload: Vec<u8> = (0..total as usize)
            .map(|i| (i.wrapping_mul(29) ^ (i >> 8)) as u8)
            .collect();
        writer.push(&payload[..100_000]).await.unwrap();
        writer.park().await.unwrap();
        writer.push(&payload[100_000..]).await.unwrap();
        let hashed = writer.finish().await.unwrap();
        assert!(hashed.blake3.is_none());
        assert_eq!(hashed.crc.unwrap(), Crc32c::of(&payload));
        part.quiesce().await;
        assert_eq!(std::fs::read(&path).unwrap(), payload);
    }
}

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
//! # Mapped writes
//!
//! With [`Sink::Mmap`] (Linux tmpfs only, see [`PartFile::map_shared`]), the locked file is
//! mapped `MAP_SHARED` once and every range worker copies 512 KiB pool buffers into its own
//! disjoint part of the mapping on the blocking pool. A tmpfs file has no direct I/O, and
//! `pwrite` holds the inode's exclusive write lock, so one large file written that way tops out
//! at one core's copy rate; copies into disjoint parts of a mapping run on every core at once.
//! Incoming network slices are copied immediately into bounded [`BufferPool`] buffers (never
//! retaining backing network allocations), and the mapping is released before the file is resized
//! and once every write has landed.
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

mod mmap;

pub(crate) use mmap::TmpfsReservation;
use mmap::{MmapRegion, map_tmpfs, reserve_tmpfs_buffered, reserve_tmpfs_fixed, tmpfs_device};

/// Reserves live file-backed tmpfs space for a non-[`PartFile`] output (such as a joined file)
/// when `file` sits on Linux tmpfs; fails with [`io::ErrorKind::StorageFull`] if a concurrent
/// mapped download holds the remaining space
pub(crate) fn reserve_tmpfs_file(
    file: &Arc<LockedFile>,
    total: u64,
) -> io::Result<Option<TmpfsReservation>> {
    match tmpfs_device(file) {
        Some(dev) => reserve_tmpfs_buffered(file, dev, total).map(Some),
        None => Ok(None),
    }
}

/// Reserves a fixed byte allowance on Linux tmpfs for a small atomic write (such as staged
/// metadata), failing with [`io::ErrorKind::StorageFull`] if a concurrent mapped download holds
/// the remaining space
pub(crate) fn reserve_tmpfs_bytes(file: &File, bytes: u64) -> io::Result<Option<TmpfsReservation>> {
    if bytes == 0 {
        return Ok(None);
    }
    match tmpfs_device(file) {
        Some(dev) => reserve_tmpfs_fixed(file, dev, bytes).map(Some),
        None => Ok(None),
    }
}

/// Writes one file can have in flight; [`PartFile::quiesce`] takes them all to wait for the rest
const MAX_IN_FLIGHT: u32 = 1 << 16;

/// Largest buffer coalesced per buffered `pwrite` so buffers passed to [`BufferedQueue::drain`]
/// stay hot in L2/L3 cache across cores; direct (`O_DIRECT`) writes keep the caller's full
/// `write_buffer`
const BUFFERED_WRITE_MAX: usize = 512 * 1024;

/// Largest pool buffer coalesced per mapped copy, keeping buffers hot in L2/L3 cache across cores
const MMAP_WRITE_MAX: usize = 512 * 1024;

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
    /// The shared mapping [`Sink::Mmap`] writes copy into, while one is set up; declared first so
    /// it is unmapped before the lock goes
    mapping: Mutex<Option<Arc<MmapRegion>>>,
    /// In-process tmpfs space reservation held while this file writes buffered on Linux tmpfs
    buffered_reservation: Mutex<Option<Arc<TmpfsReservation>>>,
    /// In-process tmpfs space reservation for `<dest>.blob-beam.state.json` (both copies during
    /// atomic replacement); held across `unmap` until `PartFile` drops after all checkpoint writes
    checkpoint_reservation: Mutex<Option<TmpfsReservation>>,
    /// Linux tmpfs device id (`st_dev`) when this part file sits on tmpfs
    tmpfs_dev: Option<u64>,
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
    /// Whether any write has landed, and whether any went around the page cache or through a
    /// mapping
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
    /// Linux tmpfs device id when the target part sits on tmpfs
    tmpfs_dev: Option<u64>,
    /// Held across the write so buffered tmpfs reservations outlive cancelled writers
    reservation: Option<Arc<TmpfsReservation>>,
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
            let result = match (write.tmpfs_dev, &write.reservation) {
                (Some(dev), None) => reserve_tmpfs_fixed(&file, dev, write.data.len() as u64)
                    .and_then(|_guard| file.write_all_at(&write.data, write.offset)),
                _ => file.write_all_at(&write.data, write.offset),
            };
            if result.is_ok() {
                wrote.any.store(true, Ordering::Relaxed);
            }
            // release pool memory and tmpfs reservation first, then queue slot, then reply
            drop(write.data);
            drop(write.reservation);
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
    mmap: AtomicBool,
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
    /// Copied into the file's shared mapping; only from [`PartFile::map_shared`]
    Mmap,
}

impl PartFile {
    /// Opens and locks `path` without truncating it, so a resume can inspect it first; fails
    /// at once while another download holds it. With `direct`, also opens the descriptor for
    /// [`Sink::Direct`] writes, when the file system reports a direct-I/O alignment and allows
    /// one; [`PartFile::direct_align`] says whether it did
    pub(crate) fn lock(path: &Path, pool: BufferPool, direct: bool) -> Result<Self> {
        let file = open_locked(path, "download of the same file")?;
        let tmpfs_dev = tmpfs_device(&file);
        let direct = direct.then(|| open_direct_writer(&file, path)).flatten();
        Ok(Self {
            mapping: Mutex::new(None),
            buffered_reservation: Mutex::new(None),
            checkpoint_reservation: Mutex::new(None),
            tmpfs_dev,
            file: Arc::new(file),
            direct,
            pool,
            in_flight: Arc::new(Semaphore::new(MAX_IN_FLIGHT as usize)),
            buffered_slots: Arc::new(Semaphore::new(BUFFERED_QUEUE_PAGES as usize)),
            buffered_queue: Arc::default(),
            wrote: Arc::default(),
        })
    }

    /// How this run's writes to the file went: through the mapping if any did, else around the
    /// page cache if any did, through it if all did, and `None` when nothing was written (a
    /// resume that found every chunk done)
    pub(crate) fn written_mode(&self) -> Option<WriteMode> {
        if self.wrote.mmap.load(Ordering::Relaxed) {
            Some(WriteMode::Mmap)
        } else if self.wrote.direct.load(Ordering::Relaxed) {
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

    /// Throws away the contents and pre-sizes the file to `size` when known, unmapping it first;
    /// callers [`quiesce`](Self::quiesce) first so no earlier write lands afterwards
    pub(crate) fn reset(&self, size: Option<u64>) -> io::Result<()> {
        // a mapped page past the new end would raise SIGBUS on its next copy
        self.unmap();
        let old_buf = self
            .buffered_reservation
            .lock()
            .expect("buffered reservation lock")
            .take();
        drop(old_buf);
        let old_ckpt = self
            .checkpoint_reservation
            .lock()
            .expect("checkpoint reservation lock")
            .take();
        drop(old_ckpt);
        self.file.set_len(0)?;
        if let Some(size) = size {
            self.file.set_len(size)?;
        }
        Ok(())
    }

    /// Reserves tmpfs space for this download's checkpoint files (both copies during atomic
    /// replacement) on Linux tmpfs; held on `PartFile` across `unmap` until all state writes end
    pub(crate) fn reserve_checkpoint(&self, bytes: u64) -> io::Result<()> {
        let old = self
            .checkpoint_reservation
            .lock()
            .expect("checkpoint reservation lock")
            .take();
        drop(old);
        if let Some(dev) = self.tmpfs_dev
            && bytes > 0
        {
            let res = reserve_tmpfs_fixed(&self.file, dev, bytes)?;
            *self
                .checkpoint_reservation
                .lock()
                .expect("checkpoint reservation lock") = Some(res);
        }
        Ok(())
    }

    /// Reserves tmpfs space for buffered writes of `total` bytes when this part file sits on Linux
    /// tmpfs, failing with [`io::ErrorKind::StorageFull`] if a concurrent mapped download on the
    /// same tmpfs holds the remaining space; clears any earlier buffered reservation first
    pub(crate) fn reserve_buffered(&self, total: Option<u64>) -> io::Result<()> {
        let old = self
            .buffered_reservation
            .lock()
            .expect("buffered reservation lock")
            .take();
        drop(old);
        if let (Some(dev), Some(total)) = (self.tmpfs_dev, total) {
            let res = reserve_tmpfs_buffered(&self.file, dev, total)?;
            *self
                .buffered_reservation
                .lock()
                .expect("buffered reservation lock") = Some(Arc::new(res));
        }
        Ok(())
    }

    fn buffered_reservation(&self) -> Option<Arc<TmpfsReservation>> {
        self.buffered_reservation
            .lock()
            .expect("buffered reservation lock")
            .clone()
    }

    /// Maps the whole `total`-byte file for [`Sink::Mmap`] writes and returns that sink, when the
    /// file is that long and sits on a Linux tmpfs with room for every byte not yet allocated
    /// across concurrent mapped and buffered downloads (and checkpoint reserves) in this process
    /// plus 64 MiB; `None` (write through the page cache instead) anywhere else, for an empty
    /// file, or when the mapping fails. Callers map before any writer starts and
    /// [`unmap`](Self::unmap) once the writes have [`quiesce`](Self::quiesce)d
    pub(crate) fn map_shared(&self, total: u64) -> Option<Sink> {
        self.unmap();
        let old = self
            .buffered_reservation
            .lock()
            .expect("buffered reservation lock")
            .take();
        drop(old);
        let region = map_tmpfs(self.file.clone(), total)?;
        debug_assert_eq!(region.len() as u64, total);
        *self.mapping.lock().expect("mapping lock") = Some(Arc::new(region));
        Some(Sink::Mmap)
    }

    /// Releases the mapping; it is unmapped at once when no write holds it, which is always so
    /// after [`quiesce`](Self::quiesce), since a mapped write lets it go before its in-flight
    /// permit
    pub(crate) fn unmap(&self) {
        let region = self.mapping.lock().expect("mapping lock").take();
        drop(region);
    }

    /// The mapping, for one mapped write
    fn mapping(&self) -> Option<Arc<MmapRegion>> {
        self.mapping.lock().expect("mapping lock").clone()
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
    /// when it finishes. A [`Sink::Mmap`] writer batches at most 512 KiB per copy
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
            Sink::Mmap => {
                debug_assert!(self.mapping().is_some(), "a mapped sink needs a mapping");
                let len = coalesce
                    .clamp(1, MMAP_WRITE_MAX)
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
    /// A direct or mapped write running on its own blocking task
    Blocking(JoinHandle<io::Result<()>>),
    Buffered(oneshot::Receiver<io::Result<()>>),
}

impl PendingWrite {
    async fn finish(self) -> io::Result<()> {
        match self {
            Self::Blocking(handle) => handle.await.map_err(io::Error::other)?,
            Self::Buffered(reply) => reply
                .await
                .map_err(|_| io::Error::other("a buffered write task failed"))?,
        }
    }
}

/// Copies one range's bytes into bounded pool buffers and submits them as positional writes (or
/// parallel mapped copies into [`Sink::Mmap`])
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
    /// Inline CRC32C computed as bytes are copied in, used for buffered and mapped writers
    /// without BLAKE3
    inline_crc: Option<Crc32c>,
}

impl ChunkWriter<'_> {
    /// The offset the next accepted byte goes to
    pub(crate) fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// Accepts received bytes into bounded pool buffers, submitting a write whenever a buffer
    /// fills; waits for pool memory when the budget is taken and never retains the caller's slice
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
    /// everything for a buffered or mapped writer, the aligned prefix for a direct one, whose
    /// remainder is carried outside the pool until the next request or [`ChunkWriter::finish`]
    pub(crate) async fn park(&mut self) -> io::Result<()> {
        let Some(mut buffer) = self.buffer.take() else {
            return Ok(());
        };
        let filled = std::mem::take(&mut self.filled);
        let start = self.next_offset - filled as u64;
        let submit = match self.sink {
            Sink::Buffered | Sink::Mmap => filled,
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
        if matches!(sink, Sink::Mmap) {
            return self.submit_mapped(data, offset).await;
        }
        let direct = match sink {
            Sink::Direct(_) => self.part.direct.as_ref().map(|direct| direct.file.clone()),
            Sink::Buffered | Sink::Mmap => None,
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
                .push(PendingWrite::Blocking(tokio::task::spawn_blocking(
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
            let tmpfs_dev = self.part.tmpfs_dev;
            let reservation = self.part.buffered_reservation();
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
                            tmpfs_dev,
                            reservation,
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
                        tmpfs_dev,
                        reservation,
                    },
                );
            }
            self.pending.push(PendingWrite::Buffered(reply_rx));
        }
        self.reap().await
    }

    /// Hashes `data` (when this writer hashes on the blocking pool) and copies it into the
    /// mapping at `offset` on the blocking pool, since the copy faults tmpfs pages in and must
    /// never stall the runtime's workers
    async fn submit_mapped(&mut self, data: Bytes, offset: u64) -> io::Result<()> {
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
        // taken under the in-flight permit and with no await before the task owns it, so the
        // mapping is never held past `quiesce`
        let region = self
            .part
            .mapping()
            .ok_or_else(|| io::Error::other("the part file is no longer mapped"))?;
        let wrote = self.part.wrote.clone();
        self.pending
            .push(PendingWrite::Blocking(tokio::task::spawn_blocking(
                move || {
                    // declare `in_flight` before `region` so the mapping goes first on unwind too
                    let in_flight = in_flight;
                    let region = region;
                    if let Some((mut hasher, back)) = hasher {
                        hasher.update(&data);
                        // the writer may be gone after a failed request; its hash goes with it
                        let _ = back.send(hasher);
                    }
                    // SAFETY: a chunk's writer is the only one writing its bytes (the plan's
                    // chunks are disjoint and each goes to one worker), it copies each buffer at
                    // the offset just past the previous one, and a rewind settles every earlier
                    // copy before it writes those bytes again; the file is only resized after
                    // `quiesce`, once this copy is done
                    let result = unsafe { region.write_at(offset, &data) };
                    if result.is_ok() {
                        wrote.mmap.store(true, Ordering::Relaxed);
                        wrote.any.store(true, Ordering::Relaxed);
                    }
                    // the mapping and pool buffer go before the in-flight permit: once `quiesce`
                    // returns, unmapping really unmaps and the buffer is back
                    drop(region);
                    drop(data);
                    drop(in_flight);
                    result
                },
            )));
        self.reap().await
    }

    /// Collects finished writes so the list stays short on long ranges, returning the first
    /// failure among them
    async fn reap(&mut self) -> io::Result<()> {
        if self.pending.len() >= 16 {
            let mut running = Vec::with_capacity(self.pending.len());
            let mut first_error = None;
            for write in self.pending.drain(..) {
                match write {
                    PendingWrite::Blocking(handle) if handle.is_finished() => {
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
            Sink::Buffered | Sink::Mmap => {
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

    /// Bytes that differ at nearby offsets, so a misplaced copy shows
    fn pattern(len: usize, seed: usize) -> Vec<u8> {
        (0..len)
            .map(|i| (i.wrapping_mul(31) ^ (i >> 7) ^ seed) as u8)
            .collect()
    }

    /// A temporary directory on `/dev/shm`, when that is a tmpfs with enough free space for
    /// `min_bytes` plus [`mmap::TMPFS_HEADROOM`]
    #[cfg(target_os = "linux")]
    fn shm_dir(min_bytes: u64) -> Option<tempfile::TempDir> {
        let dir = tempfile::tempdir_in("/dev/shm").ok()?;
        let probe = File::create(dir.path().join(".probe")).ok()?;
        if !mmap::on_tmpfs(&probe) {
            eprintln!("skipped: /dev/shm is not a tmpfs here");
            return None;
        }
        let avail = mmap::tmpfs_available(&probe).unwrap_or(0);
        if avail < min_bytes.saturating_add(mmap::TMPFS_HEADROOM) {
            eprintln!("skipped: /dev/shm lacks headroom for mapped writes ({avail} bytes free)");
            return None;
        }
        Some(dir)
    }

    #[test]
    fn mmap_region_copies_disjoint_ranges_from_many_threads_and_refuses_overruns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("region.part");
        let file = Arc::new(open_locked(&path, "test").unwrap());
        let block = 64 * 1024;
        let blocks = 8;
        let total = block * blocks;
        file.set_len(total as u64).unwrap();
        assert!(MmapRegion::map(file.clone(), 0, None).is_err());
        let region = MmapRegion::map(file.clone(), total as u64, None).unwrap();
        assert_eq!(region.len(), total);
        let expected = pattern(total, 5);
        std::thread::scope(|scope| {
            for i in 0..blocks {
                let (region, expected) = (&region, &expected);
                scope.spawn(move || {
                    let range = i * block..(i + 1) * block;
                    // SAFETY: each thread copies only its own block
                    unsafe { region.write_at(range.start as u64, &expected[range]) }.unwrap();
                });
            }
        });
        // SAFETY: no other copy runs now
        let overrun = unsafe { region.write_at(total as u64 - 1, b"ab") };
        assert_eq!(overrun.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        // SAFETY: as above
        assert!(unsafe { region.write_at(u64::MAX, b"a") }.is_err());
        drop(region);
        drop(file);
        assert_eq!(std::fs::read(&path).unwrap(), expected);
    }

    #[test]
    fn mapped_region_holds_file_lock_after_part_drops_until_unmapped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("locked.part");
        let part = PartFile::lock(&path, BufferPool::new(1 << 20), false).unwrap();
        part.reset(Some(4096)).unwrap();
        let region = Arc::new(MmapRegion::map(part.file.clone(), 4096, None).unwrap());
        // simulate cancellation dropping `PartFile` while a blocking copy still holds `region`
        drop(part);
        assert!(
            PartFile::lock(&path, BufferPool::new(1 << 20), false).is_err(),
            "file must stay locked while a mapped write still holds MmapRegion"
        );
        drop(region);
        assert!(PartFile::lock(&path, BufferPool::new(1 << 20), false).is_ok());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn concurrent_tmpfs_reservations_prevent_overcommit_and_release_on_drop() {
        // synthetic device id so this runs deterministically regardless of host /dev/shm size
        let dev = u64::MAX - 17;
        let available = (1 << 30) + mmap::TMPFS_HEADROOM;
        let first = mmap::test_reserve_mapped(dev, available, 600 << 20).expect("first fits");
        assert!(
            mmap::test_reserve_mapped(dev, available, 600 << 20).is_none(),
            "second concurrent mapped reservation must not over-commit tmpfs"
        );
        // a buffered fallback that would steal space reserved by the active mapping is refused
        let err = mmap::test_reserve_buffered(dev, available, 600 << 20).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::StorageFull);
        // two concurrent unreserved writes cannot both pass against the same remaining space
        let unres1 =
            mmap::test_reserve_buffered(dev, available, 250 << 20).expect("first unreserved fits");
        assert_eq!(
            mmap::test_reserve_buffered(dev, available, 250 << 20)
                .unwrap_err()
                .kind(),
            io::ErrorKind::StorageFull,
            "second concurrent unreserved write must see the first's active reservation"
        );
        drop(unres1);
        // a smaller concurrent buffered or mapped download still fits within the remaining 424 MiB
        let small_buf =
            mmap::test_reserve_buffered(dev, available, 200 << 20).expect("small buffered fits");
        let small_map =
            mmap::test_reserve_mapped(dev, available, 200 << 20).expect("small mapped fits");
        drop((first, small_map));
        // with only the 200 MiB buffered reservation active, a 900 MiB map sees it and falls back
        assert!(
            mmap::test_reserve_mapped(dev, available, 900 << 20).is_none(),
            "mapped reservation must account for in-flight buffered downloads"
        );
        // while another buffered download is unrestricted when no mapping is active
        let second_buf = mmap::test_reserve_buffered(dev, available, 900 << 20)
            .expect("buffered writes stay unrestricted with no live mapping");
        drop((small_buf, second_buf));
        let second = mmap::test_reserve_mapped(dev, available, 600 << 20)
            .expect("dropping earlier reservations frees room for a new mapping");
        drop(second);

        // live file-backed reservation shrinks as tmpfs blocks are allocated (no double-counting)
        // while a separate checkpoint reservation stays held across `unmap` until dropped
        if let Some(shm) = shm_dir(2 << 20) {
            let dev_live = u64::MAX - 18;
            let file_path = shm.path().join("grow.part");
            let part = PartFile::lock(&file_path, BufferPool::new(1 << 20), false).unwrap();
            let total = 1 << 20;
            let ckpt = 256 << 10;
            part.reset(Some(total)).unwrap();
            let start_avail = total + ckpt + (256 << 10) + mmap::TMPFS_HEADROOM;
            let ckpt_guard = mmap::test_reserve_buffered(dev_live, start_avail, ckpt)
                .expect("checkpoint reserve fits");
            let map_guard =
                mmap::test_reserve_mapped_file(dev_live, start_avail, &part.file, total)
                    .expect("initial file-backed reservation fits alongside checkpoint reserve");
            // before writing, 512 KiB more does not fit
            assert!(
                mmap::test_reserve_mapped(dev_live, start_avail, 512 << 10).is_none(),
                "cannot over-commit before pages are allocated"
            );
            // write 768 KiB to the tmpfs file; `f_bavail` drops by 768 KiB AND st_blocks grows
            // by 768 KiB, so remaining unallocated data drops from 1 MiB to 256 KiB
            part.file.write_all_at(&vec![0xAB; 768 << 10], 0).unwrap();
            let after_avail = start_avail - (768 << 10);
            // a new 256 KiB download needs 256 KiB (remaining) + 256 KiB (ckpt) + 256 KiB (new)
            // + headroom == after_avail, so it fits instead of being double-counted!
            let next = mmap::test_reserve_mapped(dev_live, after_avail, 256 << 10)
                .expect("allocated pages must not be double-counted against f_bavail");
            // dropping the mapping (as `part.unmap()` does) releases data bytes while checkpoint
            // storage stays reserved until all state writes finish
            drop((next, map_guard));
            assert!(
                mmap::test_reserve_mapped(
                    dev_live,
                    after_avail,
                    after_avail - mmap::TMPFS_HEADROOM
                )
                .is_none(),
                "checkpoint reserve must stay protected even after unmap until PartFile drops"
            );
            drop(ckpt_guard);
            let full = mmap::test_reserve_mapped(
                dev_live,
                after_avail,
                after_avail - mmap::TMPFS_HEADROOM,
            )
            .expect("dropping checkpoint reserve frees the remaining space");
            drop(full);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mapped_writers_on_tmpfs_land_bytes_and_hashes_through_rewinds() {
        let chunk = 2 * MMAP_WRITE_MAX + 4097;
        let chunks = 6;
        let total = chunk * chunks;
        let Some(dir) = shm_dir(total as u64) else {
            return;
        };
        let path = dir.path().join("mapped.part");
        // room for four batches, so writers wait on the budget
        let pool = BufferPool::new((4 * MMAP_WRITE_MAX) as u64);
        let part = Arc::new(PartFile::lock(&path, pool.clone(), false).unwrap());
        part.reset(Some(total as u64)).unwrap();
        assert_eq!(part.map_shared(total as u64), Some(Sink::Mmap));
        let expected = pattern(total, 9);

        let mut handles = Vec::new();
        for i in 0..chunks {
            let part = part.clone();
            let payload = expected[i * chunk..(i + 1) * chunk].to_vec();
            handles.push(tokio::spawn(async move {
                let start = (i * chunk) as u64;
                let hasher = || ChunkHasher::new(Some(Hasher::new()), true);
                let mut writer = part.writer(start, 4 << 20, Sink::Mmap, hasher());
                assert_eq!(writer.buffer_len, MMAP_WRITE_MAX);
                // bytes a retry throws away: some already copied in, some still buffered
                writer.push(&vec![0xEE; 300_000]).await.unwrap();
                writer.park().await.unwrap();
                writer.push(&vec![0xDD; 1000]).await.unwrap();
                writer.rewind(start, hasher()).await.unwrap();
                // one slice spanning buffers, a reconnect, then many small slices
                let big = MMAP_WRITE_MAX + 12_345;
                writer.push(&payload[..big]).await.unwrap();
                writer.park().await.unwrap();
                for piece in payload[big..].chunks(7_919) {
                    writer.push(piece).await.unwrap();
                }
                let hashed = writer.finish().await.unwrap();
                assert_eq!(hashed.blake3.unwrap().finalize(), blake3::hash(&payload));
                assert_eq!(hashed.crc.unwrap(), Crc32c::of(&payload));
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        part.quiesce().await;
        assert_eq!(part.written_mode(), Some(WriteMode::Mmap));
        assert_eq!(pool.lent_bytes(), 0, "every buffer came back");
        let mapping = part.mapping().unwrap();
        assert_eq!(
            Arc::strong_count(&mapping),
            2,
            "no write still holds the mapping"
        );
        drop(mapping);
        part.unmap();
        assert!(part.mapping().is_none());
        assert_eq!(std::fs::read(&path).unwrap(), expected);

        // a reset unmaps before it resizes the file
        assert_eq!(part.map_shared(total as u64), Some(Sink::Mmap));
        part.reset(Some(total as u64)).unwrap();
        assert!(part.mapping().is_none());
        assert_eq!(std::fs::read(&path).unwrap(), vec![0u8; total]);

        // mapped writers copy slices into bounded pool buffers and never retain caller-owned
        // backing buffers (e.g., 4 KiB slices of 2 MiB allocations) or leak inline CRC on rewind
        let small_total = 64 * 4096;
        part.reset(Some(small_total as u64)).unwrap();
        assert_eq!(part.map_shared(small_total as u64), Some(Sink::Mmap));
        let mut expected_small = Vec::with_capacity(small_total);
        let mut writer = part.writer(0, MMAP_WRITE_MAX, Sink::Mmap, ChunkHasher::new(None, true));
        let mut retained = Vec::new();
        for i in 0..64usize {
            let owner = Arc::new(pattern(2 << 20, 40 + i));
            let weak = Arc::downgrade(&owner);
            let slice = &owner[..4096];
            expected_small.extend_from_slice(slice);
            writer.push(slice).await.unwrap();
            drop(owner);
            retained.push(weak);
        }
        assert!(
            retained.iter().all(|weak| weak.strong_count() == 0),
            "mapped writer must not retain any backing network allocation"
        );
        let hashed = writer.finish().await.unwrap();
        part.quiesce().await;
        part.unmap();
        assert!(hashed.blake3.is_none());
        assert_eq!(hashed.crc.unwrap(), Crc32c::of(&expected_small));
        assert_eq!(std::fs::read(&path).unwrap(), expected_small);
    }

    #[tokio::test]
    async fn map_shared_needs_a_tmpfs_file_of_that_size_with_room() {
        // the crate's checkout rather than TMPDIR, which may itself be a tmpfs
        let dir = tempfile::Builder::new()
            .prefix(".mmap-test")
            .tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .unwrap();
        let path = dir.path().join("disk.part");
        let part = PartFile::lock(&path, BufferPool::new(1 << 20), false).unwrap();
        part.reset(Some(64 * 1024)).unwrap();
        #[cfg(target_os = "linux")]
        let on_tmpfs = mmap::on_tmpfs(&part.file);
        #[cfg(not(target_os = "linux"))]
        let on_tmpfs = false;
        if on_tmpfs {
            eprintln!("skipped the off-tmpfs check: the checkout is on a tmpfs");
        } else {
            assert_eq!(part.map_shared(64 * 1024), None);
            assert!(part.mapping().is_none());
            // the download then writes through the page cache as usual
            let payload = pattern(64 * 1024, 3);
            let mut writer =
                part.writer(0, 16 * 1024, Sink::Buffered, ChunkHasher::new(None, true));
            writer.push(&payload).await.unwrap();
            assert_eq!(
                writer.finish().await.unwrap().crc,
                Some(Crc32c::of(&payload))
            );
            part.quiesce().await;
            assert_eq!(part.written_mode(), Some(WriteMode::Buffered));
            assert_eq!(std::fs::read(&path).unwrap(), payload);
        }

        #[cfg(target_os = "linux")]
        {
            let Some(shm) = shm_dir(1 << 20) else { return };
            let part = PartFile::lock(&shm.path().join("t.part"), BufferPool::new(1 << 20), false)
                .unwrap();
            part.reset(Some(0)).unwrap();
            assert_eq!(part.map_shared(0), None, "an empty file");
            part.reset(Some(8192)).unwrap();
            assert_eq!(part.map_shared(4096), None, "a file of another length");
            // a sparse file far larger than any tmpfs here could hold
            let huge = 1 << 50;
            part.reset(Some(huge)).unwrap();
            assert_eq!(part.map_shared(huge), None, "a tmpfs without room");
            assert!(part.mapping().is_none());
            part.reset(Some(8192)).unwrap();
            match part.reserve_checkpoint(huge) {
                Ok(()) => {
                    assert_eq!(
                        part.map_shared(8192),
                        None,
                        "checkpoint reserve larger than tmpfs must also fall back"
                    );
                    part.reserve_checkpoint(0).unwrap();
                }
                Err(err) => {
                    // another parallel test holds an active mapping on /dev/shm right now
                    assert_eq!(err.kind(), io::ErrorKind::StorageFull);
                }
            }
            assert_eq!(part.map_shared(8192), Some(Sink::Mmap));
            assert!(part.mapping().is_some());

            // two concurrent sparse files that each fit alone but together exceed free tmpfs space
            let avail = mmap::tmpfs_available(&part.file).unwrap();
            let half_plus = avail.saturating_sub(mmap::TMPFS_HEADROOM) / 2 + (4 << 20);
            if half_plus < avail.saturating_sub(mmap::TMPFS_HEADROOM) {
                let first =
                    PartFile::lock(&shm.path().join("c1.part"), BufferPool::new(1 << 20), false)
                        .unwrap();
                let second =
                    PartFile::lock(&shm.path().join("c2.part"), BufferPool::new(1 << 20), false)
                        .unwrap();
                first.reset(Some(half_plus)).unwrap();
                second.reset(Some(half_plus)).unwrap();
                assert_eq!(first.map_shared(half_plus), Some(Sink::Mmap));
                assert_eq!(
                    second.map_shared(half_plus),
                    None,
                    "second concurrent file must fall back rather than over-commit tmpfs"
                );
                assert_eq!(
                    second.reserve_buffered(Some(half_plus)).unwrap_err().kind(),
                    io::ErrorKind::StorageFull,
                    "buffered fallback must not steal space reserved by the active mapping"
                );
                assert_eq!(
                    reserve_tmpfs_file(&second.file, half_plus)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::StorageFull,
                    "joined-file copy must not steal space reserved by the active mapping"
                );
                // a small concurrent buffered file that fits still succeeds
                let small_part =
                    PartFile::lock(&shm.path().join("c3.part"), BufferPool::new(1 << 20), false)
                        .unwrap();
                small_part.reset(Some(4096)).unwrap();
                assert!(
                    small_part.reserve_buffered(Some(4096)).is_ok(),
                    "a small concurrent buffered file that fits still succeeds"
                );
                drop(small_part);
                first.unmap();
                assert_eq!(
                    second.map_shared(half_plus),
                    Some(Sink::Mmap),
                    "once the first unmaps, the second can map"
                );
                second.unmap();
            }
        }
    }
}

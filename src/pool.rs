//! I/O buffers under one memory budget, reused across parts, uploads and downloads
//!
//! A buffer is lent with its share of the budget and only comes back when the last [`Bytes`]
//! made from it drops, so a request body still held by the connection can never be overwritten
//! by the next part's read, and a download write still on the blocking pool never sees its
//! buffer refilled.
//!
//! Every buffer starts on a [`BUFFER_ALIGN`] boundary, so a direct read can land in it and a
//! direct write can come from it. A buffer's bytes stay uninitialized until a read or a writer
//! fills them: a fresh buffer is first touched by the thread that fills it, never zeroed on the
//! async runtime first.
//!
//! Buffers do not ask for transparent huge pages: with THP `defrag=madvise`, the kernel's
//! default, each `MADV_HUGEPAGE` fault runs direct compaction, and on a host with fragmented
//! memory that cost a third of all CPU samples, mostly in failed compactions whose page
//! migrations flooded every core with TLB shootdowns

use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::mem::MaybeUninit;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use eyre::{Result, bail, eyre};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The budget's unit; permits are counted in KiB so a 5 GiB part fits a `u32` permit count
const UNIT: u64 = 1024;

/// The alignment of every buffer's start, which bounds the memory alignment a direct read may
/// ask for
pub(crate) const BUFFER_ALIGN: usize = 4096;

/// Units a `len`-byte buffer is charged: whole pages, which is what a page-aligned buffer
/// takes, so many small buffers cannot hold more memory than the budget counts
fn units(len: u64) -> u64 {
    len.next_multiple_of(BUFFER_ALIGN as u64) / UNIT
}

struct Inner {
    /// The budget in [`UNIT`]s
    total_units: u64,
    memory: Arc<Semaphore>,
    free: Mutex<FreeList>,
    /// [`UNIT`]s charged to buffers lent out now; counted on lend and return rather than read
    /// from the semaphore, whose free permits also drop for ones reserved by waiters
    lent_units: AtomicU64,
    /// The most [`UNIT`]s lent out at once so far
    peak_units: AtomicU64,
}

/// Buffers not lent out, and the capacity of every buffer that exists, lent or not
struct FreeList {
    buffers: Vec<Allocation>,
    allocated: u64,
    reserved: u64,
}

/// Memory owned like a `Box<[u8]>`, aligned for direct I/O, whose first `init` bytes have been
/// written at some point and so may be read
struct Allocation {
    ptr: NonNull<u8>,
    capacity: usize,
    init: usize,
}

// SAFETY: an allocation owns its memory exclusively, like a `Box<[u8]>`
unsafe impl Send for Allocation {}
// SAFETY: shared access only ever reads the initialized prefix
unsafe impl Sync for Allocation {}

impl Allocation {
    fn layout(capacity: usize) -> Layout {
        Layout::from_size_align(capacity, BUFFER_ALIGN).expect("buffer layout")
    }

    /// `capacity` uninitialized bytes
    fn new(capacity: usize) -> Self {
        if capacity == 0 {
            return Self {
                ptr: NonNull::dangling(),
                capacity,
                init: 0,
            };
        }
        let layout = Self::layout(capacity);
        // SAFETY: the layout's size is not zero
        let ptr = unsafe { alloc(layout) };
        let Some(ptr) = NonNull::new(ptr) else {
            handle_alloc_error(layout)
        };
        Self {
            ptr,
            capacity,
            init: 0,
        }
    }
}

impl Drop for Allocation {
    fn drop(&mut self) {
        if self.capacity > 0 {
            // SAFETY: allocated in `Allocation::new` with this same layout
            unsafe { dealloc(self.ptr.as_ptr(), Self::layout(self.capacity)) }
        }
    }
}

/// Part buffers bounded by a memory budget
#[derive(Clone)]
pub(crate) struct BufferPool {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for BufferPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BufferPool")
            .field("budget", &(self.inner.total_units * UNIT))
            .field("lent", &self.lent_bytes())
            .finish()
    }
}

impl BufferPool {
    /// A pool that holds at most `memory` bytes of buffers
    pub(crate) fn new(memory: u64) -> Self {
        let total_units = memory / UNIT;
        Self {
            inner: Arc::new(Inner {
                total_units,
                memory: Arc::new(Semaphore::new(
                    usize::try_from(total_units)
                        .unwrap_or(usize::MAX)
                        .min(Semaphore::MAX_PERMITS),
                )),
                free: Mutex::new(FreeList {
                    buffers: Vec::new(),
                    allocated: 0,
                    reserved: 0,
                }),
                lent_units: AtomicU64::new(0),
                peak_units: AtomicU64::new(0),
            }),
        }
    }

    /// The budget in KiB [`UNIT`]s
    pub(crate) fn total_units(&self) -> u64 {
        self.inner.total_units
    }

    /// How many KiB [`UNIT`]s a `len`-byte buffer consumes
    pub(crate) fn units_for(len: u64) -> u64 {
        units(len)
    }

    /// Bytes of the budget lent out now
    pub(crate) fn lent_bytes(&self) -> u64 {
        self.lent_units() * UNIT
    }

    /// The most bytes of the budget lent out at once so far
    pub(crate) fn peak_lent_bytes(&self) -> u64 {
        self.inner.peak_units.load(Ordering::Relaxed) * UNIT
    }

    fn lent_units(&self) -> u64 {
        self.inner.lent_units.load(Ordering::Relaxed)
    }

    /// Whether one buffer of `len` bytes fits the budget at all
    pub(crate) fn fits(&self, len: u64) -> bool {
        units(len) <= self.inner.total_units
    }

    /// Whole buffers of `len` bytes the budget holds at once
    pub(crate) fn buffers_of(&self, len: u64) -> u64 {
        self.inner.total_units / units(len).max(1)
    }

    /// Waits for `len` bytes of the budget and lends a buffer of exactly `len` bytes, first
    /// taking the same KiB units from `cap` when given (so the large lane stays under
    /// `total_units - small_reserve_units` while the small lane runs); refuses a length the
    /// budget can never hold rather than waiting forever
    pub(crate) async fn acquire_capped(
        &self,
        len: u64,
        cap: Option<&Arc<Semaphore>>,
    ) -> Result<PoolBuffer> {
        if !self.fits(len) {
            bail!("a {len}-byte buffer is larger than the whole memory budget");
        }
        let permits = u32::try_from(units(len)).map_err(|_| eyre!("buffer too large"))?;
        let cap_permit = match cap {
            Some(cap) => Some(
                cap.clone()
                    .acquire_many_owned(permits)
                    .await
                    .map_err(|_| eyre!("lane buffer cap closed"))?,
            ),
            None => None,
        };
        let permit = self
            .inner
            .memory
            .clone()
            .acquire_many_owned(permits)
            .await
            .map_err(|_| eyre!("buffer pool closed"))?;
        let charge = u64::from(permits);
        let lent = self.inner.lent_units.fetch_add(charge, Ordering::Relaxed) + charge;
        self.inner.peak_units.fetch_max(lent, Ordering::Relaxed);
        let len = usize::try_from(len).map_err(|_| eyre!("buffer too large"))?;
        Ok(PoolBuffer {
            memory: self.take(len),
            len,
            pool: self.inner.clone(),
            charge,
            _permit: permit,
            _cap: cap_permit,
        })
    }

    /// The smallest free buffer that holds `len` bytes, or a new one once free buffers have been
    /// released to make room under the budget
    ///
    /// A lent buffer's capacity never exceeds the budget share its holder took, so the buffers
    /// lent out never add up to more than the budget: a free buffer is only reused when its
    /// capacity is within the share for `len`
    fn take(&self, len: usize) -> Allocation {
        let share = units(len as u64) * UNIT;
        let mut free = self.inner.free.lock().expect("pool lock");
        let best = free
            .buffers
            .iter()
            .enumerate()
            .filter(|(_, buffer)| buffer.capacity >= len && buffer.capacity as u64 <= share)
            .min_by_key(|(_, buffer)| buffer.capacity)
            .map(|(index, _)| index);
        if let Some(index) = best {
            return free.buffers.swap_remove(index);
        }
        // the caller holds `len` of the budget, so dropping free buffers always makes room
        let budget = self.inner.total_units * UNIT;
        let mut evicted = Vec::new();
        while free.allocated + free.reserved + share > budget {
            let Some(index) = (0..free.buffers.len()).max_by_key(|&i| free.buffers[i].capacity)
            else {
                break;
            };
            let dropped = free.buffers.swap_remove(index);
            free.allocated -= dropped.capacity as u64;
            evicted.push(dropped);
        }
        free.allocated += share;
        drop(free);
        // unmapping and allocating run outside the lock; allocating only reserves address space
        drop(evicted);
        Allocation::new(share as usize)
    }

    /// Atomically acquires a `buf_len`-byte [`PoolBuffer`] together with a `reserve_len`-byte
    /// budget reservation (for non-pool bytes such as serialized gRPC frames), avoiding two-step
    /// semaphore deadlocks between concurrent callers
    #[cfg(feature = "gcs-grpc")]
    pub(crate) async fn acquire_with_reserve_capped(
        &self,
        buf_len: u64,
        reserve_len: u64,
        cap: Option<&Arc<Semaphore>>,
    ) -> Result<(PoolBuffer, PoolReservation)> {
        let buf_units = units(buf_len);
        let reserve_units = units(reserve_len);
        let total_units = buf_units.saturating_add(reserve_units);
        if total_units > self.inner.total_units {
            bail!(
                "a {buf_len}-byte buffer plus {reserve_len}-byte reservation exceeds the memory budget"
            );
        }
        let total_permits = u32::try_from(total_units).map_err(|_| eyre!("buffer too large"))?;
        let buf_permits = usize::try_from(buf_units).map_err(|_| eyre!("buffer too large"))?;
        let mut cap_permit = match cap {
            Some(cap) => Some(
                cap.clone()
                    .acquire_many_owned(total_permits)
                    .await
                    .map_err(|_| eyre!("lane buffer cap closed"))?,
            ),
            None => None,
        };
        let mut mem_permit = self
            .inner
            .memory
            .clone()
            .acquire_many_owned(total_permits)
            .await
            .map_err(|_| eyre!("buffer pool closed"))?;
        let buf_mem = mem_permit
            .split(buf_permits)
            .expect("split permits within total");
        let buf_cap = cap_permit.as_mut().map(|p| {
            p.split(buf_permits)
                .expect("split cap permits within total")
        });
        let lent = self
            .inner
            .lent_units
            .fetch_add(total_units, Ordering::Relaxed)
            + total_units;
        self.inner.peak_units.fetch_max(lent, Ordering::Relaxed);
        let reserve_share = reserve_units * UNIT;
        let budget = self.inner.total_units * UNIT;
        let mut evicted = Vec::new();
        {
            let mut free = self.inner.free.lock().expect("pool lock");
            while free.allocated + free.reserved + reserve_share > budget {
                let Some(index) = (0..free.buffers.len()).max_by_key(|&i| free.buffers[i].capacity)
                else {
                    break;
                };
                let dropped = free.buffers.swap_remove(index);
                free.allocated -= dropped.capacity as u64;
                evicted.push(dropped);
            }
            free.reserved += reserve_share;
        }
        drop(evicted);
        let len = usize::try_from(buf_len).map_err(|_| eyre!("buffer too large"))?;
        let buffer = PoolBuffer {
            memory: self.take(len),
            len,
            pool: self.inner.clone(),
            charge: buf_units,
            _permit: buf_mem,
            _cap: buf_cap,
        };
        let reservation = PoolReservation {
            pool: self.inner.clone(),
            charge: reserve_units,
            _permit: mem_permit,
            _cap: cap_permit,
        };
        Ok((buffer, reservation))
    }
}

/// A budget-only reservation held alongside non-pool allocations such as serialized gRPC frames
#[cfg(feature = "gcs-grpc")]
pub(crate) struct PoolReservation {
    pool: Arc<Inner>,
    charge: u64,
    _permit: OwnedSemaphorePermit,
    _cap: Option<OwnedSemaphorePermit>,
}

#[cfg(feature = "gcs-grpc")]
impl Drop for PoolReservation {
    fn drop(&mut self) {
        self.pool
            .lent_units
            .fetch_sub(self.charge, Ordering::Relaxed);
        self.pool.free.lock().expect("pool lock").reserved -= self.charge * UNIT;
    }
}

/// A lent buffer of `len` bytes; it goes back to the pool when dropped, or, once frozen, when
/// the last [`Bytes`] clone drops
pub(crate) struct PoolBuffer {
    memory: Allocation,
    len: usize,
    pool: Arc<Inner>,
    /// Budget [`UNIT`]s this buffer holds, whatever its length after a truncate
    charge: u64,
    // released after `Drop::drop` has put the buffer back
    _permit: OwnedSemaphorePermit,
    // optional lane-cap permit released after `_permit`
    _cap: Option<OwnedSemaphorePermit>,
}

impl PoolBuffer {
    /// The buffer's length
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Sets the logical length up to the backing allocation's capacity before refilling
    #[cfg(feature = "gcs-grpc")]
    pub(crate) fn set_len(&mut self, len: usize) {
        assert!(
            len <= self.memory.capacity,
            "pool buffer length exceeds capacity"
        );
        self.len = len;
    }

    /// The initialized bytes currently in the buffer
    #[cfg(feature = "gcs-grpc")]
    pub(crate) fn as_slice(&mut self) -> &[u8] {
        self.initialize();
        // SAFETY: the first `len <= init` bytes are initialized and owned by this buffer
        unsafe { std::slice::from_raw_parts(self.memory.ptr.as_ptr(), self.len) }
    }

    /// The buffer, to fill by copying in; zeroes whatever was never written first
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        self.initialize();
        // SAFETY: the first `len <= init` bytes are initialized and owned by this buffer
        unsafe { std::slice::from_raw_parts_mut(self.memory.ptr.as_ptr(), self.len) }
    }

    /// Copies `data` into the buffer at `at`, which must not lie past the bytes written so far,
    /// so the written prefix stays contiguous; panics on a copy past the buffer's length
    pub(crate) fn copy_in(&mut self, at: usize, data: &[u8]) {
        let end = at
            .checked_add(data.len())
            .filter(|&end| end <= self.len && at <= self.memory.init)
            .expect("a copy into a pool buffer extends its written bytes within its length");
        // SAFETY: `at..end` lies within the `len <= capacity` bytes this buffer owns, and `data`
        // is a shared borrow, so it cannot overlap them
        unsafe {
            std::ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.memory.ptr.as_ptr().add(at),
                data.len(),
            );
        }
        self.memory.init = self.memory.init.max(end);
    }

    /// Fills the buffer through `read`, which is handed all `len` bytes, possibly
    /// uninitialized, writes from their start and returns how many it wrote; the buffer is then
    /// that long
    ///
    /// # Safety
    ///
    /// When `read` returns `Ok(n)` with `n <= len`, it must have initialized the first `n`
    /// bytes it was handed: they become readable through [`PoolBuffer::freeze`]
    pub(crate) unsafe fn fill(
        &mut self,
        read: impl FnOnce(&mut [MaybeUninit<u8>]) -> Result<usize>,
    ) -> Result<()> {
        // SAFETY: `len <= capacity` bytes owned by this buffer, as `MaybeUninit`, so `read` may
        // only write them
        let spare =
            unsafe { std::slice::from_raw_parts_mut(self.memory.ptr.as_ptr().cast(), self.len) };
        let written = read(spare)?;
        if written > self.len {
            bail!(
                "a read claimed {written} bytes of a {}-byte buffer",
                self.len
            );
        }
        self.memory.init = self.memory.init.max(written);
        self.len = written;
        Ok(())
    }

    /// Shortens the buffer to its first `len` bytes (a stream's last part, a direct read's
    /// tail); its budget share is kept until it comes back
    pub(crate) fn truncate(&mut self, len: usize) {
        self.len = self.len.min(len);
    }

    /// Shares the filled buffer without copying
    pub(crate) fn freeze(mut self) -> Bytes {
        self.initialize();
        Bytes::from_owner(Frozen(self))
    }

    /// Zeroes the bytes up to `len` that no read or write has touched yet
    fn initialize(&mut self) {
        let memory = &mut self.memory;
        if memory.init < self.len {
            // SAFETY: `init..len` lies inside the allocation
            unsafe {
                memory
                    .ptr
                    .as_ptr()
                    .add(memory.init)
                    .write_bytes(0, self.len - memory.init);
            }
            memory.init = self.len;
        }
    }
}

/// A buffer whose first `len` bytes are initialized, as [`Bytes`] shares it
struct Frozen(PoolBuffer);

impl AsRef<[u8]> for Frozen {
    fn as_ref(&self) -> &[u8] {
        let buffer = &self.0;
        // SAFETY: `freeze` initialized the first `len` bytes, and nothing writes them while
        // `Bytes` shares them
        unsafe { std::slice::from_raw_parts(buffer.memory.ptr.as_ptr(), buffer.len) }
    }
}

impl Drop for PoolBuffer {
    fn drop(&mut self) {
        self.pool
            .lent_units
            .fetch_sub(self.charge, Ordering::Relaxed);
        let memory = std::mem::replace(&mut self.memory, Allocation::new(0));
        if memory.capacity > 0 {
            self.pool
                .free
                .lock()
                .expect("pool lock")
                .buffers
                .push(memory);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn ptr(bytes: &Bytes) -> *const u8 {
        bytes.as_ptr()
    }

    #[tokio::test]
    async fn buffers_come_back_only_when_the_last_bytes_drop_and_are_reused() {
        let pool = BufferPool::new(8 * 1024);
        assert!(!pool.fits(8 * 1024 + 1));
        assert!(pool.acquire_capped(8 * 1024 + 1, None).await.is_err());
        assert_eq!(pool.buffers_of(4 * 1024), 2);

        let mut first = pool.acquire_capped(4096, None).await.unwrap();
        first.as_mut_slice().fill(7);
        let bytes = first.freeze();
        let first_ptr = ptr(&bytes);
        assert_eq!(first_ptr as usize % BUFFER_ALIGN, 0, "buffers are aligned");
        assert!(bytes.iter().all(|&byte| byte == 7));
        let clone = bytes.clone();
        let _second = pool.acquire_capped(4096, None).await.unwrap();
        // the budget is spent until both clones of the first buffer drop
        let waiting =
            tokio::time::timeout(Duration::from_millis(50), pool.acquire_capped(4096, None)).await;
        assert!(waiting.is_err());
        drop(bytes);
        let waiting =
            tokio::time::timeout(Duration::from_millis(50), pool.acquire_capped(4096, None)).await;
        assert!(waiting.is_err());
        drop(clone);
        let third = pool.acquire_capped(4000, None).await.unwrap();
        assert_eq!(third.len(), 4000);
        let third = third.freeze();
        assert_eq!(ptr(&third), first_ptr, "the freed buffer is reused");
        assert!(
            third.iter().all(|&byte| byte == 7),
            "a reused buffer keeps its bytes until they are written"
        );
        assert_eq!(pool.inner.free.lock().unwrap().allocated, 8192);
        drop(third);
        drop(_second);
        // a larger buffer evicts free ones to stay within the budget
        let big = pool.acquire_capped(8192, None).await.unwrap();
        assert_eq!(big.freeze().len(), 8192);
        assert_eq!(pool.inner.free.lock().unwrap().allocated, 8192);
    }

    #[tokio::test]
    async fn a_small_buffer_never_borrows_a_large_one_and_takes_a_whole_page() {
        // 12 KiB: one 8 KiB part and one small buffer, charged a whole 4 KiB page, at a time
        let pool = BufferPool::new(12 * 1024);
        assert_eq!(BufferPool::units_for(1), 4);
        drop(pool.acquire_capped(8192, None).await.unwrap());
        // the free 8 KiB buffer is too big for a one-page share, so a page is made instead
        let small = pool.acquire_capped(1024, None).await.unwrap();
        assert_eq!(small.memory.capacity, 4096);
        drop(small);
        // a small buffer of another size reuses that page rather than adding one
        let other = pool.acquire_capped(3000, None).await.unwrap();
        assert_eq!(other.memory.capacity, 4096);
        // the 8 KiB buffer is still there for the large part, and the pool holds 12 KiB in all
        let large = pool.acquire_capped(8192, None).await.unwrap();
        assert_eq!(large.memory.capacity, 8192);
        assert_eq!(pool.inner.free.lock().unwrap().allocated, 12 * 1024);
    }

    #[tokio::test]
    async fn a_fill_sets_the_length_and_only_untouched_bytes_are_zeroed() {
        let pool = BufferPool::new(8 << 20);
        let mut buffer = pool.acquire_capped(4 << 20, None).await.unwrap();
        assert_eq!(
            buffer.memory.ptr.as_ptr() as usize % BUFFER_ALIGN,
            0,
            "a buffer starts on a direct-read boundary"
        );
        // SAFETY: the read initializes the 100 bytes it reports
        unsafe {
            buffer
                .fill(|spare| {
                    for byte in &mut spare[..100] {
                        byte.write(9);
                    }
                    Ok(100)
                })
                .unwrap();
        }
        assert_eq!(buffer.len(), 100);
        // SAFETY: a count past the buffer is refused before any byte counts as initialized
        let claimed = unsafe { buffer.fill(|spare| Ok(spare.len() + 1)) };
        assert!(claimed.unwrap_err().to_string().contains("claimed"));
        let bytes = buffer.freeze();
        assert_eq!(&bytes[..], &[9; 100][..]);
        drop(bytes);

        // the same buffer again: its first 100 bytes stay as written, the rest reads as zero
        let buffer = pool.acquire_capped(4 << 20, None).await.unwrap();
        let bytes = buffer.freeze();
        assert_eq!(bytes.len(), 4 << 20);
        assert_eq!(&bytes[..100], &[9; 100][..]);
        assert!(bytes[100..].iter().all(|&byte| byte == 0));
    }

    #[tokio::test]
    async fn copies_in_build_a_contiguous_prefix_that_freezes_without_zeroing() {
        let pool = BufferPool::new(64 * 1024);
        let mut buffer = pool.acquire_capped(16 * 1024, None).await.unwrap();
        buffer.copy_in(0, &[1; 100]);
        buffer.copy_in(100, &[2; 50]);
        // a copy may rewrite bytes already written
        buffer.copy_in(40, &[3; 10]);
        buffer.truncate(150);
        let bytes = buffer.freeze();
        let mut expected = [vec![1; 100], vec![2; 50]].concat();
        expected[40..50].fill(3);
        assert_eq!(&bytes[..], &expected[..]);
    }

    #[tokio::test]
    #[should_panic(expected = "extends its written bytes")]
    async fn a_copy_that_would_leave_a_gap_of_unwritten_bytes_panics() {
        let pool = BufferPool::new(64 * 1024);
        let mut buffer = pool.acquire_capped(16 * 1024, None).await.unwrap();
        buffer.copy_in(10, &[1; 4]);
    }

    #[cfg(feature = "gcs-grpc")]
    #[tokio::test]
    async fn acquire_with_reserve_capped_accounts_for_and_releases_headroom() {
        let pool = BufferPool::new(16 * 1024);
        // fill free list with 16 KiB of idle buffers first to verify eviction under reservation
        let idle = pool.acquire_capped(16 * 1024, None).await.unwrap();
        drop(idle);
        assert_eq!(pool.lent_bytes(), 0);
        assert!(
            pool.acquire_with_reserve_capped(12 * 1024, 8 * 1024, None)
                .await
                .is_err()
        );
        let (buf, reserve) = pool
            .acquire_with_reserve_capped(8 * 1024, 8 * 1024, None)
            .await
            .unwrap();
        assert_eq!(buf.len(), 8 * 1024);
        assert_eq!(pool.lent_bytes(), 16 * 1024);
        assert_eq!(pool.peak_lent_bytes(), 16 * 1024);
        {
            let free = pool.inner.free.lock().unwrap();
            assert_eq!(free.reserved, 8 * 1024);
            assert!(free.allocated + free.reserved <= 16 * 1024);
        }
        drop(buf);
        assert_eq!(pool.lent_bytes(), 8 * 1024);
        drop(reserve);
        assert_eq!(pool.lent_bytes(), 0);
        assert_eq!(pool.inner.free.lock().unwrap().reserved, 0);
    }
}

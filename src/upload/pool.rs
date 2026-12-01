//! Part buffers under one memory budget, reused across parts and uploads
//!
//! A buffer is lent with its share of the budget and only comes back when the last [`Bytes`]
//! made from it drops, so a request body still held by the connection can never be overwritten
//! by the next part's read

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use eyre::{Result, bail, eyre};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The budget's unit; permits are counted in KiB so a 5 GiB part fits a `u32` permit count
const UNIT: u64 = 1024;

fn units(len: u64) -> u64 {
    len.div_ceil(UNIT)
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
    buffers: Vec<Vec<u8>>,
    allocated: u64,
}

/// Part buffers bounded by a memory budget
#[derive(Clone)]
pub(crate) struct BufferPool {
    inner: Arc<Inner>,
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
            bail!("a {len}-byte buffer is larger than the whole upload memory budget");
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
        let mut buffer = self.take(len);
        buffer.resize(len, 0);
        Ok(PoolBuffer {
            buffer,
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
    fn take(&self, len: usize) -> Vec<u8> {
        let share = units(len as u64) * UNIT;
        let mut free = self.inner.free.lock().expect("pool lock");
        let best = free
            .buffers
            .iter()
            .enumerate()
            .filter(|(_, buffer)| buffer.capacity() >= len && buffer.capacity() as u64 <= share)
            .min_by_key(|(_, buffer)| buffer.capacity())
            .map(|(index, _)| index);
        if let Some(index) = best {
            let mut buffer = free.buffers.swap_remove(index);
            buffer.truncate(len);
            return buffer;
        }
        // the caller holds `len` of the budget, so dropping free buffers always makes room
        let budget = self.inner.total_units * UNIT;
        while free.allocated + len as u64 > budget {
            let Some(index) = (0..free.buffers.len()).max_by_key(|&i| free.buffers[i].capacity())
            else {
                break;
            };
            let dropped = free.buffers.swap_remove(index);
            free.allocated -= dropped.capacity() as u64;
        }
        let buffer = Vec::with_capacity(len);
        free.allocated += buffer.capacity() as u64;
        buffer
    }
}

/// A lent buffer; it goes back to the pool when dropped, or, once frozen, when the last
/// [`Bytes`] clone drops
pub(crate) struct PoolBuffer {
    buffer: Vec<u8>,
    pool: Arc<Inner>,
    /// Budget [`UNIT`]s this buffer holds, whatever its length after a truncate
    charge: u64,
    // released after `Drop::drop` has put the buffer back
    _permit: OwnedSemaphorePermit,
    // optional lane-cap permit released after `_permit`
    _cap: Option<OwnedSemaphorePermit>,
}

impl PoolBuffer {
    /// The buffer, to fill
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.buffer
    }

    /// Shortens the buffer to its first `len` bytes (a stream's last part); its budget share
    /// is kept until it comes back
    pub(crate) fn truncate(&mut self, len: usize) {
        self.buffer.truncate(len);
    }

    /// Shares the filled buffer without copying
    pub(crate) fn freeze(self) -> Bytes {
        Bytes::from_owner(self)
    }
}

impl AsRef<[u8]> for PoolBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.buffer
    }
}

impl Drop for PoolBuffer {
    fn drop(&mut self) {
        self.pool
            .lent_units
            .fetch_sub(self.charge, Ordering::Relaxed);
        let buffer = std::mem::take(&mut self.buffer);
        if buffer.capacity() > 0 {
            self.pool
                .free
                .lock()
                .expect("pool lock")
                .buffers
                .push(buffer);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn buffers_come_back_only_when_the_last_bytes_drop_and_are_reused() {
        let pool = BufferPool::new(8 * 1024);
        assert!(!pool.fits(8 * 1024 + 1));
        assert!(pool.acquire_capped(8 * 1024 + 1, None).await.is_err());
        assert_eq!(pool.buffers_of(4 * 1024), 2);

        let mut first = pool.acquire_capped(4096, None).await.unwrap();
        first.as_mut_slice().fill(7);
        let first_ptr = first.as_ref().as_ptr();
        let bytes = first.freeze();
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
        assert_eq!(third.as_ref().len(), 4000);
        assert_eq!(
            third.as_ref().as_ptr(),
            first_ptr,
            "the freed buffer is reused"
        );
        assert_eq!(pool.inner.free.lock().unwrap().allocated, 8192);
        drop(third);
        drop(_second);
        // a larger buffer evicts free ones to stay within the budget
        let big = pool.acquire_capped(8192, None).await.unwrap();
        assert_eq!(big.as_ref().len(), 8192);
        assert_eq!(pool.inner.free.lock().unwrap().allocated, 8192);
    }

    #[tokio::test]
    async fn a_small_buffer_never_borrows_a_large_one() {
        // 9 KiB: one 8 KiB part and one 1 KiB part at a time
        let pool = BufferPool::new(9 * 1024);
        drop(pool.acquire_capped(8192, None).await.unwrap());
        // the free 8 KiB buffer is too big for a 1 KiB share, so a 1 KiB one is made instead
        let small = pool.acquire_capped(1024, None).await.unwrap();
        assert_eq!(small.buffer.capacity(), 1024);
        // the 8 KiB buffer is still there for the large part, and the pool holds 9 KiB in all
        let large = pool.acquire_capped(8192, None).await.unwrap();
        assert_eq!(large.buffer.capacity(), 8192);
        assert_eq!(pool.inner.free.lock().unwrap().allocated, 9 * 1024);
    }
}

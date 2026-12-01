//! Part buffers under one memory budget, reused across parts and uploads
//!
//! A buffer is lent with its share of the budget and only comes back when the last [`Bytes`]
//! made from it drops, so a request body still held by the connection can never be overwritten
//! by the next part's read
//!
//! A buffer is filled straight from its file into unused capacity: zeroing tens of MiB before a
//! read overwrites them cost more CPU than the read itself

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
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
            }),
        }
    }

    /// Whether one buffer of `len` bytes fits the budget at all
    pub(crate) fn fits(&self, len: u64) -> bool {
        units(len) <= self.inner.total_units
    }

    /// Whole buffers of `len` bytes the budget holds at once
    pub(crate) fn buffers_of(&self, len: u64) -> u64 {
        self.inner.total_units / units(len).max(1)
    }

    /// Waits for `len` bytes of the budget and lends an empty buffer with room for exactly
    /// `len` bytes, to [`fill`](PoolBuffer::fill); refuses a length the budget can never hold
    /// rather than waiting forever
    pub(crate) async fn acquire(&self, len: u64) -> Result<PoolBuffer> {
        if !self.fits(len) {
            bail!("a {len}-byte buffer is larger than the whole upload memory budget");
        }
        let permits = u32::try_from(units(len)).map_err(|_| eyre!("buffer too large"))?;
        let permit = self
            .inner
            .memory
            .clone()
            .acquire_many_owned(permits)
            .await
            .map_err(|_| eyre!("buffer pool closed"))?;
        let len = usize::try_from(len).map_err(|_| eyre!("buffer too large"))?;
        Ok(PoolBuffer {
            buffer: self.take(len),
            len,
            pool: self.inner.clone(),
            _permit: permit,
        })
    }

    /// The smallest free buffer that holds `len` bytes, emptied, or a new one once free buffers have been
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
            buffer.clear();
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
    /// The length it was lent for, which a fill reaches
    len: usize,
    pool: Arc<Inner>,
    // released after `Drop::drop` has put the buffer back
    _permit: OwnedSemaphorePermit,
}

impl PoolBuffer {
    /// Reads the buffer's whole length from `file` at `offset`, at most `max_read` bytes per
    /// `pread`, without zeroing the memory first; ending early is `UnexpectedEof`
    pub(crate) fn fill(&mut self, file: &File, mut offset: u64, max_read: usize) -> io::Result<()> {
        self.buffer.clear();
        while self.buffer.len() < self.len {
            let room = (self.len - self.buffer.len()).min(max_read.max(1));
            let spare = &mut self.buffer.spare_capacity_mut()[..room];
            let at = libc::off_t::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset too large"))?;
            // SAFETY: `spare` is `room` bytes of this vector's unused capacity, valid for writes
            // for the call; the descriptor is owned by `file`
            let read = unsafe {
                libc::pread(
                    file.as_raw_fd(),
                    spare.as_mut_ptr().cast::<libc::c_void>(),
                    room,
                    at,
                )
            };
            let read = match read {
                -1 => {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(err);
                }
                0 => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
                read => read as usize,
            };
            // SAFETY: pread initialized the first `read` bytes of the spare capacity, and
            // `read <= room`, which is within capacity
            unsafe { self.buffer.set_len(self.buffer.len() + read) };
            offset += read as u64;
        }
        Ok(())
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
    use std::io::Write;
    use std::time::Duration;

    use super::*;

    /// A file of `len` bytes, each `fill`
    fn file_of(len: usize, fill: u8) -> File {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&vec![fill; len]).unwrap();
        file
    }

    #[tokio::test]
    async fn buffers_come_back_only_when_the_last_bytes_drop_and_are_reused() {
        let pool = BufferPool::new(8 * 1024);
        assert!(!pool.fits(8 * 1024 + 1));
        assert!(pool.acquire(8 * 1024 + 1).await.is_err());
        assert_eq!(pool.buffers_of(4 * 1024), 2);

        let mut first = pool.acquire(4096).await.unwrap();
        // read in slices smaller than the buffer
        first.fill(&file_of(4096, 7), 0, 1000).unwrap();
        assert_eq!(first.as_ref(), &[7u8; 4096][..]);
        let first_ptr = first.as_ref().as_ptr();
        let bytes = first.freeze();
        let clone = bytes.clone();
        let _second = pool.acquire(4096).await.unwrap();
        // the budget is spent until both clones of the first buffer drop
        let waiting = tokio::time::timeout(Duration::from_millis(50), pool.acquire(4096)).await;
        assert!(waiting.is_err());
        drop(bytes);
        let waiting = tokio::time::timeout(Duration::from_millis(50), pool.acquire(4096)).await;
        assert!(waiting.is_err());
        drop(clone);
        let mut third = pool.acquire(4000).await.unwrap();
        // a reused buffer starts empty and is filled to exactly its new length
        assert!(third.as_ref().is_empty());
        third.fill(&file_of(5000, 9), 1000, 1 << 20).unwrap();
        assert_eq!(third.as_ref(), &[9u8; 4000][..]);
        // a file that ends early is an error, not a short buffer
        let err = third.fill(&file_of(3000, 1), 0, 1 << 20).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(
            third.as_ref().as_ptr(),
            first_ptr,
            "the freed buffer is reused"
        );
        assert_eq!(pool.inner.free.lock().unwrap().allocated, 8192);
        drop(third);
        drop(_second);
        // a larger buffer evicts free ones to stay within the budget
        let mut big = pool.acquire(8192).await.unwrap();
        big.fill(&file_of(8192, 3), 0, 1 << 20).unwrap();
        assert_eq!(big.as_ref().len(), 8192);
        assert_eq!(pool.inner.free.lock().unwrap().allocated, 8192);
    }

    #[tokio::test]
    async fn a_small_buffer_never_borrows_a_large_one() {
        // 9 KiB: one 8 KiB part and one 1 KiB part at a time
        let pool = BufferPool::new(9 * 1024);
        drop(pool.acquire(8192).await.unwrap());
        // the free 8 KiB buffer is too big for a 1 KiB share, so a 1 KiB one is made instead
        let small = pool.acquire(1024).await.unwrap();
        assert_eq!(small.buffer.capacity(), 1024);
        // the 8 KiB buffer is still there for the large part, and the pool holds 9 KiB in all
        let large = pool.acquire(8192).await.unwrap();
        assert_eq!(large.buffer.capacity(), 8192);
        assert_eq!(pool.inner.free.lock().unwrap().allocated, 9 * 1024);
    }
}

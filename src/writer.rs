//! Bounded-memory positional writes into `<dest>.blob-beam.part`
//!
//! Network bytes are coalesced into buffers of about 2 MiB and written with `pwrite` on the
//! blocking pool, so disk I/O never stalls a network read; a shared semaphore bounds the buffers
//! in flight across every file

use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use eyre::Result;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::cache::drop_page_cache;
use crate::workfile::{LockedFile, open_locked};

/// Writes one file can have in flight; [`PartFile::quiesce`] takes them all to wait for the rest
const MAX_IN_FLIGHT: u32 = 1 << 16;

/// The locked `.blob-beam.part` file shared by every range worker of one download
#[derive(Debug)]
pub(crate) struct PartFile {
    file: Arc<LockedFile>,
    write_permits: Arc<Semaphore>,
    /// One permit per write submitted to the blocking pool and not yet landed
    in_flight: Arc<Semaphore>,
}

impl PartFile {
    /// Opens and locks `path` without truncating it, so a resume can inspect it first; fails
    /// at once while another download holds it
    pub(crate) fn lock(path: &Path, write_permits: Arc<Semaphore>) -> Result<Self> {
        Ok(Self {
            file: Arc::new(open_locked(path, "download of the same file")?),
            write_permits,
            in_flight: Arc::new(Semaphore::new(MAX_IN_FLIGHT as usize)),
        })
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

    /// A writer for consecutive bytes starting at `offset`
    pub(crate) fn writer(&self, offset: u64, coalesce: usize) -> ChunkWriter<'_> {
        ChunkWriter {
            part: self,
            buffer: BytesMut::new(),
            next_offset: offset,
            coalesce,
            pending: Vec::new(),
        }
    }
}

/// Coalesces one range's bytes and submits them as positional writes
pub(crate) struct ChunkWriter<'a> {
    part: &'a PartFile,
    buffer: BytesMut,
    /// The offset just past every byte accepted so far (buffered or submitted)
    next_offset: u64,
    coalesce: usize,
    pending: Vec<JoinHandle<io::Result<()>>>,
}

impl ChunkWriter<'_> {
    /// The offset the next accepted byte goes to
    pub(crate) fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// Accepts bytes, submitting a write once the buffer reaches the coalesce size
    pub(crate) async fn push(&mut self, data: &[u8]) -> io::Result<()> {
        self.buffer.extend_from_slice(data);
        self.next_offset += data.len() as u64;
        if self.buffer.len() >= self.coalesce {
            self.flush().await?;
        }
        Ok(())
    }

    /// Submits whatever is buffered
    pub(crate) async fn flush(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let data: Bytes = self.buffer.split().freeze();
        let offset = self.next_offset - data.len() as u64;
        let permit = self
            .part
            .write_permits
            .clone()
            .acquire_owned()
            .await
            .map_err(io::Error::other)?;
        let in_flight = self
            .part
            .in_flight
            .clone()
            .acquire_owned()
            .await
            .map_err(io::Error::other)?;
        let file = self.part.file.clone();
        self.pending.push(tokio::task::spawn_blocking(move || {
            let result = file.write_all_at(&data, offset);
            // the handle goes before the in-flight permit: once `quiesce` returns, no write still
            // holds the locked file open, so a download that gives up releases its lock at once
            drop(file);
            drop((permit, in_flight));
            result
        }));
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
    async fn settle(&mut self) -> io::Result<()> {
        let mut first = Ok(());
        for handle in self.pending.drain(..) {
            let result = handle.await.map_err(io::Error::other).and_then(|done| done);
            if first.is_ok() {
                first = result;
            }
        }
        first
    }

    /// Drops buffered bytes, waits for submitted writes, and continues at `offset`
    pub(crate) async fn rewind(&mut self, offset: u64) -> io::Result<()> {
        self.buffer.clear();
        self.settle().await?;
        self.next_offset = offset;
        Ok(())
    }

    /// Submits the rest and waits for every write of this range to land
    pub(crate) async fn finish(mut self) -> io::Result<()> {
        let flushed = self.flush().await;
        let settled = self.settle().await;
        flushed.and(settled)
    }
}

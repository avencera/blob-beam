//! Bounded-memory positional writes into `<dest>.blob-beam.part`
//!
//! Network chunks are kept as received (no copy) until about 2 MiB have gathered, then written
//! with one vectored `pwritev` on the blocking pool, so disk I/O never stalls a network read; a
//! shared semaphore bounds the batches in flight across every file

use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use eyre::Result;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::cache::drop_page_cache;
use crate::workfile::open_locked;

/// Writes one file can have in flight; [`PartFile::quiesce`] takes them all to wait for the rest
const MAX_IN_FLIGHT: u32 = 1 << 16;

/// The most slices one `pwritev` takes (Linux's `IOV_MAX`)
const MAX_SLICES: usize = 1024;

/// The locked `.blob-beam.part` file shared by every range worker of one download
#[derive(Debug)]
pub(crate) struct PartFile {
    file: Arc<File>,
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
            slices: Vec::new(),
            buffered: 0,
            next_offset: offset,
            coalesce,
            pending: Vec::new(),
        }
    }
}

/// Gathers one range's bytes and submits them as positional writes
pub(crate) struct ChunkWriter<'a> {
    part: &'a PartFile,
    /// Received chunks not yet submitted, in order; they end at `next_offset`
    slices: Vec<Bytes>,
    /// The bytes in `slices`
    buffered: usize,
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

    /// Accepts a chunk without copying it, submitting a write once the gathered chunks reach
    /// the coalesce size
    pub(crate) async fn push(&mut self, data: Bytes) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.buffered += data.len();
        self.next_offset += data.len() as u64;
        self.slices.push(data);
        if self.buffered >= self.coalesce || self.slices.len() >= MAX_SLICES {
            self.flush().await?;
        }
        Ok(())
    }

    /// Submits whatever is buffered
    pub(crate) async fn flush(&mut self) -> io::Result<()> {
        if self.slices.is_empty() {
            return Ok(());
        }
        let slices = std::mem::take(&mut self.slices);
        let offset = self.next_offset - std::mem::take(&mut self.buffered) as u64;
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
            let result = write_all_vectored_at(&file, &slices, offset);
            // the chunks pin the network buffers they came from, so they go as soon as written
            drop(slices);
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
        self.slices.clear();
        self.buffered = 0;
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

/// Writes every byte of `slices`, back to back, at `offset`
#[cfg(target_os = "linux")]
fn write_all_vectored_at(file: &File, slices: &[Bytes], mut offset: u64) -> io::Result<()> {
    use std::io::IoSlice;
    use std::os::fd::AsRawFd;

    // the first unwritten slice and how much of it is already written
    let (mut index, mut skip) = (0usize, 0usize);
    while index < slices.len() {
        let batch: Vec<IoSlice<'_>> = slices[index..]
            .iter()
            .take(MAX_SLICES)
            .enumerate()
            .map(|(at, slice)| IoSlice::new(if at == 0 { &slice[skip..] } else { slice }))
            .collect();
        let at = libc::off_t::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset too large"))?;
        let count = libc::c_int::try_from(batch.len()).expect("at most MAX_SLICES");
        // SAFETY: `IoSlice` is ABI-compatible with `iovec`, and every slice borrows memory that
        // outlives the call; the descriptor is owned by `file`
        let written = unsafe {
            libc::pwritev(
                file.as_raw_fd(),
                batch.as_ptr().cast::<libc::iovec>(),
                count,
                at,
            )
        };
        let written = match written {
            -1 => {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            0 => return Err(io::Error::from(io::ErrorKind::WriteZero)),
            written => written as usize,
        };
        offset += written as u64;
        // step past whole slices, then into a partly written one
        let mut left = written;
        while left > 0 {
            let rest = slices[index].len() - skip;
            if left >= rest {
                left -= rest;
                index += 1;
                skip = 0;
            } else {
                skip += left;
                left = 0;
            }
        }
    }
    Ok(())
}

/// Writes every byte of `slices`, back to back, at `offset`
#[cfg(not(target_os = "linux"))]
fn write_all_vectored_at(file: &File, slices: &[Bytes], mut offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;

    for slice in slices {
        file.write_all_at(slice, offset)?;
        offset += slice.len() as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn gathered_chunks_land_in_order_across_flushes_and_rewinds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.part");
        let part = PartFile::lock(&path, Arc::new(Semaphore::new(4))).unwrap();
        part.reset(Some(10_000)).unwrap();
        let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
        // odd-sized chunks, a coalesce size that splits them unevenly, and more chunks than one
        // pwritev takes
        let mut writer = part.writer(0, 3000);
        for piece in data[..2500].chunks(7) {
            writer.push(Bytes::copy_from_slice(piece)).await.unwrap();
        }
        writer.flush().await.unwrap();
        // a rewind drops what is buffered and continues at the given offset
        writer.push(Bytes::from_static(b"garbage")).await.unwrap();
        writer.rewind(2500).await.unwrap();
        writer.push(Bytes::new()).await.unwrap();
        for piece in data[2500..].chunks(1) {
            writer.push(Bytes::copy_from_slice(piece)).await.unwrap();
        }
        assert_eq!(writer.next_offset(), 10_000);
        writer.finish().await.unwrap();
        part.quiesce().await;
        assert_eq!(std::fs::read(&path).unwrap(), data);

        // more slices than one pwritev takes go in batches, at the asked-for offset
        let file = File::create(dir.path().join("y")).unwrap();
        let slices: Vec<Bytes> = data.chunks(3).map(Bytes::copy_from_slice).collect();
        assert!(slices.len() > MAX_SLICES);
        write_all_vectored_at(&file, &slices, 5).unwrap();
        let written = std::fs::read(dir.path().join("y")).unwrap();
        assert_eq!(&written[5..], &data[..]);
    }
}

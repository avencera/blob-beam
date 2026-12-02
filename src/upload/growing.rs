//! Files another task is still appending to: a [`GrowingFile`] is uploaded part by part as its
//! producer commits bytes ([`GrowingLen`]), so the upload overlaps the writing

use std::fmt;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use eyre::{Result, WrapErr, bail, eyre};
use tokio::sync::watch;

use crate::cache::drop_page_cache;
use crate::upload::file::{FileIdentity, read_file_exact_at};
use crate::upload::limits::{ChecksumMode, Overwrite};
use crate::upload::metadata::ObjectMetadata;
use crate::upload::pool::PoolBuffer;
use crate::upload::streaming::{StreamDigest, StreamLayout};
use crate::upload::target::S3ObjectTarget;

/// How much of a [`GrowingFile`] its producer has written, sent on a
/// [`tokio::sync::watch`] channel after each flush
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrowingLen {
    /// At least this many bytes are written, flushed and final; more may follow
    Committed(u64),
    /// The file is complete at exactly this many bytes
    Final(u64),
}

/// A file another task is still appending to, opened once so every read goes through one
/// descriptor, with the producer's progress channel. Clones share the descriptor and follow
/// the same channel
///
/// # The producer contract
///
/// - The producer only appends. Bytes it has reported as [`GrowingLen::Committed`] are written,
///   flushed (visible to another descriptor's `pread`) and never rewritten.
/// - It reports lengths that never go back, then exactly one [`GrowingLen::Final`] with the
///   file's complete length. Dropping the sender without `Final` fails the upload, and its
///   multipart upload is aborted, so a truncated object is never completed.
/// - The checks on each length see only the latest value on the channel, since a watch keeps
///   no history: a length that went back and forward again between two of them, or a rewrite
///   inside the committed bytes, goes unseen. The append-only contract is the guarantee; the
///   checks catch the mistakes they can.
/// - The path keeps naming the same file (device and inode) until the upload ends; a file
///   renamed over it, or removed, fails the upload. Once `Final` is sent the file must stay
///   exactly as it is until the upload ends (the usual unchanged-file check applies from there).
///
/// Producers known to meet it: append-only writers such as spark-store's `write_zblk`, and
/// tar/zstd bundle writers. Tantivy's own segment files (`.store`, `.fast`, `.term`,
/// `.fieldnorm`) are not written strictly append-only while open, so upload them only once
/// closed, as ordinary files.
///
/// # No resume
///
/// A growing-file upload keeps no journal, so a crash or a failed run cannot resume it: run it
/// again from the start. An interrupted run, or an [`crate::upload::Uploader::upload_growing`]
/// future that is dropped, aborts its multipart upload (best effort). A killed process, or a
/// dropped [`crate::upload::Uploader::upload_plan`] future, leaves it to `blob-beam uploads
/// abort` or an `AbortIncompleteMultipartUpload` lifecycle rule.
#[derive(Clone)]
pub struct GrowingFile {
    handle: Arc<Handle>,
    progress: watch::Receiver<GrowingLen>,
}

/// The open file and the identity its path must keep
struct Handle {
    file: File,
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl GrowingFile {
    /// Opens the file at `path`, which must already exist as a regular file, and follows
    /// `progress` for how much of it is ready
    pub fn open(path: impl AsRef<Path>, progress: watch::Receiver<GrowingLen>) -> Result<Self> {
        let path = path.as_ref();
        // non-blocking, so a FIFO with no writer reaches the regular-file check instead of
        // hanging the open; the flag changes nothing for reads of a regular file
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
            .wrap_err_with(|| format!("opening {}", path.display()))?;
        let meta = file
            .metadata()
            .wrap_err_with(|| format!("reading the metadata of {}", path.display()))?;
        if !meta.is_file() {
            bail!("{} is not a regular file", path.display());
        }
        Ok(Self {
            handle: Arc::new(Handle {
                file,
                path: path.to_path_buf(),
                dev: meta.dev(),
                ino: meta.ino(),
            }),
            progress,
        })
    }

    /// The path the file was opened from
    pub fn path(&self) -> &Path {
        &self.handle.path
    }
}

impl fmt::Debug for GrowingFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrowingFile")
            .field("path", &self.handle.path)
            .field("progress", &*self.progress.borrow())
            .finish_non_exhaustive()
    }
}

/// An upload of a [`GrowingFile`]; [`crate::upload::Uploader::prepare_growing`] checks it can
/// run
///
/// A growing file can carry no [`crate::upload::ContentDigest::Metadata`] hash, which would
/// have to be sent before the bytes exist, so its digest is a [`StreamDigest`]. It belongs in
/// no [`crate::upload::WholeFileDigest`] group either, since those name
/// [`crate::upload::UploadPlan::jobs`] only
#[derive(Clone, Debug)]
pub struct GrowingJob {
    /// The file and its producer's progress
    pub source: GrowingFile,
    /// The object to write
    pub target: S3ObjectTarget,
    /// User metadata for the new object
    pub metadata: ObjectMetadata,
    /// What the upload may replace
    pub overwrite: Overwrite,
    /// Whether the upload also reports the object's BLAKE3
    pub digest: StreamDigest,
    /// The size the file is expected to reach: it picks the part size (grown so 10,000 parts
    /// cover it) and orders the job among a plan's multipart uploads (largest first). A file
    /// that outgrows the 10,000 parts of that size fails before its part 10,001 is sent
    pub expected_len: u64,
}

/// A [`GrowingJob`] that [`crate::upload::Uploader::prepare_growing`] found feasible
#[derive(Clone, Debug)]
pub struct PreparedGrowing {
    pub(crate) job: GrowingJob,
    pub(crate) layout: StreamLayout,
    pub(crate) checksum: ChecksumMode,
    pub(crate) workers: usize,
}

impl PreparedGrowing {
    /// The job
    pub fn job(&self) -> &GrowingJob {
        &self.job
    }

    /// The part size and the longest file it allows
    pub fn layout(&self) -> StreamLayout {
        self.layout
    }

    /// The checksum that will be sent
    pub fn checksum(&self) -> ChecksumMode {
        self.checksum
    }

    /// Parts read or sent at once when uploaded alone ([`crate::upload::Uploader::upload_growing`])
    pub fn workers(&self) -> usize {
        self.workers
    }
}

/// One run's view of a growing file, as a session reads it: committed bytes, and once `Final`
/// is seen, the identity the file must keep until the upload ends
#[derive(Clone)]
pub(crate) struct GrowingOrigin {
    handle: Arc<Handle>,
    sealed: Arc<OnceLock<FileIdentity>>,
}

impl GrowingOrigin {
    pub(crate) fn path(&self) -> &Path {
        &self.handle.path
    }

    /// Reads `len` committed bytes at `offset` into `buffer`, which is `len` long, blocking;
    /// they were just written, so a buffered read finds them in the page cache
    pub(crate) fn read_into(&self, buffer: &mut PoolBuffer, offset: u64, len: u64) -> Result<()> {
        if buffer.len() as u64 != len {
            bail!(
                "a {len}-byte read of a growing file into {} bytes",
                buffer.len()
            );
        }
        read_file_exact_at(
            &self.handle.file,
            &self.handle.path,
            buffer.as_mut_slice(),
            offset,
        )
    }

    /// Drops the whole file from the page cache, once its upload is over
    pub(crate) fn drop_cache(&self) {
        drop_page_cache(&self.handle.file, 0, 0);
    }

    /// Fails unless `Final` was seen and the file is still exactly as it was then, under the
    /// same path
    pub(crate) fn check_unchanged(&self) -> Result<()> {
        let Some(sealed) = self.sealed.get() else {
            bail!(
                "{} has no final length yet, so nothing can be committed",
                self.path().display()
            );
        };
        self.check_path()?;
        let meta =
            self.handle.file.metadata().wrap_err_with(|| {
                format!("re-reading the metadata of {}", self.path().display())
            })?;
        let now = FileIdentity::of(&meta);
        if now != *sealed {
            bail!(
                "{} changed after its final length was sent (size {} -> {}, mtime {} -> {}); nothing was committed",
                self.path().display(),
                sealed.size,
                now.size,
                sealed.mtime_ns,
                now.mtime_ns
            );
        }
        Ok(())
    }

    /// Fails if the path no longer names the opened file
    fn check_path(&self) -> Result<()> {
        let handle = &self.handle;
        let meta = std::fs::metadata(&handle.path).wrap_err_with(|| {
            format!(
                "{} was removed or renamed while it was uploaded as a growing file",
                handle.path.display()
            )
        })?;
        if (meta.dev(), meta.ino()) != (handle.dev, handle.ino) {
            bail!(
                "{} was replaced by another file (inode {} -> {}) while it was uploaded as a growing file; nothing was committed",
                handle.path.display(),
                handle.ino,
                meta.ino()
            );
        }
        Ok(())
    }
}

/// Follows a producer's [`GrowingLen`]s for one run and checks each against the file
pub(crate) struct Growth {
    progress: watch::Receiver<GrowingLen>,
    origin: GrowingOrigin,
    committed: u64,
    final_len: Option<u64>,
    max_len: u64,
}

impl Growth {
    /// Starts following `file`'s producer; refuses a file longer than `max_len`. Nothing is
    /// observed yet: call [`Growth::observe`] for the current value
    pub(crate) fn new(file: &GrowingFile, max_len: u64) -> (Self, GrowingOrigin) {
        let origin = GrowingOrigin {
            handle: file.handle.clone(),
            sealed: Arc::new(OnceLock::new()),
        };
        (
            Self {
                progress: file.progress.clone(),
                origin: origin.clone(),
                committed: 0,
                final_len: None,
                max_len,
            },
            origin,
        )
    }

    /// Bytes that may be read: everything committed, or the whole file once final
    pub(crate) fn committed(&self) -> u64 {
        self.committed
    }

    /// The file's length, once the producer sent `Final`
    pub(crate) fn final_len(&self) -> Option<u64> {
        self.final_len
    }

    /// Takes the producer's latest length and checks it: lengths never go back, nothing
    /// follows `Final`, the file is no longer than `max_len`, holds every committed byte, is
    /// exactly `Final` long once final, and its path still names the opened file
    pub(crate) fn observe(&mut self) -> Result<()> {
        let path = self.origin.path().display().to_string();
        let latest = *self.progress.borrow_and_update();
        match (self.final_len, latest) {
            (Some(done), GrowingLen::Final(len)) if len == done => return Ok(()),
            (Some(done), other) => {
                bail!("the producer of {path} sent {other:?} after Final({done})")
            }
            (None, GrowingLen::Committed(len)) => {
                if len < self.committed {
                    bail!(
                        "the producer of {path} went back from {} to {len} committed bytes",
                        self.committed
                    );
                }
                self.committed = len;
            }
            (None, GrowingLen::Final(len)) => {
                if len < self.committed {
                    bail!(
                        "the producer of {path} sent Final({len}), shorter than the {} bytes it had already committed (and that may already be sent)",
                        self.committed
                    );
                }
                self.committed = len;
                self.final_len = Some(len);
            }
        }
        if self.committed > self.max_len {
            bail!(
                "{path} grew to {} bytes, past the {} that the most parts of this upload's part size hold; give a larger expected length",
                self.committed,
                self.max_len
            );
        }
        self.origin.check_path()?;
        let meta = self
            .origin
            .handle
            .file
            .metadata()
            .wrap_err_with(|| format!("re-reading the metadata of {path}"))?;
        if meta.len() < self.committed {
            bail!(
                "{path} holds {} bytes, but its producer reported {} as written; was it truncated, or is the producer not flushing?",
                meta.len(),
                self.committed
            );
        }
        if let Some(len) = self.final_len {
            if meta.len() != len {
                bail!(
                    "{path} is {} bytes, not the Final({len}) its producer sent",
                    meta.len()
                );
            }
            let _ = self.origin.sealed.set(FileIdentity::of(&meta));
        }
        Ok(())
    }

    /// Waits for the producer's next length and observes it; fails if the producer went away
    /// without sending `Final`
    pub(crate) async fn changed(&mut self) -> Result<()> {
        let closed = self.progress.changed().await.is_err();
        self.observe()?;
        if closed && self.final_len.is_none() {
            return Err(eyre!(
                "the producer of {} went away without sending its final length; nothing was committed",
                self.origin.path().display()
            ));
        }
        Ok(())
    }
}

//! Uploads of bytes whose total length is not known when the upload starts: an
//! [`UploadWriter`] fed by the caller (a compressor, an archive writer, stdin), and the part
//! layout it shares with [`crate::upload::GrowingFile`] uploads

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use eyre::{Result, bail, eyre};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWrite;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

use crate::s3proto::PartNumber;
use crate::upload::UploadReport;
use crate::upload::digest::ContentDigest;
use crate::upload::limits::{MAX_PARTS, Overwrite, PartSize, Provider, format_bytes};
use crate::upload::metadata::ObjectMetadata;
use crate::upload::pool::{BufferPool, PoolBuffer};
use crate::upload::scheduler::FailureSignal;
use crate::upload::session::WriterMsg;
use crate::upload::target::S3ObjectTarget;

const MIB: u64 = 1 << 20;

/// Whether a stream's upload also computes its BLAKE3
///
/// [`ContentDigest::Metadata`] has no counterpart: its hash must be sent before the bytes, which
/// a stream does not have yet
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamDigest {
    /// No BLAKE3
    #[default]
    None,
    /// Hash every part buffer as it is sent and return the object's BLAKE3 in
    /// [`UploadReport::blake3`]; parts are then a power of two in size
    Report,
}

impl From<StreamDigest> for ContentDigest {
    fn from(digest: StreamDigest) -> Self {
        match digest {
            StreamDigest::None => Self::None,
            StreamDigest::Report => Self::Report,
        }
    }
}

/// How a stream's part size is chosen, once, before its length is known
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StreamPartSize {
    /// The uploader's configured part size ([`crate::upload::UploadBudget::part_size`]), so the
    /// stream may reach 10,000 of them: 625 GiB with the default 64 MiB parts
    #[default]
    Default,
    /// The length the stream is expected to reach: the configured part size, grown until 10,000
    /// parts cover it
    SizeHint(u64),
    /// Exactly this part size
    Exact(PartSize),
}

/// A stream's fixed part size and the longest stream it allows
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct StreamLayout {
    part_size: u64,
    max_len: u64,
}

impl StreamLayout {
    /// Picks the part size `sizing` asks for, from `base` (the configured part size): a power
    /// of two for [`StreamDigest::Report`], and at most one `provider` request
    pub(crate) fn new(
        sizing: StreamPartSize,
        digest: StreamDigest,
        base: PartSize,
        provider: Provider,
    ) -> Result<Self> {
        let report = digest == StreamDigest::Report;
        let base = if report {
            base.get().next_power_of_two()
        } else {
            base.get()
        };
        let part_size = match sizing {
            StreamPartSize::Default => base,
            StreamPartSize::Exact(size) => {
                if report && !size.get().is_power_of_two() {
                    bail!(
                        "a BLAKE3 report needs a power-of-two part size, not {}",
                        format_bytes(size.get())
                    );
                }
                size.get()
            }
            StreamPartSize::SizeHint(hint) => {
                if hint > provider.max_object() {
                    bail!(
                        "a stream of {} is larger than the {} objects {provider} stores",
                        format_bytes(hint),
                        format_bytes(provider.max_object())
                    );
                }
                let parts = u64::from(MAX_PARTS);
                if report {
                    let mut size = base;
                    while hint.div_ceil(size) > parts {
                        size *= 2;
                    }
                    size
                } else {
                    base.max(hint.div_ceil(parts).div_ceil(MIB) * MIB)
                }
            }
        };
        if part_size > provider.max_request() {
            bail!(
                "{} parts are larger than the {} one {provider} request takes",
                format_bytes(part_size),
                format_bytes(provider.max_request())
            );
        }
        Ok(Self {
            part_size,
            max_len: (part_size * u64::from(MAX_PARTS)).min(provider.max_object()),
        })
    }

    /// Lowers the part cap below S3's 10,000, so tests reach it with a few parts
    pub(crate) fn with_max_parts(self, max_parts: u16) -> Self {
        Self {
            max_len: self.max_len.min(self.part_size * u64::from(max_parts)),
            ..self
        }
    }

    /// The size of every part but the last
    pub fn part_size(self) -> u64 {
        self.part_size
    }

    /// The longest stream: 10,000 parts, or less if the provider stores less
    pub fn max_len(self) -> u64 {
        self.max_len
    }

    /// Why a stream past [`StreamLayout::max_len`] fails
    pub(crate) fn too_long(self) -> eyre::Report {
        eyre!(
            "the stream outgrew {} bytes, the most {} parts of {} hold here; give a larger size hint or part size",
            self.max_len,
            self.max_len.div_ceil(self.part_size),
            format_bytes(self.part_size)
        )
    }
}

/// A stream to upload; [`crate::upload::Uploader::writer`] checks it can run and returns its
/// [`UploadWriter`]
#[derive(Clone, Debug)]
pub struct WriterJob {
    /// The object to write
    pub target: S3ObjectTarget,
    /// User metadata for the new object
    pub metadata: ObjectMetadata,
    /// What the upload may replace
    pub overwrite: Overwrite,
    /// Whether the upload also reports the object's BLAKE3
    pub digest: StreamDigest,
    /// How the part size is chosen
    pub part_size: StreamPartSize,
}

/// Why [`UploadWriter::abort`] stopped a stream
#[derive(Debug)]
struct Abandoned;

impl fmt::Display for Abandoned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the stream was abandoned by its writer")
    }
}

impl std::error::Error for Abandoned {}

/// The partly filled part a writer holds between writes
struct Filling {
    buffer: PoolBuffer,
    slot: OwnedSemaphorePermit,
    filled: usize,
}

impl Filling {
    /// The buffer with `byte` as its first byte
    fn starting_with(mut self, byte: u8) -> Self {
        self.buffer.as_mut_slice()[0] = byte;
        self.filled = 1;
        self
    }
}

type Acquiring = Pin<Box<dyn Future<Output = Result<Filling>> + Send>>;

/// What a writer shares with its pipeline task
///
/// The writer stops only through [`WriterLink::fail`], which records the failure first, so a
/// stopped writer always has its reason. The pipeline's parts run under a signal of their own,
/// which the pipeline stops when it fails
pub(crate) struct WriterLink {
    /// Set once the writer has failed
    stopped: FailureSignal,
    /// The failure, for writes; [`UploadWriter::finish`] returns the full error
    failure: Mutex<Option<String>>,
}

impl WriterLink {
    pub(super) fn new() -> Self {
        Self {
            stopped: FailureSignal::new(),
            failure: Mutex::new(None),
        }
    }

    /// Records `error` for later writes, then stops the writer
    pub(crate) fn fail(&self, error: &eyre::Report) {
        self.failure
            .lock()
            .expect("writer failure lock")
            .get_or_insert_with(|| format!("{error:#}"));
        self.stopped.stop_only();
    }

    fn is_stopped(&self) -> bool {
        self.stopped.is_stopped()
    }

    /// The failure that stopped the writer, once it has
    fn failure(&self) -> Option<String> {
        if !self.is_stopped() {
            return None;
        }
        self.failure.lock().expect("writer failure lock").clone()
    }
}

/// An [`AsyncWrite`] sink that uploads what is written to it as one S3 object
///
/// [`UploadWriter::finish`] commits the object. Flushing never sends a partial part, and
/// shutting down does nothing: only `finish` ends the stream
///
/// # How a writer sends
///
/// The part size is fixed when the writer is created ([`StreamPartSize`]). Each write fills a
/// buffer from the [`crate::upload::Uploader`]'s pool; a full buffer is sent as the next part
/// as soon as one more byte arrives (so the last part is always known to be the last), with
/// up to [`UploadWriter::max_in_flight`] parts of this writer on the wire at once. Writing
/// returns `Pending` while the pool or the writer's in-flight limit is spent, so memory stays
/// inside the budget however fast the producer is.
///
/// No `CreateMultipartUpload` is sent until a second part is needed. A stream that ends within
/// one part goes as one `PutObject`, which covers an empty stream too. [`UploadWriter::finish`]
/// sends the last part and `CompleteMultipartUpload` (or the single `PutObject`) with the
/// uploader's checksum and the writer's condition, and settles an ambiguous reply with
/// `HeadObject`, exactly as a file upload does.
///
/// # Failure and cleanup
///
/// - A part that exhausts its retries fails the writer: the multipart upload is aborted, and
///   every later write and [`UploadWriter::finish`] returns the error.
/// - A stream longer than the 10,000 parts of its part size fails at the first byte of part
///   10,001, before that part is sent ([`StreamLayout::max_len`]).
/// - [`UploadWriter::abort`] abandons the stream and aborts its multipart upload before it
///   returns.
/// - Dropping the writer without [`UploadWriter::finish`] aborts its multipart upload, best
///   effort, on a task of the Tokio runtime it was created on. If that runtime shuts down first
///   (or the process exits or is killed), the upload stays open with its parts until
///   `blob-beam uploads abort` or an `AbortIncompleteMultipartUpload` lifecycle rule removes it.
///   Nothing is ever completed without [`UploadWriter::finish`].
/// - There is no journal and no resume: the bytes are not kept. Inside one run a part's retries
///   resend its buffer, but a failed stream is retried by the caller from its start. A
///   `409 ConditionalRequestConflict` on Complete or an `InvalidPart` that would need parts sent
///   again fails the writer (after aborting) instead of restarting.
///
/// # Several writers
///
/// Writers share the uploader's [`crate::Transport`] and buffer pool with each other and with
/// [`crate::upload::Uploader::upload`] and [`crate::upload::Uploader::upload_plan`]. A writer
/// takes its in-flight slot, then a pool buffer, and only then (on its own task) a request slot;
/// a part in flight needs nothing but a request slot to finish and free its buffer, so writers
/// cannot deadlock each other or a plan (see the scheduler's acquisition order). What a writer
/// can hold indefinitely is one partly filled buffer, between writes: a task that writes to
/// several writers in turn needs a memory budget of at least one part per writer plus one, or
/// it can wait on a buffer that only its own next write to another writer would free. A write
/// that is cancelled while it waits for a buffer still takes that buffer once it frees, and
/// keeps it (as the writer's one buffer) until the writer is written to, finished or dropped.
///
/// End of input is the commit: [`UploadWriter::finish`] completes whatever was written. A
/// caller that learns of a failure upstream (a producer process that exited with an error)
/// calls [`UploadWriter::abort`] instead.
///
/// # Example
///
/// ```no_run
/// use blob_beam::source::{Addressing, S3Auth, S3Endpoint};
/// use blob_beam::upload::{
///     ObjectMetadata, Overwrite, S3ObjectTarget, StateDir, StreamDigest, StreamPartSize,
///     UploadConfig, UploadOutcome, Uploader, WriterJob,
/// };
/// use tokio::io::AsyncWriteExt;
///
/// # async fn example() -> eyre::Result<()> {
/// let uploader = Uploader::new(
///     UploadConfig::new(StateDir::user_default()?),
///     blob_beam::upload::silent(),
/// )?;
/// let mut writer = uploader.writer(WriterJob {
///     target: S3ObjectTarget::new(
///         S3Endpoint::new(None, "us-east-1", Addressing::Auto)?,
///         "my-bucket".parse()?,
///         "logs/run.zst".parse()?,
///         S3Auth::Unsigned,
///     ),
///     metadata: ObjectMetadata::new(),
///     overwrite: Overwrite::IfAbsent,
///     digest: StreamDigest::Report,
///     part_size: StreamPartSize::SizeHint(20 << 30),
/// })?;
/// for block in [b"first".as_slice(), b"second"] {
///     writer.write_all(block).await?;
/// }
/// let report = writer.finish().await?;
/// if let UploadOutcome::Uploaded { etag, .. } = &report.outcome {
///     println!("{} bytes, ETag {etag}, BLAKE3 {:?}", report.size, report.blake3);
/// }
/// # Ok(())
/// # }
/// ```
pub struct UploadWriter {
    layout: StreamLayout,
    pool: BufferPool,
    slots: Arc<Semaphore>,
    max_in_flight: usize,
    link: Arc<WriterLink>,
    parts: mpsc::UnboundedSender<WriterMsg>,
    done: oneshot::Receiver<Result<UploadReport>>,
    filling: Option<Filling>,
    /// The first byte of the next part, taken with the write that sent the full part before
    /// it, so no write sends a part and then waits without taking a byte (which a cancelled
    /// write would leave as a sent part with nothing after it)
    staged: Option<u8>,
    acquiring: Option<Acquiring>,
    /// Bytes accepted so far
    written: u64,
    /// Full parts handed to the pipeline so far
    sent_parts: u16,
}

impl fmt::Debug for UploadWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UploadWriter")
            .field("layout", &self.layout)
            .field("max_in_flight", &self.max_in_flight)
            .field("written", &self.written)
            .finish_non_exhaustive()
    }
}

impl UploadWriter {
    pub(super) fn new(
        layout: StreamLayout,
        pool: BufferPool,
        max_in_flight: usize,
        link: Arc<WriterLink>,
        parts: mpsc::UnboundedSender<WriterMsg>,
        done: oneshot::Receiver<Result<UploadReport>>,
    ) -> Self {
        Self {
            layout,
            pool,
            slots: Arc::new(Semaphore::new(max_in_flight)),
            max_in_flight,
            link,
            parts,
            done,
            filling: None,
            staged: None,
            acquiring: None,
            written: 0,
            sent_parts: 0,
        }
    }

    /// The part size and the longest stream it allows
    pub fn layout(&self) -> StreamLayout {
        self.layout
    }

    /// Parts this writer holds at once: the one being filled plus those on the wire
    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight
    }

    /// Bytes written so far
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Resolves once the writer has failed (a part failed for good, the stream outgrew its
    /// parts, or it was abandoned), and never for a healthy writer; lets a caller that waits
    /// on its own input notice the failure without writing
    pub async fn stopped(&self) {
        self.link.stopped.wait_stopped().await;
    }

    /// Sends what is buffered as the last part, then completes the upload (or sends the whole
    /// stream as one `PutObject` when it fits one part), and reports the outcome; after a
    /// failure, returns that failure once the upload is aborted
    pub async fn finish(mut self) -> Result<UploadReport> {
        self.acquiring = None;
        if let Some(byte) = self.staged.take()
            && !self.link.is_stopped()
        {
            match self.acquire().await {
                Ok(filling) => self.filling = Some(filling.starting_with(byte)),
                Err(error) => {
                    self.fail(error);
                }
            }
        }
        if !self.link.is_stopped() {
            let tail = self
                .filling
                .take()
                .filter(|filling| filling.filled > 0)
                .map(|mut filling| {
                    filling.buffer.truncate(filling.filled);
                    (filling.buffer, filling.slot)
                });
            let _ = self.parts.send(WriterMsg::Finish {
                tail,
                len: self.written,
            });
        }
        self.done.await.map_err(|_| {
            eyre!("the upload task ended without a result (did its runtime shut down?)")
        })?
    }

    /// Abandons the stream: nothing is committed, and the multipart upload (if one was
    /// created) is aborted before this returns. Fails with the writer's own failure if it had
    /// one, even one that raced this call (such as a `CreateMultipartUpload` whose reply was
    /// lost, which may have left an upload this run could not name), or with
    /// [`crate::upload::UploadLeftOpen`] if the abort itself failed
    pub async fn abort(mut self) -> Result<()> {
        self.acquiring = None;
        self.filling = None;
        self.staged = None;
        if !self.link.is_stopped() {
            let reason = eyre::Report::new(Abandoned);
            self.link.fail(&reason);
            let _ = self.parts.send(WriterMsg::Fail(reason));
        }
        let ended = self.done.await.map_err(|_| {
            eyre!("the upload task ended without a result (did its runtime shut down?)")
        })?;
        match ended {
            Ok(_) => bail!("the stream was completed before it could be abandoned"),
            // only the abandonment itself, cleanly aborted, is a successful abort; an earlier
            // failure, one that raced it (a Create whose reply was lost), or a failed abort
            // (`UploadLeftOpen`, which carries its cause as text) is returned
            Err(error) if error.chain().any(<dyn std::error::Error>::is::<Abandoned>) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// The failure that ended this writer, as a write error
    fn failure_error(&self) -> Option<io::Error> {
        if !self.link.is_stopped() {
            return None;
        }
        let message = self
            .link
            .failure()
            .expect("a stopped writer has its failure");
        Some(io::Error::other(message))
    }

    /// Fails the writer with `error` and has the pipeline abort the upload
    fn fail(&mut self, error: eyre::Report) -> io::Error {
        self.link.fail(&error);
        let _ = self.parts.send(WriterMsg::Fail(error));
        self.failure_error()
            .unwrap_or_else(|| io::Error::other("the upload failed"))
    }

    /// Hands a full buffer to the pipeline as the next part; more bytes follow it
    fn dispatch(&mut self, filling: Filling) -> Result<(), io::Error> {
        let number = self.sent_parts.checked_add(1).and_then(PartNumber::new);
        let Some(number) = number else {
            return Err(self.fail(eyre!("a stream cannot have more than 10,000 parts")));
        };
        self.sent_parts = number.get();
        let message = WriterMsg::Part {
            number,
            buffer: filling.buffer,
            slot: filling.slot,
        };
        if self.parts.send(message).is_err() {
            return Err(self
                .failure_error()
                .unwrap_or_else(|| io::Error::other("the upload task ended")));
        }
        Ok(())
    }

    /// Takes an in-flight slot, then a part buffer, unless the writer fails first
    fn acquire(&self) -> Acquiring {
        let slots = self.slots.clone();
        let pool = self.pool.clone();
        let link = self.link.clone();
        let part_size = self.layout.part_size;
        Box::pin(async move {
            let take = async {
                let slot = slots
                    .acquire_owned()
                    .await
                    .map_err(|_| eyre!("the writer's slots closed"))?;
                let buffer = pool.acquire_capped(part_size, None).await?;
                Ok(Filling {
                    buffer,
                    slot,
                    filled: 0,
                })
            };
            tokio::select! {
                biased;
                () = link.stopped.wait_stopped() => bail!("the upload failed"),
                filling = take => filling,
            }
        })
    }
}

impl AsyncWrite for UploadWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let part_size = usize::try_from(this.layout.part_size).expect("a part fits in memory");
        loop {
            if let Some(error) = this.failure_error() {
                return Poll::Ready(Err(error));
            }
            if let Some(filling) = &mut this.filling {
                if filling.filled < part_size {
                    let room = this.layout.max_len - this.written;
                    if room == 0 {
                        let error = this.layout.too_long();
                        return Poll::Ready(Err(this.fail(error)));
                    }
                    let take = buf
                        .len()
                        .min(part_size - filling.filled)
                        .min(usize::try_from(room).unwrap_or(usize::MAX));
                    filling.buffer.as_mut_slice()[filling.filled..filling.filled + take]
                        .copy_from_slice(&buf[..take]);
                    filling.filled += take;
                    this.written += take as u64;
                    return Poll::Ready(Ok(take));
                }
                // full, and more bytes are coming, so it is not the last part: send it and take
                // the next part's first byte in the same write
                if this.written == this.layout.max_len {
                    let error = this.layout.too_long();
                    return Poll::Ready(Err(this.fail(error)));
                }
                let full = this.filling.take().expect("checked above");
                if let Err(error) = this.dispatch(full) {
                    return Poll::Ready(Err(error));
                }
                this.staged = Some(buf[0]);
                this.written += 1;
                return Poll::Ready(Ok(1));
            }
            if this.written == this.layout.max_len {
                let error = this.layout.too_long();
                return Poll::Ready(Err(this.fail(error)));
            }
            if this.acquiring.is_none() {
                this.acquiring = Some(this.acquire());
            }
            let acquiring = this.acquiring.as_mut().expect("set above");
            match acquiring.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(filling)) => {
                    this.acquiring = None;
                    this.filling = Some(match this.staged.take() {
                        Some(byte) => filling.starting_with(byte),
                        None => filling,
                    });
                }
                Poll::Ready(Err(error)) => {
                    this.acquiring = None;
                    return Poll::Ready(Err(this.fail(error)));
                }
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.failure_error() {
            Some(error) => Poll::Ready(Err(error)),
            None => Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

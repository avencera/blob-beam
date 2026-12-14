//! High-throughput, resumable blob downloads from AWS S3, S3-compatible stores (R2, B2, MinIO,
//! Wasabi, Tigris, GCS interop), CloudFront signed URLs, GCS and plain HTTPS, and checksummed
//! uploads to S3 and Google Cloud Storage
//!
//! [`engine::Fetcher`] probes an object, splits it into ranges pulled by work-stealing workers
//! over HTTP or Cloud Storage gRPC, writes them positionally into a locked
//! `<dest>.blob-beam.part` (around the page cache by default, see [`WriteMode`]), checkpoints
//! finished chunks and their BLAKE3 subtree hashes to `<dest>.blob-beam.state.json`, verifies
//! the SHA-256 or BLAKE3 (a BLAKE3 from those subtree hashes when the plan's chunks are
//! subtrees of the file's tree, with a resumed download's finished chunks hashed again from
//! disk, else by reading the file back), and renames into place. [`bulk`] runs many files under one
//! connection budget; [`manifest`], [`stage`] and [`sync`] build its plans. Every URL shown
//! anywhere is a [`types::RedactedUrl`]
//!
//! [`Fetcher::download_to_sink`] runs the same ranged download into a caller's [`RangeSink`]
//! (such as [`BytesSink`], or pinned host memory for a GPU loader) without touching the file
//! system, checking the BLAKE3 from subtree hashes and a GCS object's CRC32C before it returns
//!
//! [`upload::Uploader`] sends one local file, a byte range of one, or a whole
//! [`upload::UploadPlan`] to S3 or GCS through one global two-lane scheduler. Cloud Storage uses
//! XML PUT, journaled XML multipart or ordered JSON resumable writes, or Storage v2 over TLS. A conditional
//! multipart upload publishes one verified staging generation with guarded compose.
//! S3 uses LPT-ordered multipart
//! sessions sharing an oldest-open-first part queue alongside an independent small-PUT lane,
//! CRC-64/NVME checked end to end, optional single-pass or hash-ahead BLAKE3 (including split
//! ranges and whole-file digests), conditional writes, journaled resume, and lost replies
//! settled with `HeadObject` instead of guessed
//!
//! A [`Transport`] owns the HTTP client, its settings and that budget, so a fetcher and an
//! uploader can share one ([`Fetcher::with_transport`], [`upload::Uploader::with_transport`]).
//! Writes go through [`Transport::send_write`], [`retry::retry`] retries a caller's own
//! requests with the same backoff, S3 replies parse into the typed values of [`s3proto`], and
//! [`checksum`] holds CRC-64/NVME. Small reads ([`Fetcher::fetch_bytes`]) and
//! [`upload::Uploader::head`] answer `404` and `403` as a typed [`transport::ObjectReply`]
//!
//! ```no_run
//! use std::path::PathBuf;
//!
//! use blob_beam::{
//!     DownloadJob, ExpectedDigest, FetchConfig, Fetcher, ObjectSource, SourceResolver,
//!     Verification,
//! };
//!
//! # async fn example() -> eyre::Result<()> {
//! let fetcher = Fetcher::new(FetchConfig::default(), blob_beam::engine::silent())?;
//! let source: ObjectSource = "s3://my-bucket/data/x.bin".parse()?;
//! let job = DownloadJob {
//!     object: SourceResolver::default().resolve(&source)?,
//!     dest: PathBuf::from("/data/x.bin"),
//!     verification: Verification::Digest(ExpectedDigest::Blake3("<64 hex>".parse()?)),
//!     size: None,
//!     force: false,
//! };
//! let report = fetcher.download(&job).await?;
//! println!("{} bytes at {:.1} MB/s", report.size, report.mb_per_sec());
//! # Ok(())
//! # }
//! ```
//!
//! The default `cli` feature includes the command line. The independent default `gcs-grpc`
//! feature enables Storage v2 over TLS for explicitly selected gRPC transports

// part files rely on flock, O_NOFOLLOW and positional writes
#[cfg(not(unix))]
compile_error!("blob-beam supports Unix (Linux and macOS) only");

pub mod bulk;
pub mod cache;
pub mod checksum;
#[cfg(feature = "cli")]
pub mod cli;
pub mod client;
pub mod cloudfront;
pub mod digest;
mod direct;
pub mod dns;
pub mod engine;
pub mod gcs;
pub mod gcs_auth;
pub mod manifest;
mod pool;
pub mod retry;
pub mod s3proto;
pub mod sigv4;
pub mod source;
pub mod stage;
pub mod state;
pub mod sync;
pub mod transport;
pub mod types;
pub mod upload;
mod workfile;
mod writer;

pub use engine::{
    BytesSink, DownloadJob, DownloadReport, EventSink, FetchConfig, FetchEvent, Fetcher, ObjectLen,
    RangeSink, SinkJob, SinkReport, SinkVerification, Verification, WriteMode,
};
pub use source::{ObjectSource, RemoteObject, SourceResolver};
pub use transport::{Transport, TransportConfig};
pub use types::{Blake3Hex, ByteRange, ExpectedDigest, RedactedUrl, SafeRelPath, Sha256Hex};

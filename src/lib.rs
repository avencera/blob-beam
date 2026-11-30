//! High-throughput, resumable blob downloads from AWS S3, S3-compatible stores (R2, B2, MinIO,
//! Wasabi, Tigris, GCS interop), CloudFront signed URLs, GCS and plain HTTPS
//!
//! [`engine::Fetcher`] probes an object, splits it into ranges pulled by work-stealing workers
//! over one HTTP/1.1 connection each, writes them positionally into a locked
//! `<dest>.blob-fetch.part`, checkpoints finished chunks to `<dest>.blob-fetch.state.json`,
//! verifies the SHA-256 or BLAKE3, and renames into place. [`bulk`] runs many files under one
//! connection budget; [`manifest`], [`stage`] and [`sync`] build its plans. Every URL shown
//! anywhere is a [`types::RedactedUrl`]
//!
//! ```no_run
//! use std::path::PathBuf;
//!
//! use blob_fetch::{
//!     DownloadJob, ExpectedDigest, FetchConfig, Fetcher, ObjectSource, SourceResolver,
//!     Verification,
//! };
//!
//! # async fn example() -> eyre::Result<()> {
//! let fetcher = Fetcher::new(FetchConfig::default(), blob_fetch::engine::silent())?;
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
//! With the default `cli` feature, [`cli`] is the whole `blob-fetch` command line

pub mod bulk;
pub mod cache;
#[cfg(feature = "cli")]
pub mod cli;
pub mod client;
pub mod cloudfront;
pub mod digest;
pub mod engine;
pub mod manifest;
pub mod retry;
pub mod sigv4;
pub mod source;
pub mod stage;
pub mod state;
pub mod sync;
pub mod types;
mod workfile;
mod writer;

pub use engine::{
    DownloadJob, DownloadReport, EventSink, FetchConfig, FetchEvent, Fetcher, Verification,
};
pub use source::{ObjectSource, RemoteObject, SourceResolver};
pub use types::{Blake3Hex, ByteRange, ExpectedDigest, RedactedUrl, SafeRelPath, Sha256Hex};

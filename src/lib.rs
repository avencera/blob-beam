//! High-throughput, resumable blob downloads from AWS S3, S3-compatible stores (R2, B2, MinIO,
//! Wasabi, Tigris, GCS interop), CloudFront signed URLs, GCS and plain HTTPS
//!
//! [`engine::Fetcher`] probes an object, splits it into ranges pulled by work-stealing workers
//! over one HTTP/1.1 connection each, writes them positionally into a locked
//! `<dest>.blob-beam.part`, checkpoints finished chunks to `<dest>.blob-beam.state.json`,
//! verifies the SHA-256 or BLAKE3, and renames into place. [`bulk`] runs many files under one
//! connection budget; [`manifest`], [`stage`] and [`sync`] build its plans. Every URL shown
//! anywhere is a [`types::RedactedUrl`]
//!
//! A [`Transport`] owns the HTTP client, its settings and that budget, so a fetcher and other
//! engines can share one ([`Fetcher::with_transport`]). Its write path
//! ([`Transport::send_write`]), the typed S3 replies in [`s3proto`] and CRC-64/NVME in
//! [`checksum`] are the groundwork for S3 uploads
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
//! With the default `cli` feature, [`cli`] is the whole `blob-beam` command line

pub mod bulk;
pub mod cache;
pub mod checksum;
#[cfg(feature = "cli")]
pub mod cli;
pub mod client;
pub mod cloudfront;
pub mod digest;
pub mod engine;
pub mod manifest;
pub mod retry;
pub mod s3proto;
pub mod sigv4;
pub mod source;
pub mod stage;
pub mod state;
pub mod sync;
pub mod transport;
pub mod types;
mod workfile;
mod writer;

pub use engine::{
    DownloadJob, DownloadReport, EventSink, FetchConfig, FetchEvent, Fetcher, Verification,
};
pub use source::{ObjectSource, RemoteObject, SourceResolver};
pub use transport::{Transport, TransportConfig};
pub use types::{Blake3Hex, ByteRange, ExpectedDigest, RedactedUrl, SafeRelPath, Sha256Hex};

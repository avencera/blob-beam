//! The command line: `get`, `put`, `put-tree`, `uploads`, `pull-stage`, `stage-sign`, `manifest` and `sync`
//!
//! [`run`] is the whole `blob-beam` binary. A wrapper binary that wants its own name in help,
//! version and progress lines calls [`run_as`] instead:
//!
//! ```no_run
//! fn main() -> blob_beam::cli::Result<()> {
//!     blob_beam::cli::run_as("my-fetch")
//! }
//! ```

use std::collections::HashMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::builder::{BoolishValueParser, TypedValueParser};
use clap::{ArgAction, Args, CommandFactory, FromArgMatches, Parser, Subcommand, ValueEnum};
use eyre::{WrapErr, bail, eyre};

use crate::bulk::{BulkOptions, BulkReport, DEFAULT_SMALL_STREAMS, run_bulk};
use crate::cloudfront::{CloudFrontSigner, KeyPairId, SignedQuery};
use crate::dns::{DnsMode, DnsPoolConfig};
use crate::engine::{
    DownloadJob, DownloadOutcome, DownloadReport, EventSink, FetchConfig, Fetcher, Verification,
    WriteMode,
};
use crate::gcs::{GcsBucketTarget, Generation};
use crate::gcs_auth::{BearerAuth, GcsAuth};
use crate::manifest::Manifest;
use crate::retry::RetryPolicy;
use crate::s3proto::{ETag, S3Timestamp};
use crate::sigv4::{CredentialOrigin, S3Signer, load_credentials};
use crate::source::{Addressing, BearerToken, ObjectSource, S3Auth, S3Endpoint, SourceResolver};
use crate::stage::{PullStage, StageDomain, StagePrefix, StageRun, pull_stage, run_resource};
use crate::sync::{PrefixUrl, SyncFilter, list_objects, plan_sync, read_keys_file};
use crate::transport::{Transport, TransportConfig};
use crate::types::{Blake3Hex, ByteSize, DurationArg, ExpectedDigest, Sha256Hex};
use crate::upload::{
    AbortOutcome, BucketTarget, BulkUploadOptions, BulkUploadReport, ChecksumMode, ContentDigest,
    ContentHeader, GcsWritePolicy, JournaledUpload, ListedEntry, MetadataName, MultipartUploadInfo,
    ObjectMetadata, Overwrite, PartSize, PayloadSigning, S3BucketTarget, S3ObjectTarget,
    S3Provider, SinglePutMax, StateDir, StreamDigest, StreamPartSize, UploadBudget, UploadConfig,
    UploadEvent, UploadEventSink, UploadJob, UploadLeftOpen, UploadMethod, UploadOutcome,
    UploadPlan, UploadReport, UploadSource, UploadTarget, Uploader, WritePrecondition, WriterJob,
    endpoint_label, walk_tree,
};

/// The result every command returns; errors print as `color-eyre` reports
pub use eyre::Result;

/// The name [`run`] uses in help, version and progress lines
pub const DEFAULT_NAME: &str = "blob-beam";

/// Parsed command-line arguments
#[derive(Parser)]
#[command(
    name = DEFAULT_NAME,
    version,
    about = "Fast resumable downloads from S3, S3-compatible stores, CloudFront, GCS and HTTPS, and checksummed uploads to S3 and GCS"
)]
pub struct Cli {
    /// The program name that prefixes progress lines on stderr
    #[arg(skip = DEFAULT_NAME)]
    program: &'static str,
    #[command(flatten)]
    engine: EngineArgs,
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct EngineArgs {
    /// Range workers per file
    #[arg(long, global = true, default_value = "16")]
    concurrency: NonZeroUsize,
    /// Requests in flight across all files [default: max(concurrency, 32)]
    #[arg(long, global = true)]
    connections: Option<NonZeroUsize>,
    /// Largest range per request (e.g. 16MiB)
    #[arg(long, global = true, default_value = "16MiB")]
    chunk_size: ByteSize,
    /// Files up to this size download as one stream
    #[arg(long, global = true, default_value = "4MiB")]
    min_parallel_size: ByteSize,
    /// Retries per chunk without progress (and per request)
    #[arg(long, global = true, default_value_t = 8)]
    max_retries: u32,
    /// Longest wait for response headers or any single body read (e.g. 45s)
    #[arg(long, global = true, default_value = "45s")]
    stall_timeout: DurationArg,
    /// Allow HTTP/2 instead of one HTTP/1.1 connection per worker (needs the `http2` feature)
    #[arg(long, global = true)]
    http2: bool,
    /// Cloud Storage transport (auto, http, grpc, grpc-direct, grpc-tls or grpc-bidi)
    #[arg(long, global = true, default_value = "auto")]
    gcs_transport: crate::gcs::GcsTransportMode,
    /// Spread new connections round-robin across a pool of each host's resolved addresses,
    /// refreshed as answers expire, instead of the system resolver's first answer
    #[arg(long, global = true)]
    dns_pool: bool,
    /// The most addresses the DNS pool keeps per host (needs --dns-pool) [default: 32]
    #[arg(long, global = true)]
    dns_pool_size: Option<NonZeroUsize>,
    /// How often the DNS pool looks a host up again, e.g. 10s (needs --dns-pool) [default: 10s]
    #[arg(long, global = true)]
    dns_refresh: Option<DurationArg>,
    /// Replace every connection once the pool is this old (e.g. 5m), so long runs move onto
    /// fresh connections and addresses [default: keep connections]
    #[arg(long, global = true)]
    max_connection_age: Option<DurationArg>,
    /// Drop downloaded bytes from the page cache once nothing reads them back
    #[arg(long, global = true, default_value_t = true, action = ArgAction::Set)]
    drop_page_cache: bool,
    /// How ranged downloads write: `direct` (around the page cache, where the file system
    /// allows it), `buffered`, or `mmap` (Linux tmpfs only: every worker copies into one shared
    /// mapping; elsewhere it writes as `buffered`, and another process filling the tmpfs
    /// mid-download can crash blob-beam with SIGBUS)
    #[arg(long, global = true, default_value = "direct", value_parser = parse_write_mode)]
    write_mode: WriteMode,
    /// Print only errors and the final summary
    #[arg(long, short, global = true)]
    quiet: bool,
    /// Print the final summary as JSON
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Args)]
struct S3Args {
    /// S3-compatible endpoint (R2, B2, MinIO, ...) [env: AWS_ENDPOINT_URL_S3, AWS_ENDPOINT_URL]
    #[arg(long)]
    endpoint_url: Option<String>,
    /// Signing region [env: AWS_REGION, AWS_DEFAULT_REGION] [default: us-east-1]
    #[arg(long)]
    region: Option<String>,
    /// Always address buckets path-style (automatic for IP/localhost endpoints and dotted buckets)
    /// [env: AWS_S3_FORCE_PATH_STYLE]
    #[arg(long)]
    path_style: bool,
    /// Send unsigned requests even when AWS or Google credentials exist
    #[arg(long)]
    no_sign_request: bool,
    /// Shared-credentials profile [env: AWS_PROFILE]
    #[arg(long)]
    profile: Option<String>,
    /// OAuth access token for gs:// sources, sent as is and never refreshed [default: Google
    /// application default credentials, then the GCE metadata server, then unsigned]
    #[arg(long, env = "GOOGLE_OAUTH_ACCESS_TOKEN", hide_env_values = true)]
    bearer_token: Option<String>,
}

#[derive(Args)]
struct DigestArgs {
    /// Expected SHA-256 (64 lowercase hex)
    #[arg(long, conflicts_with = "blake3")]
    sha256: Option<Sha256Hex>,
    /// Expected BLAKE3 (64 lowercase hex), hashed on every core
    #[arg(long)]
    blake3: Option<Blake3Hex>,
}

#[derive(Args)]
struct BulkArgs {
    /// Large files downloaded at once, largest first
    #[arg(long, default_value = "4")]
    file_concurrency: NonZeroUsize,
    /// Small files downloaded at once beside the large ones
    #[arg(long, default_value_t = NonZeroUsize::new(DEFAULT_SMALL_STREAMS).expect("non-zero"))]
    small_streams: NonZeroUsize,
    /// Download even files that already look complete
    #[arg(long)]
    force: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Download one object (https://, s3://, gs://) to OUT (a file, or a directory to put it in)
    Get {
        /// An https://, s3:// or gs:// URL
        // parsed after clap, whose errors would print a bad signed URL whole
        #[arg(value_name = "SOURCE")]
        source: String,
        out: PathBuf,
        #[command(flatten)]
        digest: DigestArgs,
        /// Download even if OUT already looks complete
        #[arg(long)]
        force: bool,
        #[command(flatten)]
        s3: S3Args,
    },
    /// Upload one local FILE to an s3:// or gs:// TARGET
    /// FILE `-` streams stdin until it closes
    Put {
        /// A local file, or `-` for stdin (streamed as it arrives: no journal and no resume, and
        /// a killed run leaves its multipart upload for `uploads abort` or a lifecycle rule)
        file: PathBuf,
        /// An s3://bucket/key or gs://bucket/key URL
        // parsed after clap, like get's source
        #[arg(value_name = "TARGET")]
        target: String,
        #[command(flatten)]
        put: PutArgs,
        #[command(flatten)]
        s3: S3Args,
    },
    /// Upload every regular file under DIR to an s3:// or gs:// prefix
    PutTree {
        dir: PathBuf,
        /// An s3://bucket/prefix/ or gs://bucket/prefix/ URL
        prefix: PrefixUrl,
        #[command(flatten)]
        tree: PutTreeArgs,
        #[command(flatten)]
        s3: S3Args,
    },
    /// List or abort multipart uploads under an s3:// or gs:// prefix
    Uploads {
        #[command(subcommand)]
        action: UploadsAction,
    },
    /// Pull a sealed staging run (BLAKE3SUMS, ASSEMBLE) through CloudFront
    PullStage {
        run: StageRun,
        out_dir: PathBuf,
        #[command(flatten)]
        stage: StageArgs,
        /// Expected BLAKE3 of the run's BLAKE3SUMS, recorded when the run was sealed
        #[arg(long, env = "STAGE_SUMS_BLAKE3")]
        sums_blake3: Option<Blake3Hex>,
        /// A ready signed query (`blob-beam stage-sign <run>` output) instead of signing here
        #[arg(
            long,
            env = "STAGE_SIGNED_QUERY",
            hide_env_values = true,
            conflicts_with = "signed_query_file"
        )]
        // a string, parsed after clap, whose errors would print the signature
        signed_query: Option<String>,
        /// Read the signed query from this file
        #[arg(long)]
        signed_query_file: Option<PathBuf>,
        /// Large files downloaded at once, largest first
        #[arg(long, env = "STAGE_JOBS", default_value = "8")]
        file_concurrency: NonZeroUsize,
        /// Small files downloaded at once beside the large ones
        #[arg(long, default_value_t = NonZeroUsize::new(DEFAULT_SMALL_STREAMS).expect("non-zero"))]
        small_streams: NonZeroUsize,
        /// Keep `.part-NNNN` files after joining
        #[arg(long)]
        keep_parts: bool,
        /// Skip BLAKE3 checks of files and joins (byte counts, ETags and atomic renames still apply)
        #[arg(long)]
        no_verify: bool,
        /// Download even files that already look complete
        #[arg(long)]
        force: bool,
    },
    /// Print the signed query that opens every object of a run
    StageSign {
        run: StageRun,
        #[command(flatten)]
        stage: StageArgs,
    },
    /// Download every file of a JSON manifest (version 1) into OUT_DIR
    Manifest {
        manifest: PathBuf,
        out_dir: PathBuf,
        #[command(flatten)]
        bulk: BulkArgs,
        /// Keep parts after joining `assemble` entries
        #[arg(long)]
        keep_parts: bool,
        /// Skip content hashing (byte counts, ETags and atomic renames still apply)
        #[arg(long)]
        no_verify: bool,
        #[command(flatten)]
        s3: S3Args,
    },
    /// Download an s3:// or gs:// prefix from a listing or --keys-file
    Sync {
        prefix: PrefixUrl,
        out_dir: PathBuf,
        /// Full object keys, one per line, instead of listing
        #[arg(long)]
        keys_file: Option<PathBuf>,
        /// Only keys ending with this
        #[arg(long)]
        suffix: Option<String>,
        /// At most this many files, in key order
        #[arg(long)]
        max_files: Option<usize>,
        #[command(flatten)]
        bulk: BulkArgs,
        #[command(flatten)]
        s3: S3Args,
    },
}

#[derive(Subcommand)]
enum UploadsAction {
    /// List open multipart uploads under PREFIX, marking those a local journal will resume
    #[command(visible_alias = "ls")]
    List {
        #[command(flatten)]
        scope: UploadsScope,
        /// Print S3 upload IDs, which can add parts to, complete or abort an upload
        #[arg(long)]
        show_ids: bool,
    },
    /// Abort open multipart uploads under PREFIX, skipping those a local journal will resume
    Abort {
        #[command(flatten)]
        scope: UploadsScope,
        /// Only uploads of this exact key (which must be under PREFIX); needed when PREFIX is
        /// the whole bucket
        #[arg(long)]
        key: Option<String>,
        /// Only uploads initiated at least this long ago (e.g. 24h, 7d)
        #[arg(long)]
        older_than: Option<DurationArg>,
        /// Also abort uploads a local journal holds; their next `put` starts over
        #[arg(long)]
        include_journaled: bool,
    },
}

#[derive(Args)]
struct UploadsScope {
    /// An s3://bucket/prefix/ or gs://bucket/prefix/ URL
    prefix: PrefixUrl,
    #[command(flatten)]
    state: StateDirArg,
    #[command(flatten)]
    s3: S3Args,
}

#[derive(Args)]
struct StateDirArg {
    /// Where multipart upload journals live [default: $XDG_STATE_HOME/blob-beam/uploads, else
    /// ~/.local/state/blob-beam/uploads]
    #[arg(long, value_name = "DIR")]
    state_dir: Option<PathBuf>,
}

impl StateDirArg {
    fn resolve(&self) -> Result<StateDir> {
        match &self.state_dir {
            Some(path) => StateDir::new(path),
            None => StateDir::user_default(),
        }
    }
}

/// How `put-tree` decides whether an object already in the bucket is skipped
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum SkipExisting {
    /// List the prefix and skip objects of the same size
    Size,
    /// One HEAD per file; skip files whose remote object has the same size, metadata and
    /// full-object checksum, read once to compare, and replace the others
    Checksum,
}

/// How `put` decides whether an object already in the bucket is skipped
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum PutSkipExisting {
    /// One HEAD; skip the file if the remote object has the same size, metadata and
    /// full-object checksum (the file is read once to compare), and replace it otherwise
    Checksum,
}

#[derive(Args)]
struct UploadSharedArgs {
    /// Local directory for receipts and BLAKE3 by GCS object generation
    #[arg(long, value_name = "DIR")]
    gcs_sidecars: Option<PathBuf>,
    /// Media type of the stored GCS object
    #[arg(long)]
    content_type: Option<String>,
    /// Encoding of the stored GCS bytes
    #[arg(long)]
    content_encoding: Option<String>,
    /// User metadata (repeatable)
    #[arg(long = "meta", value_name = "NAME=VALUE")]
    meta: Vec<String>,
    /// Part size for multipart uploads, 5MiB to 5GiB (grown if 10,000 parts would not cover the file)
    #[arg(long, default_value = "64MiB")]
    part_size: ByteSize,
    /// Target shard size for large files over explicit GCS gRPC transports
    #[arg(long, default_value = "256MiB")]
    gcs_shard_size: ByteSize,
    /// Memory for part buffers; parts in flight are min(connections, memory / part size)
    #[arg(long, default_value = "4GiB")]
    memory: ByteSize,
    /// Files up to this size go as one PUT
    #[arg(long, default_value = "64MiB")]
    single_put_max: ByteSize,
    /// S3 checksum override (GCS always uses CRC32C)
    #[arg(long)]
    checksum: Option<ChecksumMode>,
    /// The store behind the endpoint: aws, r2, minio or other [default: from the endpoint host]
    #[arg(long)]
    provider: Option<S3Provider>,
    /// Sign every body's SHA-256 instead of sending UNSIGNED-PAYLOAD, for buckets whose policy
    /// requires it
    #[arg(long)]
    signed_payload: bool,
    /// Also compute and report each object's BLAKE3 from the upload's own reads (multipart
    /// uploads then use power-of-two part sizes)
    #[arg(long, conflicts_with = "blake3_meta")]
    blake3: bool,
    /// Pre-hash each object with BLAKE3 and attach it as x-amz-meta-KEY (defaults to `blake3`);
    /// bounded by `--hash-ahead` on `put-tree`
    #[arg(
        long,
        value_name = "KEY",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "blake3"
    )]
    blake3_meta: Option<String>,
    #[command(flatten)]
    state: StateDirArg,
}

impl UploadSharedArgs {
    fn check_s3(&self) -> Result<()> {
        if self.gcs_sidecars.is_some()
            || self.content_type.is_some()
            || self.content_encoding.is_some()
        {
            bail!("--gcs-sidecars and content headers require gs://")
        }
        Ok(())
    }
    fn config(&self, max_retries: u32, drop_page_cache: bool) -> Result<UploadConfig> {
        Ok(UploadConfig {
            gcs_shard_size: PartSize::new(self.gcs_shard_size.0)?,
            budget: UploadBudget::new(self.memory.0, PartSize::new(self.part_size.0)?)?,
            single_put_max: SinglePutMax::new(self.single_put_max.0)?,
            checksum: self.checksum,
            gcs_sidecars: self.gcs_sidecars.clone(),
            payload: if self.signed_payload {
                PayloadSigning::Sha256
            } else {
                PayloadSigning::Unsigned
            },
            retry: RetryPolicy {
                max_retries,
                ..RetryPolicy::default()
            },
            drop_page_cache,
            ..UploadConfig::new(self.state.resolve()?)
        })
    }

    fn digest(&self) -> Result<ContentDigest> {
        if self.blake3 {
            Ok(ContentDigest::Report)
        } else if let Some(key) = &self.blake3_meta {
            Ok(ContentDigest::Metadata {
                key: MetadataName::new(key)?,
            })
        } else {
            Ok(ContentDigest::None)
        }
    }

    fn metadata(&self) -> Result<ObjectMetadata> {
        let mut metadata = ObjectMetadata::new();
        if let Some(v) = &self.content_type {
            metadata.set_content_header(ContentHeader::Type, v)?;
        }
        if let Some(v) = &self.content_encoding {
            metadata.set_content_header(ContentHeader::Encoding, v)?;
        }
        for pair in &self.meta {
            metadata.insert_pair(pair)?;
        }
        Ok(metadata)
    }
}

#[derive(Args)]
struct PutArgs {
    /// With FILE `-`: the expected length of stdin. On S3 this grows part size so 10,000
    /// parts cover it (without it, a stream may reach 10,000 parts of --part-size)
    #[arg(long, value_name = "BYTES")]
    size_hint: Option<ByteSize>,
    /// Replace a single GCS object only at this positive generation
    #[arg(long, value_name = "N", conflicts_with_all = ["if_absent", "if_match", "skip_existing"])]
    if_generation_match: Option<Generation>,
    /// Only create the object if no live object exists
    #[arg(long, conflicts_with = "if_match")]
    if_absent: bool,
    /// Only replace the object with this ETag (If-Match); quotes are added when missing
    #[arg(long, value_name = "ETAG", value_parser = parse_etag_arg)]
    if_match: Option<ETag>,
    /// Skip the upload when the object already holds the file's bytes (`checksum`: check metadata, then
    /// compare the full-object checksum; not for `put -`)
    #[arg(long, value_enum, conflicts_with_all = ["if_absent", "if_match"])]
    skip_existing: Option<PutSkipExisting>,
    #[command(flatten)]
    shared: UploadSharedArgs,
}

#[derive(Args)]
struct PutTreeArgs {
    /// Skip objects already in the prefix (`size` lists the prefix once and skips size matches;
    /// `checksum` checks object metadata and the full checksum, replacing the others)
    #[arg(long, value_enum)]
    skip_existing: Option<SkipExisting>,
    /// Only create objects that have no live version
    #[arg(long)]
    if_absent: bool,
    /// Most multipart uploads open at once
    #[arg(long, default_value = "16")]
    max_open_uploads: NonZeroUsize,
    /// Concurrent single-PUT uploads in the small lane
    #[arg(long, default_value = "64")]
    small_streams: NonZeroUsize,
    /// Byte budget for hashing upcoming metadata-digest files ahead of upload
    #[arg(long, default_value = "4GiB")]
    hash_ahead: ByteSize,
    #[command(flatten)]
    shared: UploadSharedArgs,
}

/// An ETag as typed on a command line, where the surrounding quotes are easy to lose
fn parse_etag_arg(text: &str) -> Result<ETag> {
    if text.starts_with('"') {
        text.parse()
    } else {
        format!("\"{text}\"").parse()
    }
}

impl PutArgs {
    fn gcs_policy(&self) -> Result<GcsWritePolicy> {
        if self.if_match.is_some() {
            bail!("--if-match is an S3 ETag condition, use --if-generation-match for GCS")
        }
        Ok(if self.skip_existing.is_some() {
            GcsWritePolicy::SkipIfChecksumMatches
        } else if self.if_absent {
            GcsWritePolicy::Write(WritePrecondition::IfAbsent)
        } else {
            GcsWritePolicy::Write(self.if_generation_match.map_or(
                WritePrecondition::Unconditional,
                WritePrecondition::IfGenerationMatch,
            ))
        })
    }

    fn overwrite(&self) -> Overwrite {
        match (&self.if_match, self.if_absent, self.skip_existing) {
            (Some(etag), _, _) => Overwrite::IfMatch(etag.clone()),
            (None, true, _) => Overwrite::IfAbsent,
            (None, false, Some(PutSkipExisting::Checksum)) => Overwrite::IfChecksumDiffers,
            (None, false, None) => Overwrite::Always,
        }
    }
}

impl PutTreeArgs {
    fn overwrite(&self) -> Result<Overwrite> {
        match (self.skip_existing, self.if_absent) {
            (Some(SkipExisting::Checksum), true) => bail!(
                "--skip-existing checksum replaces objects whose bytes differ, which --if-absent never does; pick one"
            ),
            (Some(SkipExisting::Checksum), false) => Ok(Overwrite::IfChecksumDiffers),
            (_, true) => Ok(Overwrite::IfAbsent),
            (_, false) => Ok(Overwrite::Always),
        }
    }
}

#[derive(Args)]
struct StageArgs {
    /// The distribution's domain
    #[arg(long, env = "STAGE_DOMAIN")]
    domain: Option<StageDomain>,
    /// The CloudFront public key ID
    #[arg(long, env = "STAGE_KEY_PAIR_ID")]
    key_pair_id: Option<KeyPairId>,
    /// The signer's RSA private key (PEM, PKCS#8 or PKCS#1)
    #[arg(long, env = "STAGE_PRIVATE_KEY")]
    private_key: Option<PathBuf>,
    /// Key prefix runs live under
    #[arg(long, env = "STAGE_PREFIX", default_value = "staging/")]
    prefix: StagePrefix,
    /// Hours the signature stays valid
    #[arg(long, env = "STAGE_URL_HOURS", default_value_t = 6, value_parser = clap::value_parser!(u64).range(1..=168))]
    url_hours: u64,
    /// Another origin to fetch from (a local mirror in tests); the signature still names --domain
    #[arg(long, env = "STAGE_ORIGIN")]
    origin: Option<String>,
}

impl StageArgs {
    fn sign(&self, run: &StageRun) -> Result<SignedQuery> {
        let domain = self
            .domain
            .as_ref()
            .ok_or_else(|| eyre!("STAGE_DOMAIN (--domain) is required"))?;
        let key_pair_id = self
            .key_pair_id
            .clone()
            .ok_or_else(|| eyre!("STAGE_KEY_PAIR_ID (--key-pair-id) is required"))?;
        let key = self
            .private_key
            .as_ref()
            .ok_or_else(|| eyre!("STAGE_PRIVATE_KEY (--private-key) is required"))?;
        let signer = CloudFrontSigner::from_pem_file(key, key_pair_id)?;
        signer.sign_for_hours(&run_resource(domain, &self.prefix, run), self.url_hours)
    }

    fn origin(&self) -> Result<String> {
        match (&self.origin, &self.domain) {
            (Some(origin), _) => {
                let url = url::Url::parse(origin).wrap_err("STAGE_ORIGIN")?;
                if !matches!(url.scheme(), "http" | "https") || url.query().is_some() {
                    bail!("STAGE_ORIGIN must be an http(s) URL without a query");
                }
                Ok(origin.trim_end_matches('/').to_string())
            }
            (None, Some(domain)) => Ok(format!("https://{domain}")),
            (None, None) => bail!("STAGE_DOMAIN (--domain) or STAGE_ORIGIN (--origin) is required"),
        }
    }
}

fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn path_style_default(value: &str) -> Result<bool> {
    BoolishValueParser::new()
        .parse_ref(&clap::Command::new("blob-beam"), None, value.as_ref())
        .map_err(|_| eyre!("AWS_S3_FORCE_PATH_STYLE must be a boolean"))
}

/// Which remote schemes a command reads or writes, so only their credentials are looked for
/// (and reported)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Schemes {
    s3: bool,
    gcs: bool,
}

impl Schemes {
    /// Uploads, listings and `sync`
    const S3: Self = Self {
        s3: true,
        gcs: false,
    };

    fn of<'a>(sources: impl IntoIterator<Item = &'a ObjectSource>) -> Self {
        sources.into_iter().fold(
            Self {
                s3: false,
                gcs: false,
            },
            |schemes, source| Self {
                s3: schemes.s3 || matches!(source, ObjectSource::S3(_)),
                gcs: schemes.gcs || matches!(source, ObjectSource::Gcs(_)),
            },
        )
    }
}

impl S3Args {
    /// GCS auth: `--no-sign-request`, then `--bearer-token` (or `GOOGLE_OAUTH_ACCESS_TOKEN`),
    /// then [`GcsAuth::discover`]; nothing here goes over the network
    fn gcs_auth(&self, program: &str, quiet: bool) -> Result<GcsAuth> {
        if self.no_sign_request {
            return Ok(GcsAuth::Unsigned);
        }
        let (auth, origin) = match self
            .bearer_token
            .as_deref()
            .filter(|token| !token.is_empty())
        {
            Some(token) => (
                GcsAuth::static_token(
                    BearerToken::parse(token)
                        .wrap_err("--bearer-token (or GOOGLE_OAUTH_ACCESS_TOKEN)")?,
                ),
                "the token from --bearer-token or GOOGLE_OAUTH_ACCESS_TOKEN (not refreshed)"
                    .to_string(),
            ),
            None => {
                let discovered = GcsAuth::discover(&|name: &str| std::env::var(name).ok())?;
                (discovered.auth, discovered.origin.to_string())
            }
        };
        if !quiet {
            eprintln!("{program}: gs:// credentials: {origin}");
        }
        Ok(auth)
    }

    async fn write_auth(
        &self,
        shared: &UploadSharedArgs,
        program: &str,
        quiet: bool,
    ) -> Result<GcsAuth> {
        if shared.provider.is_some() || shared.signed_payload || shared.checksum.is_some() {
            bail!("S3 endpoint, signing, provider and checksum options cannot be used with gs://")
        }
        self.gcs_admin_auth(program, quiet).await
    }

    async fn gcs_admin_auth(&self, program: &str, quiet: bool) -> Result<GcsAuth> {
        if self.endpoint_url.is_some()
            || self.region.is_some()
            || self.profile.is_some()
            || self.path_style
        {
            bail!("S3 endpoint and signing options cannot be used with gs://")
        }
        let GcsAuth::Bearer(source) = self.gcs_auth(program, quiet)? else {
            bail!("GCS writes require credentials")
        };
        let provider = source
            .provider()
            .await?
            .ok_or_else(|| eyre!("GCS writes require credentials"))?;
        Ok(GcsAuth::Bearer(BearerAuth::Provider(provider)))
    }

    fn resolver(&self, program: &str, quiet: bool, schemes: Schemes) -> Result<SourceResolver> {
        let endpoint = self
            .endpoint_url
            .clone()
            .or_else(|| env_var("AWS_ENDPOINT_URL_S3"))
            .or_else(|| env_var("AWS_ENDPOINT_URL"));
        let region = self
            .region
            .clone()
            .or_else(|| env_var("AWS_REGION"))
            .or_else(|| env_var("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|| "us-east-1".to_string());
        let addressing = if self.path_style
            || schemes.s3
                && env_var("AWS_S3_FORCE_PATH_STYLE")
                    .as_deref()
                    .map(path_style_default)
                    .transpose()?
                    .unwrap_or(false)
        {
            Addressing::PathStyle
        } else {
            Addressing::Auto
        };
        let s3_endpoint = if schemes.s3 {
            S3Endpoint::new(endpoint.as_deref(), &region, addressing)?
        } else {
            S3Endpoint::default()
        };
        let s3_auth = if !schemes.s3 || self.no_sign_request {
            S3Auth::Unsigned
        } else {
            match load_credentials(
                &|name: &str| std::env::var(name).ok(),
                self.profile.as_deref(),
            )? {
                Some((credentials, origin)) => {
                    if !quiet && schemes.s3 {
                        let from = match origin {
                            CredentialOrigin::Environment => "the environment".to_string(),
                            CredentialOrigin::SharedFile { path, profile } => {
                                format!("profile {profile} in {}", path.display())
                            }
                        };
                        eprintln!("{program}: signing S3 requests with credentials from {from}");
                    }
                    S3Auth::SigV4(Arc::new(S3Signer::new(credentials, region)))
                }
                None => S3Auth::Unsigned,
            }
        };
        let gcs_auth = if schemes.gcs {
            self.gcs_auth(program, quiet)?
        } else {
            GcsAuth::Unsigned
        };
        Ok(SourceResolver {
            s3_endpoint,
            s3_auth,
            gcs_auth,
        })
    }
}

impl EngineArgs {
    /// The DNS mode; checked here rather than with clap's `requires`, which misses a global
    /// flag given on the other side of the subcommand
    fn dns_mode(&self) -> Result<DnsMode> {
        if !self.dns_pool {
            if self.dns_pool_size.is_some() || self.dns_refresh.is_some() {
                bail!("--dns-pool-size and --dns-refresh need --dns-pool");
            }
            return Ok(DnsMode::System);
        }
        let defaults = DnsPoolConfig::default();
        Ok(DnsMode::Pool(DnsPoolConfig {
            max_addrs: self.dns_pool_size.unwrap_or(defaults.max_addrs),
            refresh: self
                .dns_refresh
                .map_or(defaults.refresh, |refresh| refresh.0),
            ..defaults
        }))
    }

    fn transport(&self) -> Result<Transport> {
        let connections = self.connections.unwrap_or_else(|| {
            self.concurrency
                .max(NonZeroUsize::new(32).expect("non-zero"))
        });
        Transport::new(TransportConfig {
            connections,
            stall_timeout: self.stall_timeout.0,
            http2: self.http2,
            gcs_transport: self.gcs_transport,
            dns: self.dns_mode()?,
            max_connection_age: self.max_connection_age.map(|age| age.0),
        })
    }

    fn uploader(&self, program: &'static str, config: UploadConfig) -> Result<Uploader> {
        let events: UploadEventSink = if self.quiet {
            crate::upload::silent()
        } else {
            Arc::new(move |event| {
                if !matches!(event, UploadEvent::Progress { .. }) {
                    eprintln!("{program}: {event}");
                }
            })
        };
        Ok(Uploader::with_transport(self.transport()?, config, events))
    }

    fn fetcher(&self, program: &'static str) -> Result<Fetcher> {
        let transport = self.transport()?;
        let config = FetchConfig {
            concurrency: self.concurrency,
            chunk_size: NonZeroU64::new(self.chunk_size.0)
                .ok_or_else(|| eyre!("--chunk-size must be positive"))?,
            min_parallel_size: self.min_parallel_size.0,
            retry: RetryPolicy {
                max_retries: self.max_retries,
                ..RetryPolicy::default()
            },
            drop_page_cache: self.drop_page_cache,
            write_mode: self.write_mode,
            ..FetchConfig::default()
        };
        let events: EventSink = if self.quiet {
            crate::engine::silent()
        } else {
            Arc::new(move |event| eprintln!("{program}: {event}"))
        };
        Ok(Fetcher::with_transport(transport, config, events))
    }
}

/// `--write-mode`, parsed by [`WriteMode`]'s own parser so the CLI and library agree
fn parse_write_mode(text: &str) -> Result<WriteMode> {
    text.parse()
}

/// Prints moved bytes and the rate every 10 seconds until dropped
struct Ticker(tokio::task::JoinHandle<()>);

impl Ticker {
    fn start(fetcher: &Fetcher, program: &'static str, quiet: bool) -> Option<Self> {
        let fetcher = fetcher.clone();
        Self::counting(move || fetcher.bytes_received(), "received", program, quiet)
    }

    fn counting(
        bytes: impl Fn() -> u64 + Send + 'static,
        verb: &'static str,
        program: &'static str,
        quiet: bool,
    ) -> Option<Self> {
        if quiet {
            return None;
        }
        Some(Self(tokio::spawn(async move {
            let started = Instant::now();
            let mut interval = tokio::time::interval(Duration::from_secs(10));
            interval.tick().await;
            loop {
                interval.tick().await;
                let bytes = bytes();
                let secs = started.elapsed().as_secs_f64();
                eprintln!(
                    "{program}: {:.1} MB {verb}, {:.1} MB/s",
                    bytes as f64 / 1e6,
                    bytes as f64 / 1e6 / secs
                );
            }
        })))
    }
}

impl Drop for Ticker {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn print_report(report: &DownloadReport) {
    let status = match report.outcome {
        DownloadOutcome::Downloaded => "downloaded",
        DownloadOutcome::AlreadyPresent => "already present",
    };
    let mut line = format!(
        "{status}: {} ({:.1} MB) from {}",
        report.dest.display(),
        report.size as f64 / 1e6,
        report.source
    );
    if report.outcome == DownloadOutcome::Downloaded {
        line.push_str(&format!(
            ", {:.1} MB fetched in {:.2}s ({:.1} MB/s), {} chunks ({} resumed), {} retries",
            report.fetched_bytes as f64 / 1e6,
            report.elapsed_secs,
            report.mb_per_sec(),
            report.chunks_total,
            report.chunks_resumed,
            report.retries
        ));
    }
    if let Some(verified) = &report.verified {
        line.push_str(&format!(", verified {verified}"));
    }
    println!("{line}");
}

fn cleanup_message(outcome: &UploadOutcome, pending: &crate::upload::CleanupRef) -> String {
    let status = match outcome {
        UploadOutcome::Conflict => "the write condition failed",
        UploadOutcome::Unknown { .. } => "the write outcome is unknown",
        _ => "confirmed",
    };
    match pending {
        crate::upload::CleanupRef::GcsJournal(name) => format!(
            "{status}, GCS cleanup pending in {name}. Use uploads abort --include-journaled"
        ),
        crate::upload::CleanupRef::Sidecar(_) => {
            format!("{status}, but the local receipt could not be saved")
        }
        crate::upload::CleanupRef::GcsJournalAndSidecar { journal, .. } => format!(
            "{status}, GCS cleanup pending in {journal} (use uploads abort --include-journaled) and the local receipt could not be saved"
        ),
    }
}

fn print_upload(report: &UploadReport) {
    let object = format!(
        "{} ({:.1} MB) to {}",
        report
            .source
            .as_ref()
            .map_or_else(|| "stdin".to_string(), |path| path.display().to_string()),
        report.size as f64 / 1e6,
        report.target
    );
    let line = match &report.outcome {
        UploadOutcome::Uploaded {
            etag, crc64nvme, ..
        } => {
            let parts = match report.method {
                UploadMethod::Single => "one PUT".to_string(),
                UploadMethod::Resumable { .. } => "resumable".to_string(),
                UploadMethod::Sharded { plan } => format!("{} gRPC shards", plan.count()),
                UploadMethod::Composed { plan } => {
                    format!("{} parts and guarded compose", plan.count())
                }
                UploadMethod::Multipart { plan } => format!("{} parts", plan.count()),
            };
            let crc = crc64nvme.map_or(String::new(), |crc| format!(", CRC64NVME {crc}"));
            let blake3 = report
                .blake3
                .map_or(String::new(), |hash| format!(", BLAKE3 {hash}"));
            let resumed = match report.parts_resumed {
                0 => String::new(),
                resumed => format!(" ({resumed} resumed)"),
            };
            format!(
                "uploaded: {object}, ETag {etag}{crc}{blake3}, {parts}{resumed}, {:.1} MB sent in {:.2}s ({:.1} MB/s), {} retries",
                report.sent_bytes as f64 / 1e6,
                report.elapsed_secs,
                report.mb_per_sec(),
                report.retries
            )
        }
        UploadOutcome::Skipped {
            etag, crc64nvme, ..
        } => {
            let blake3 = report
                .blake3
                .map_or(String::new(), |hash| format!(", BLAKE3 {hash}"));
            format!(
                "already stored: {object}, ETag {etag}, CRC64NVME {crc64nvme}{blake3}, checked in {:.2}s",
                report.elapsed_secs
            )
        }
        UploadOutcome::GcsUploaded { receipt, .. } | UploadOutcome::GcsSkipped { receipt } => {
            let verb = if matches!(report.outcome, UploadOutcome::GcsSkipped { .. }) {
                "already stored"
            } else {
                "uploaded"
            };
            let digest = report
                .blake3
                .map_or(String::new(), |h| format!(", BLAKE3 {h}"));
            format!(
                "{verb}: {object}, generation {}, CRC32C {}{digest}",
                receipt.generation(),
                receipt.crc32c()
            )
        }
        UploadOutcome::Conflict => format!("conflict: {object} was not written"),
        UploadOutcome::Unknown { reason } => format!("unknown: {object}: {reason}"),
    };
    println!("{line}");
    if let Some(
        crate::upload::CleanupRef::GcsJournal(name)
        | crate::upload::CleanupRef::GcsJournalAndSidecar { journal: name, .. },
    ) = &report.cleanup_pending
    {
        eprintln!(
            "GCS cleanup pending in {name}, use uploads list and uploads abort --include-journaled"
        );
    }
}

/// Streams stdin to `target` through an [`UploadWriter`] until stdin closes
async fn put_stdin(
    uploader: &Uploader,
    target: UploadTarget,
    put: &PutArgs,
) -> Result<UploadReport> {
    if put.shared.blake3_meta.is_some() {
        bail!(
            "--blake3-meta needs the BLAKE3 before the upload starts, which a stream from stdin cannot give; --blake3 reports it after the upload instead"
        );
    }
    let mut writer = uploader.writer(WriterJob {
        target,
        metadata: put.shared.metadata()?,
        digest: if put.shared.blake3 {
            StreamDigest::Report
        } else {
            StreamDigest::None
        },
        part_size: match put.size_hint {
            Some(hint) => StreamPartSize::SizeHint(hint.0),
            None => StreamPartSize::Default,
        },
    })?;
    use tokio::io::AsyncWriteExt;

    let mut chunks = read_stdin()?;
    loop {
        // an idle stdin must not hide a failed upload, so wait on both
        let chunk = tokio::select! {
            biased;
            () = writer.stopped() => break,
            chunk = chunks.recv() => chunk,
        };
        match chunk {
            None => break,
            // a failed write leaves its failure for finish() to return
            Some(Ok(bytes)) => {
                if writer.write_all(&bytes).await.is_err() {
                    break;
                }
            }
            // a failed read of stdin must not commit what arrived before it
            Some(Err(error)) => {
                return Err(match writer.abort().await {
                    Err(failure) => failure,
                    Ok(()) => {
                        eyre!(error).wrap_err("reading stdin failed, so the upload was aborted")
                    }
                });
            }
        }
    }
    writer.finish().await
}

/// Reads stdin on a thread of its own, in chunks of at most 1 MiB, two ahead at most; the
/// channel closes at end of input
///
/// A plain thread rather than Tokio's blocking pool, whose reads cannot be cancelled and so
/// would hold up the runtime's shutdown after an upload failed while stdin stayed open; the
/// process exits with the thread still blocked
fn read_stdin() -> Result<tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>> {
    use std::io::{ErrorKind, Read};

    const CHUNK: usize = 1 << 20;
    let (chunks, received) = tokio::sync::mpsc::channel(2);
    std::thread::Builder::new()
        .name("blob-beam-stdin".into())
        .spawn(move || {
            let mut stdin = std::io::stdin().lock();
            loop {
                let mut chunk = vec![0; CHUNK];
                let read = match stdin.read(&mut chunk) {
                    Ok(0) => return,
                    Ok(read) => read,
                    Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                    Err(error) => {
                        let _ = chunks.blocking_send(Err(error));
                        return;
                    }
                };
                chunk.truncate(read);
                if chunks.blocking_send(Ok(chunk)).is_err() {
                    return;
                }
            }
        })
        .wrap_err("starting the stdin reader")?;
    Ok(received)
}

/// A short stand-in for an upload ID, enough to tell uploads apart without the capability
fn upload_fingerprint(info: &MultipartUploadInfo) -> String {
    let hash = blake3::hash(info.upload_id().as_str().as_bytes());
    format!("id:{}", &hash.to_hex()[..12])
}

/// Whether a local journal holds this upload of `bucket`
fn journaled(
    journals: &[JournaledUpload],
    bucket: &S3BucketTarget,
    info: &MultipartUploadInfo,
) -> bool {
    let endpoint = endpoint_label(&bucket.endpoint);
    journals.iter().any(|journal| {
        journal.owns(
            &endpoint,
            bucket.bucket.as_str(),
            &info.key,
            info.upload_id(),
        )
    })
}

/// The most `ListMultipartUploads` pages `uploads` reads (1,000 uploads each)
const UPLOADS_MAX_PAGES: usize = 100;

/// `uploads list` and `uploads abort`
async fn uploads(program: &'static str, engine: &EngineArgs, action: &UploadsAction) -> Result<()> {
    let scope = match action {
        UploadsAction::List { scope, .. } | UploadsAction::Abort { scope, .. } => scope,
    };
    if matches!(scope.prefix, PrefixUrl::Gcs(_))
        && matches!(action, UploadsAction::List { show_ids: true, .. })
    {
        bail!("--show-ids is unavailable for GCS, use upload fingerprints")
    }
    if matches!(scope.prefix, PrefixUrl::Gcs(_)) {
        engine.gcs_transport.require_http()?;
    }
    let state_dir = scope.state.resolve()?;
    let config = UploadConfig {
        retry: RetryPolicy {
            max_retries: engine.max_retries,
            ..RetryPolicy::default()
        },
        ..UploadConfig::new(state_dir.clone())
    };
    let uploader = engine.uploader(program, config)?;
    let prefix = scope.prefix.prefix();
    let bucket = match &scope.prefix {
        PrefixUrl::Gcs(url) => {
            if let UploadsAction::Abort { key, .. } = action {
                match key {
                    Some(key) if key.starts_with(prefix) => {
                        key.parse::<crate::gcs::GcsKey>()?;
                    }
                    Some(_) => bail!("--key must be under the GCS prefix"),
                    None if prefix.is_empty() => {
                        bail!("aborting uploads across a whole bucket needs --key")
                    }
                    _ => {}
                }
            }
            let bucket = GcsBucketTarget::new(
                url.bucket().clone(),
                scope.s3.gcs_admin_auth(program, engine.quiet).await?,
            );
            let filter = match action {
                UploadsAction::Abort { key: Some(key), .. } => key,
                _ => prefix,
            };
            let rows = uploader
                .list_gcs_uploads(&bucket, filter, UPLOADS_MAX_PAGES)
                .await?;
            match action {
                UploadsAction::List { .. } if engine.json => {
                    println!("{}", serde_json::to_string_pretty(&rows)?)
                }
                UploadsAction::List { .. } => {
                    for row in rows {
                        println!(
                            "{}  {}  {}  {:?}",
                            row.initiated, row.upload, row.key, row.kind
                        );
                    }
                }
                UploadsAction::Abort {
                    key,
                    older_than,
                    include_journaled,
                    ..
                } => {
                    let cutoff = older_than.map(|age| S3Timestamp::now().saturating_sub(age.0));
                    let (mut aborted, mut kept, mut failed) = (0, 0, 0);
                    for row in rows {
                        if key.as_ref().is_some_and(|k| *k != row.key)
                            || cutoff.is_some_and(|c| row.initiated > c)
                        {
                            continue;
                        }
                        match uploader
                            .abort_gcs_upload(&bucket, &row, *include_journaled)
                            .await
                        {
                            Ok(true) => aborted += 1,
                            Ok(false) => kept += 1,
                            Err(e) => {
                                failed += 1;
                                eprintln!("{program}: aborting {} failed: {e:#}", row.key);
                            }
                        }
                    }
                    println!("{aborted} aborted, {kept} kept, {failed} failed");
                    if failed != 0 {
                        bail!("GCS multipart cleanup incomplete")
                    }
                }
            }
            return Ok(());
        }
        PrefixUrl::S3(url) => {
            let resolver = scope.s3.resolver(program, engine.quiet, Schemes::S3)?;
            S3BucketTarget {
                endpoint: resolver.s3_endpoint,
                bucket: url.bucket.clone(),
                auth: resolver.s3_auth,
            }
        }
    };
    let place = format!("s3://{}/{prefix}", bucket.bucket);
    match action {
        UploadsAction::List { show_ids, .. } => {
            let listed = uploader
                .list_uploads(&bucket, prefix, UPLOADS_MAX_PAGES)
                .await?;
            let journals = state_dir.journaled_uploads()?;
            let rows: Vec<serde_json::Value> = listed
                .iter()
                .map(|info| {
                    let id = if *show_ids {
                        info.upload_id().as_str().to_string()
                    } else {
                        upload_fingerprint(info)
                    };
                    serde_json::json!({
                        "key": info.key,
                        "initiated": info.initiated.to_string(),
                        "journaled": journaled(&journals, &bucket, info),
                        "upload": id,
                    })
                })
                .collect();
            if engine.json {
                println!("{}", serde_json::to_string_pretty(&rows)?);
                return Ok(());
            }
            for row in &rows {
                println!(
                    "{}  {}  {}{}",
                    row["initiated"].as_str().unwrap_or_default(),
                    row["upload"].as_str().unwrap_or_default(),
                    row["key"].as_str().unwrap_or_default(),
                    if row["journaled"].as_bool() == Some(true) {
                        "  (journaled here)"
                    } else {
                        ""
                    }
                );
            }
            println!("{} open multipart uploads under {place}", rows.len());
        }
        UploadsAction::Abort {
            key,
            older_than,
            include_journaled,
            ..
        } => {
            if let Some(key) = key {
                if !key.starts_with(prefix) {
                    bail!("--key {key:?} is not under {place}");
                }
                key.parse::<crate::source::S3Key>()?;
            } else if prefix.is_empty() {
                bail!(
                    "aborting uploads across a whole bucket needs --key; give a prefix such as s3://{}/dir/",
                    bucket.bucket
                );
            }
            let cutoff = older_than.map(|age| S3Timestamp::now().saturating_sub(age.0));
            let listed = uploader
                .list_uploads(&bucket, key.as_deref().unwrap_or(prefix), UPLOADS_MAX_PAGES)
                .await?;
            // read after the listing: every listed upload's run journaled its Create attempt
            // before sending it, so a run that started during the listing is seen here
            let journals = state_dir.journaled_uploads()?;
            let (mut aborted, mut gone, mut skipped, mut failed) = (0u32, 0u32, 0u32, 0u32);
            for info in &listed {
                if key.as_ref().is_some_and(|key| *key != info.key)
                    || cutoff.is_some_and(|cutoff| info.initiated > cutoff)
                {
                    continue;
                }
                let id = upload_fingerprint(info);
                if !include_journaled && journaled(&journals, &bucket, info) {
                    skipped += 1;
                    if !engine.quiet {
                        eprintln!(
                            "{program}: skipping {} ({id}), which a local journal will resume; --include-journaled aborts it",
                            info.key
                        );
                    }
                    continue;
                }
                let object = bucket.object(info.key.parse()?);
                match uploader.abort_upload(&object, info.upload_id()).await {
                    Ok(AbortOutcome::Aborted) => {
                        aborted += 1;
                        println!("aborted: {} ({id}, initiated {})", info.key, info.initiated);
                    }
                    Ok(AbortOutcome::Gone) => gone += 1,
                    Err(err) => {
                        failed += 1;
                        eprintln!("{program}: aborting {} ({id}) failed: {err:#}", info.key);
                    }
                }
            }
            println!(
                "{aborted} aborted, {gone} already gone, {skipped} journaled and kept under {place}"
            );
            if failed > 0 {
                bail!("{failed} uploads could not be aborted");
            }
        }
    }
    Ok(())
}

fn print_bulk_upload(report: &BulkUploadReport, json: bool, place: &str) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(report)?);
        return Ok(());
    }
    for object in &report.objects {
        print_upload(object);
    }
    let sent = report.sent_bytes() as f64 / 1e6;
    let secs = report.elapsed_secs;
    let skipped = match (report.skipped, report.already_stored()) {
        (0, 0) => String::new(),
        (n, 0) => format!(" ({n} skipped)"),
        (0, stored) => format!(" ({stored} already stored)"),
        (n, stored) => format!(" ({n} skipped, {stored} already stored)"),
    };
    println!(
        "uploaded to {place}: {} files{skipped}, {sent:.1} MB sent in {secs:.2}s ({:.1} MB/s)",
        report.objects.len(),
        report.mb_per_sec()
    );
    Ok(())
}

fn print_bulk(report: &BulkReport, elapsed: Duration, json: bool, what: &str) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(report)?);
        return Ok(());
    }
    for file in &report.files {
        print_report(file);
    }
    for (path, built) in &report.joined {
        println!(
            "{}: {path}",
            if *built { "joined" } else { "already joined" }
        );
    }
    let fetched = report.fetched_bytes() as f64 / 1e6;
    let secs = elapsed.as_secs_f64();
    println!(
        "{what}: {} files, {fetched:.1} MB fetched in {secs:.2}s ({:.1} MB/s)",
        report.files.len(),
        if secs > 0.0 { fetched / secs } else { 0.0 }
    );
    Ok(())
}

fn get_dest(source: &ObjectSource, out: &Path) -> Result<PathBuf> {
    let is_dir_hint = out.as_os_str().to_string_lossy().ends_with('/') || out.is_dir();
    if !is_dir_hint {
        return Ok(out.to_path_buf());
    }
    let name = source
        .file_name()
        .ok_or_else(|| eyre!("{source} has no file name; give OUT as a file path"))?;
    if name == "." || name == ".." || name.contains('/') {
        bail!("{source} has no usable file name; give OUT as a file path");
    }
    Ok(out.join(name))
}

/// Runs the `blob-beam` command line on this process's arguments
pub fn run() -> Result<()> {
    run_as(DEFAULT_NAME)
}

/// Runs the command line on this process's arguments under another program name
pub fn run_as(program: &'static str) -> Result<()> {
    run_from(program, std::env::args_os())
}

/// Runs the command line on `args` (program name first) under `program`
///
/// Installs the `color-eyre` report handler and a multi-threaded Tokio runtime, so call it at
/// most once per process. Invalid arguments, `--help` and `--version` print and exit the process
/// as clap does
pub fn run_from<I, T>(program: &'static str, args: I) -> Result<()>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let cli = Cli::try_parse_as(program, args).unwrap_or_else(|error| error.exit());
    color_eyre::install()?;
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .wrap_err("starting the Tokio runtime")?
        .block_on(cli.execute())
}

impl Cli {
    /// Parses `args` (program name first) with `program` as the name in help and version output
    pub fn try_parse_as<I, T>(program: &'static str, args: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        let mut command = Self::command().name(program).bin_name(program);
        let matches = command.try_get_matches_from_mut(args)?;
        let mut cli =
            Self::from_arg_matches(&matches).map_err(|error| error.format(&mut command))?;
        cli.program = program;
        Ok(cli)
    }

    /// Runs the parsed command on the current Tokio runtime
    pub async fn execute(self) -> Result<()> {
        let cli = self;
        let program = cli.program;
        let engine = &cli.engine;
        // global flags, so a command that builds no transport must still refuse a bad mix
        engine.dns_mode()?;
        engine.gcs_transport.supported()?;
        let started = Instant::now();
        match &cli.command {
            Command::Get {
                source,
                out,
                digest,
                force,
                s3,
            } => {
                // parsed here, not by clap, whose errors print the raw argument
                let source: ObjectSource = source.parse()?;
                let source = &source;
                let resolver = s3.resolver(program, engine.quiet, Schemes::of([source]))?;
                let expected = ExpectedDigest::from_options(digest.sha256, digest.blake3)?;
                let fetcher = engine.fetcher(program)?;
                let _ticker = Ticker::start(&fetcher, program, engine.quiet);
                let job = DownloadJob {
                    object: resolver.resolve(source)?,
                    dest: get_dest(source, out)?,
                    verification: expected.map_or(Verification::None, Verification::Digest),
                    size: None,
                    force: *force,
                };
                let report = fetcher.download(&job).await?;
                if engine.json {
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else {
                    print_report(&report);
                }
            }
            Command::Put {
                file,
                target,
                put,
                s3,
            } => {
                let target = match target.parse::<ObjectSource>()? {
                    ObjectSource::Http(_) => bail!("put needs an s3:// or gs:// target"),
                    ObjectSource::S3(object) => {
                        if put.if_generation_match.is_some() {
                            bail!("--if-generation-match requires a gs:// target")
                        }
                        put.shared.check_s3()?;
                        let resolver = s3.resolver(program, engine.quiet, Schemes::S3)?;
                        let mut target = S3ObjectTarget::new(
                            resolver.s3_endpoint,
                            object.bucket,
                            object.key,
                            resolver.s3_auth,
                        );
                        if let Some(provider) = put.shared.provider {
                            target.provider = provider;
                        }
                        UploadTarget::s3(target, put.overwrite())
                    }
                    ObjectSource::Gcs(object) => {
                        let policy = put.gcs_policy()?;
                        if file.as_os_str() == "-" && put.skip_existing.is_some() {
                            bail!("--skip-existing requires a closed file")
                        }
                        let auth = s3.write_auth(&put.shared, program, engine.quiet).await?;
                        UploadTarget::gcs(
                            GcsBucketTarget::new(object.bucket, auth).object(object.object),
                            policy,
                        )
                    }
                };
                let display = target.to_string();
                let uploader = engine.uploader(
                    program,
                    put.shared
                        .config(engine.max_retries, engine.drop_page_cache)?,
                )?;
                let streamed = file.as_os_str() == "-";
                if put.size_hint.is_some() && !streamed {
                    bail!("--size-hint is for `put -`; a file's size is known");
                }
                let counter = uploader.clone();
                let _ticker =
                    Ticker::counting(move || counter.bytes_sent(), "sent", program, engine.quiet);
                let uploaded = if streamed {
                    put_stdin(&uploader, target, put).await
                } else {
                    let prepared = uploader.prepare(UploadJob {
                        source: UploadSource::open(file)?,
                        target,
                        metadata: put.shared.metadata()?,

                        digest: put.shared.digest()?,
                    })?;
                    uploader.upload(&prepared).await
                };
                let report = match uploaded {
                    Ok(report) => report,
                    Err(err) => {
                        if let Some(open) = err.downcast_ref::<UploadLeftOpen>() {
                            // the one place the capability is shown: the user needs it to abort
                            eprintln!(
                                "{program}: open multipart upload for {}: --upload-id {}",
                                open.target(),
                                open.upload_id().as_str()
                            );
                        }
                        return Err(err);
                    }
                };
                if engine.json {
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else {
                    print_upload(&report);
                }
                if let Some(pending) = &report.cleanup_pending {
                    bail!("{display}: {}", cleanup_message(&report.outcome, pending))
                }
                match &report.outcome {
                    UploadOutcome::Uploaded { .. }
                    | UploadOutcome::Skipped { .. }
                    | UploadOutcome::GcsUploaded { .. }
                    | UploadOutcome::GcsSkipped { .. } => {}
                    UploadOutcome::Conflict => {
                        bail!("{display}: the write condition failed; nothing was written")
                    }
                    UploadOutcome::Unknown { reason } => {
                        bail!("{display}: could not tell whether the upload landed: {reason}")
                    }
                }
            }
            Command::PutTree {
                dir,
                prefix,
                tree,
                s3,
            } => {
                let overwrite = tree.overwrite()?;
                let bucket = match prefix {
                    PrefixUrl::S3(_) => {
                        tree.shared.check_s3()?;
                        prefix.bucket(&s3.resolver(program, engine.quiet, Schemes::S3)?)
                    }
                    PrefixUrl::Gcs(url) => BucketTarget::Gcs(GcsBucketTarget::new(
                        url.bucket().clone(),
                        s3.write_auth(&tree.shared, program, engine.quiet).await?,
                    )),
                };
                let metadata = tree.shared.metadata()?;
                let digest = tree.shared.digest()?;
                let uploader = engine.uploader(
                    program,
                    tree.shared
                        .config(engine.max_retries, engine.drop_page_cache)?,
                )?;
                let files = walk_tree(dir)?;
                let existing: HashMap<String, u64> = match tree.skip_existing {
                    Some(SkipExisting::Size) => uploader
                        .list_objects(&bucket, prefix.prefix(), None)
                        .await?
                        .into_iter()
                        .map(|item| match item {
                            ListedEntry::S3(o) => (o.key, o.size),
                            ListedEntry::Gcs(o) => {
                                (o.identity().object.to_string(), o.stored_size())
                            }
                        })
                        .collect(),
                    _ => HashMap::new(),
                };
                let mut plan = UploadPlan::default();
                let mut skipped = 0usize;
                for file in files {
                    let key = format!("{}{}", prefix.prefix(), file.rel_path);
                    let target = match &bucket {
                        BucketTarget::S3(b) => {
                            let mut t = b.object(key.parse()?);
                            if let Some(provider) = tree.shared.provider {
                                t.provider = provider;
                            }
                            UploadTarget::s3(t, overwrite.clone())
                        }
                        BucketTarget::Gcs(b) => {
                            let policy = if tree.if_absent {
                                GcsWritePolicy::Write(WritePrecondition::IfAbsent)
                            } else if matches!(tree.skip_existing, Some(SkipExisting::Checksum)) {
                                GcsWritePolicy::SkipIfChecksumMatches
                            } else {
                                GcsWritePolicy::Write(WritePrecondition::Unconditional)
                            };
                            UploadTarget::gcs(b.object(key.parse()?), policy)
                        }
                    };
                    let source = UploadSource::deferred(&file.path)?;
                    if existing.get(&key) == Some(&source.len()) {
                        skipped += 1;
                        continue;
                    }
                    plan.jobs.push(UploadJob {
                        source,
                        target,
                        metadata: metadata.clone(),
                        digest: digest.clone(),
                    });
                }
                let options = BulkUploadOptions {
                    max_open_uploads: tree.max_open_uploads,
                    small_streams: tree.small_streams,
                    hash_ahead_bytes: tree.hash_ahead.0,
                    progress_interval: None,
                };
                let counter = uploader.clone();
                let _ticker =
                    Ticker::counting(move || counter.bytes_sent(), "sent", program, engine.quiet);
                let mut report = match uploader.upload_plan(&plan, options).await {
                    Ok(report) => report,
                    Err(err) => {
                        if let Some(open) = err.downcast_ref::<UploadLeftOpen>() {
                            eprintln!(
                                "{program}: open multipart upload for {}: --upload-id {}",
                                open.target(),
                                open.upload_id().as_str()
                            );
                        }
                        return Err(err);
                    }
                };
                report.skipped = skipped;
                let place = match &bucket {
                    BucketTarget::S3(b) => format!("s3://{}/{}", b.bucket, prefix.prefix()),
                    BucketTarget::Gcs(b) => format!("gs://{}/{}", b.bucket(), prefix.prefix()),
                };
                print_bulk_upload(&report, engine.json, &place)?;
                if report.has_unsettled() {
                    let conflicts = report
                        .objects
                        .iter()
                        .filter(|o| matches!(o.outcome, UploadOutcome::Conflict))
                        .count();
                    let unknown = report
                        .objects
                        .iter()
                        .filter(|o| matches!(o.outcome, UploadOutcome::Unknown { .. }))
                        .count();
                    let pending = report
                        .objects
                        .iter()
                        .filter(|o| o.cleanup_pending.is_some())
                        .count();
                    bail!(
                        "{place}: {conflicts} conflicts and {unknown} unknown outcomes out of {} objects, {pending} objects need cleanup",
                        report.objects.len()
                    );
                }
            }
            Command::Uploads { action } => uploads(program, engine, action).await?,
            Command::PullStage {
                run,
                out_dir,
                stage,
                sums_blake3,
                signed_query,
                signed_query_file,
                file_concurrency,
                small_streams,
                keep_parts,
                no_verify,
                force,
            } => {
                let query = match (signed_query, signed_query_file) {
                    (Some(query), _) => query.parse::<SignedQuery>()?,
                    (None, Some(path)) => std::fs::read_to_string(path)
                        .wrap_err_with(|| format!("reading {}", path.display()))?
                        .parse()?,
                    (None, None) => stage.sign(run)?,
                };
                let fetcher = engine.fetcher(program)?;
                let _ticker = Ticker::start(&fetcher, program, engine.quiet);
                let config = PullStage {
                    origin: stage.origin()?,
                    prefix: stage.prefix.clone(),
                    run: run.clone(),
                    query,
                    sums_blake3: *sums_blake3,
                    verify: !no_verify,
                    options: BulkOptions {
                        file_concurrency: *file_concurrency,
                        small_streams: *small_streams,
                        keep_parts: *keep_parts,
                        force: *force,
                    },
                };
                let report = pull_stage(&fetcher, &config, out_dir).await?;
                print_bulk(
                    &report,
                    started.elapsed(),
                    engine.json,
                    &format!("run {run} pulled to {}", out_dir.display()),
                )?;
            }
            Command::StageSign { run, stage } => {
                println!("{}", stage.sign(run)?.expose());
            }
            Command::Manifest {
                manifest,
                out_dir,
                bulk,
                keep_parts,
                no_verify,
                s3,
            } => {
                let parsed = Manifest::load(manifest)?;
                let schemes = Schemes::of(parsed.files.iter().map(|file| &file.source));
                let plan =
                    parsed.plan(&s3.resolver(program, engine.quiet, schemes)?, !no_verify)?;
                let fetcher = engine.fetcher(program)?;
                let _ticker = Ticker::start(&fetcher, program, engine.quiet);
                let options = BulkOptions {
                    file_concurrency: bulk.file_concurrency,
                    small_streams: bulk.small_streams,
                    keep_parts: *keep_parts,
                    force: bulk.force,
                };
                let report = run_bulk(&fetcher, plan, out_dir, options).await?;
                print_bulk(
                    &report,
                    started.elapsed(),
                    engine.json,
                    &format!("manifest pulled to {}", out_dir.display()),
                )?;
            }
            Command::Sync {
                prefix,
                out_dir,
                keys_file,
                suffix,
                max_files,
                bulk,
                s3,
            } => {
                let schemes = match prefix {
                    PrefixUrl::S3(_) => Schemes::S3,
                    PrefixUrl::Gcs(_) => Schemes {
                        s3: false,
                        gcs: true,
                    },
                };
                let resolver = s3.resolver(program, engine.quiet, schemes)?;
                let fetcher = engine.fetcher(program)?;
                let filter = SyncFilter {
                    suffix: suffix.clone(),
                    max_files: *max_files,
                };
                let objects = match keys_file {
                    Some(path) => read_keys_file(path)?,
                    None => list_objects(&fetcher, &resolver, prefix, &filter).await?,
                };
                let plan = plan_sync(&resolver, prefix, objects, &filter)?;
                if plan.files.is_empty() {
                    bail!("nothing to download under the selected prefix");
                }
                let _ticker = Ticker::start(&fetcher, program, engine.quiet);
                let options = BulkOptions {
                    file_concurrency: bulk.file_concurrency,
                    small_streams: bulk.small_streams,
                    keep_parts: false,
                    force: bulk.force,
                };
                let report = run_bulk(&fetcher, plan, out_dir, options).await?;
                print_bulk(
                    &report,
                    started.elapsed(),
                    engine.json,
                    &format!("synced to {}", out_dir.display()),
                )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use clap::error::ErrorKind;

    use super::*;

    #[test]
    fn conflict_with_cleanup_never_claims_success() {
        let message = cleanup_message(
            &UploadOutcome::Conflict,
            &crate::upload::CleanupRef::GcsJournal("gcs-test".into()),
        );
        assert!(
            message.contains("condition failed")
                && message.contains("cleanup")
                && !message.contains("confirmed"),
            "{message}"
        );
    }

    #[test]
    fn put_help_documents_path_style_environment() {
        let help = Cli::try_parse_as("bb", ["bb", "put", "--help"])
            .err()
            .unwrap();
        assert!(help.to_string().contains("AWS_S3_FORCE_PATH_STYLE"));
        for value in ["true", "1", "YES", "on"] {
            assert!(path_style_default(value).unwrap());
        }
        assert!(!path_style_default("off").unwrap());
        assert!(path_style_default("typo").is_err());
    }

    #[tokio::test]
    async fn invalid_writes_and_unsupported_routes_fail_before_io() {
        for (flags, expected) in [
            (&["--if-match", "abc"][..], "--if-generation-match"),
            (&["--no-sign-request"], "credentials"),
            (&["--checksum", "crc64nvme"], "S3"),
            (&["--signed-payload"], "S3"),
            (&["--endpoint-url", "http://bad"], "S3"),
            (&["--path-style"], "S3"),
            (&["--profile", "x"], "S3"),
            (&["--provider", "aws"], "S3"),
        ] {
            let args = ["bb", "put", "missing-file", "gs://bucket/key"]
                .into_iter()
                .chain(flags.iter().copied());
            let err = Cli::try_parse_as("bb", args)
                .unwrap()
                .execute()
                .await
                .unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
        }
        for flags in [
            &["--if-generation-match", "0"][..],
            &["--if-generation-match", "+2"],
            &["--if-generation-match", "9223372036854775808"],
            &["--if-absent", "--if-generation-match", "2"],
            &["--skip-existing", "checksum", "--if-generation-match", "2"],
        ] {
            let err = Cli::try_parse_as(
                "bb",
                ["bb", "put", "-", "gs://bucket/key"]
                    .into_iter()
                    .chain(flags.iter().copied()),
            )
            .err()
            .unwrap();
            assert!(err.to_string().contains("--if-generation-match"));
        }
        assert_eq!(
            Cli::try_parse_as(
                "bb",
                [
                    "bb",
                    "put-tree",
                    "dir",
                    "gs://bucket/",
                    "--if-generation-match",
                    "2"
                ]
            )
            .err()
            .unwrap()
            .kind(),
            ErrorKind::UnknownArgument
        );
        for verb in ["list", "ls"] {
            let cli = Cli::try_parse_as(
                "bb",
                [
                    "bb",
                    "uploads",
                    verb,
                    "gs://bucket/",
                    "--show-ids",
                    "--no-sign-request",
                ],
            )
            .unwrap();
            assert!(
                cli.execute()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("--show-ids")
            );
        }
        if !cfg!(feature = "gcs-grpc") {
            let cli = Cli::try_parse_as(
                "bb",
                [
                    "bb",
                    "manifest",
                    "missing-file",
                    "out",
                    "--gcs-transport",
                    "grpc",
                ],
            )
            .unwrap();
            assert!(
                cli.execute()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("gRPC")
            );
        }
    }

    #[test]
    fn wrapper_name_shows_in_help_and_version() {
        let version = Cli::try_parse_as("my-fetch", ["my-fetch", "--version"])
            .err()
            .expect("--version stops parsing");
        assert_eq!(version.kind(), ErrorKind::DisplayVersion);
        assert_eq!(
            version.render().to_string().trim(),
            format!("my-fetch {}", env!("CARGO_PKG_VERSION"))
        );
        let help = Cli::try_parse_as("my-fetch", ["my-fetch", "--help"])
            .err()
            .expect("--help stops parsing");
        assert!(
            help.render()
                .to_string()
                .contains("Usage: my-fetch [OPTIONS] <COMMAND>"),
            "{}",
            help.render()
        );
        let cli = Cli::try_parse_as("my-fetch", ["my-fetch", "stage-sign", "run-1"]).unwrap();
        assert_eq!(cli.program, "my-fetch");
        assert!(matches!(cli.command, Command::StageSign { .. }));
    }

    #[test]
    fn dns_pool_flags_combine_on_either_side_of_the_subcommand() {
        let dns = |args: &[&str]| {
            let args = ["blob-beam"].iter().chain(args).copied();
            Cli::try_parse_as("blob-beam", args)
                .unwrap()
                .engine
                .dns_mode()
                .map_err(|error| error.to_string())
        };
        let pool = |size: usize, refresh: u64| {
            Ok(DnsMode::Pool(DnsPoolConfig {
                max_addrs: NonZeroUsize::new(size).unwrap(),
                refresh: Duration::from_secs(refresh),
                ..DnsPoolConfig::default()
            }))
        };
        assert_eq!(dns(&["get", "https://h/x", "/tmp/x"]), Ok(DnsMode::System));
        assert_eq!(
            dns(&["--dns-pool", "get", "https://h/x", "/tmp/x"]),
            pool(32, 10)
        );
        assert_eq!(
            dns(&[
                "--dns-pool",
                "get",
                "https://h/x",
                "/tmp/x",
                "--dns-pool-size",
                "3"
            ]),
            pool(3, 10)
        );
        assert_eq!(
            dns(&[
                "--dns-refresh",
                "5s",
                "get",
                "https://h/x",
                "/tmp/x",
                "--dns-pool"
            ]),
            pool(32, 5)
        );
        let refused = dns(&["get", "https://h/x", "/tmp/x", "--dns-refresh", "5s"]).unwrap_err();
        assert!(refused.contains("need --dns-pool"), "{refused}");
    }

    #[test]
    fn put_tree_allows_size_skip_with_if_absent_and_rejects_checksum_skip_with_if_absent() {
        let parsed = Cli::try_parse_as(
            "blob-beam",
            [
                "blob-beam",
                "put-tree",
                "--skip-existing",
                "size",
                "--if-absent",
                "/tmp/src",
                "s3://bucket/prefix/",
            ],
        )
        .unwrap();
        let Command::PutTree { tree, .. } = parsed.command else {
            panic!("expected PutTree")
        };
        assert_eq!(tree.overwrite().unwrap(), Overwrite::IfAbsent);

        let parsed = Cli::try_parse_as(
            "blob-beam",
            [
                "blob-beam",
                "put-tree",
                "--skip-existing",
                "checksum",
                "--if-absent",
                "/tmp/src",
                "s3://bucket/prefix/",
            ],
        )
        .unwrap();
        let Command::PutTree { tree, .. } = parsed.command else {
            panic!("expected PutTree")
        };
        assert!(tree.overwrite().is_err());
    }
}

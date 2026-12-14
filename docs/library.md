# Library guide

Examples for the `blob_beam` crate. Full API docs are on [docs.rs](https://docs.rs/blob-beam).

## Setup

```toml
[dependencies]
blob-beam = { version = "0.7", default-features = false }
```

This configuration omits the CLI and gRPC dependencies. Add `features = ["gcs-grpc"]`
to use gRPC without the CLI. The wire definitions ship with the crate. No protobuf
compiler is required. This feature also includes the private ALTS transport.
Linux Compute Engine clients can use DirectPath with the attached VM account.

| Feature | Default | What it adds |
|---|---|---|
| `cli` | on | `blob_beam::cli` and the `blob-beam` binary (clap, color-eyre) |
| `gcs-grpc` | on | Cloud Storage v2 over TLS or DirectPath with its own HTTP/2 connections |
| `http2` | off | `--http2` / `TransportConfig::http2`, through reqwest's `http2` |
| `mmap` | off | `digest::blake3_file` (and a download's read-back BLAKE3 check) through a memory map, through blake3's `mmap` |

`http2` is opt-in because turning on reqwest's `http2` unifies into every crate of a downstream
workspace, whose HTTPS clients would then negotiate h2 through ALPN.

`mmap` is opt-in because a memory map of a large file can push a host into swap when several
are hashed at once, and a file truncated under a map raises `SIGBUS`. Without it, a file's
BLAKE3 is read in 4 MiB chunks on up to 32 threads, each hashing what it read (at most
128 MiB of buffers per file, and safe inside a rayon task), which reads from disk as fast as a
map; from page cache a map hashes about 1.5 times as fast.

## Downloads

```rust
use std::path::PathBuf;

use blob_beam::{
    DownloadJob, ExpectedDigest, FetchConfig, Fetcher, ObjectSource, SourceResolver,
    Verification,
};

let fetcher = Fetcher::new(FetchConfig::default(), blob_beam::engine::silent())?;
let source: ObjectSource = "s3://my-bucket/data/x.bin".parse()?;
let job = DownloadJob {
    object: SourceResolver::default().resolve(&source)?,
    dest: PathBuf::from("/data/x.bin"),
    verification: Verification::Digest(ExpectedDigest::Blake3("<64 hex>".parse()?)),
    size: None,
    force: false,
};
let report = fetcher.download(&job).await?;
```

`Fetcher::new` builds its own transport with `TransportConfig::default()`. To set the
connection budget, stall timeout, HTTP/2 or
[host resolution](downloads.md#many-front-ends-the-dns-pool), or to share one budget between
several engines, build a `Transport` and pass it in:

```rust
use std::num::NonZeroUsize;
use std::time::Duration;

use blob_beam::{FetchConfig, Fetcher, Transport, TransportConfig};

let transport = Transport::new(TransportConfig {
    connections: NonZeroUsize::new(64).unwrap(),
    stall_timeout: Duration::from_secs(30),
    ..TransportConfig::default()
})?;
let fetcher = Fetcher::with_transport(transport.clone(), FetchConfig::default(), blob_beam::engine::silent());
```

### Downloads into memory

`Fetcher::download_to_sink` fetches one object into a `RangeSink` instead of a file.
Use it for GPU weight loaders, in-memory Parquet or tar readers, and any other consumer
that should not touch disk or `/dev/shm`. It uses the same probe, version pinning,
parallel ranges, retries, connection budget and integrity checks as `download`. There is
no resume state, so a failed download starts over.

```rust
use std::sync::Arc;

use blob_beam::{BytesSink, SinkJob, SinkVerification};

let job = SinkJob {
    object: resolver.resolve(&"gs://my-bucket/model/shard-00001.safetensors".parse()?)?,
    verification: SinkVerification::Blake3("<64 hex>".parse()?),
    size: None,
};
// refuses a shard over 8 GiB before any byte is fetched
let sink = Arc::new(BytesSink::new(8 << 30));
let report = fetcher.download_to_sink(&job, sink.clone()).await?;
let shard = sink.take(); // one contiguous `Bytes`, joined without a copy
```

A sink sees two calls:

- `prepare(ObjectLen)` runs before the first write, once the length is known. Allocate
  exactly that much, or return an error to refuse the object. `ObjectLen::Unknown` comes
  only from a whole-body stream without a length, whose writes arrive in order. A
  whole-body retry calls `prepare` again and starts over at offset 0.
- `write_at(offset, Bytes)` runs concurrently from up to `FetchConfig::concurrency` range
  workers with the network buffers themselves. Each worker waits for its write before it
  reads more, so a slow sink slows the download instead of filling memory.

A retried range can write the same offsets again with the same bytes, as `pwrite` would.
Treat the bytes as unverified until `download_to_sink` returns `Ok`. By then the BLAKE3
(from each range's subtree hash, computed as the bytes arrive) and a GCS object's
generation and CRC32C have been checked. `SinkVerification` holds `None` or a BLAKE3 only:
a SHA-256 needs the bytes read back in order. `SinkVerification::try_from` converts a
file download's `Verification` and refuses a SHA-256.

A GPU loader can write each buffer into page-locked host memory and copy the shard to
the device once the download returns:

```rust
use std::io;
use std::sync::OnceLock;

use blob_beam::{ObjectLen, RangeSink};
use bytes::Bytes;

// `PinnedHost` stands in for your CUDA binding's page-locked allocation (`cudaHostAlloc`)
struct PinnedSink {
    limit: u64,
    buffer: OnceLock<PinnedHost>,
}

impl RangeSink for PinnedSink {
    async fn prepare(&self, len: ObjectLen) -> io::Result<()> {
        let ObjectLen::Known(len) = len else {
            return Err(io::Error::other("a shard needs a known length"));
        };
        if len > self.limit {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "shard too large"));
        }
        self.buffer.get_or_init(|| PinnedHost::alloc(len as usize));
        Ok(())
    }

    async fn write_at(&self, offset: u64, data: Bytes) -> io::Result<()> {
        let buffer = self.buffer.get().ok_or_else(|| io::Error::other("not prepared"))?;
        // workers write disjoint ranges, apart from a retried range rewriting its own bytes
        buffer.copy_from(offset as usize, &data);
        Ok(())
    }
}

let sink = Arc::new(PinnedSink { limit: 8 << 30, buffer: OnceLock::new() });
fetcher.download_to_sink(&job, sink.clone()).await?;
// only now are the bytes verified; start the host-to-device copy
```

To load many shards, run several `download_to_sink` calls at once on one fetcher, for
example with `futures::future::try_join_all`. Their requests share the transport's
connection budget, as file downloads do.

### Cloud Storage reads

Use `SourceResolver::resolve` for the current generation or `resolve_gcs` with
`GcsSelection::Pinned` for a specific `Generation`. The generation must be a positive
decimal integer that fits in a signed 64-bit value. A `GcsSnapshot` holds the bucket,
literal key, generation, stored size, CRC32C, content encoding and custom metadata.
`Verification::None` still checks GCS integrity. A signed URL passed to
`RemoteObject::plain` stays an HTTP request.

```rust
use blob_beam::bulk::{BulkOptions, run_bulk};
use blob_beam::sync::{PrefixUrl, SyncFilter, list_objects, plan_sync};

let prefix: PrefixUrl = "gs://my-bucket/data/".parse()?;
let filter = SyncFilter::default();
let entries = list_objects(&fetcher, &resolver, &prefix, &filter).await?;
let plan = plan_sync(&resolver, &prefix, entries, &filter)?;
run_bulk(&fetcher, plan, std::path::Path::new("out"), BulkOptions::default()).await?;
```

A shared `Transport` reuses the HTTP pool and request budget. Each credential provider
gets its own GCS client. Clones of that provider share the client across token refreshes.
The client cache releases unused entries when a new provider connects. The cache does
not keep credentials alive after you drop the provider and its requests.
Set `TransportConfig::gcs_transport` to `GcsTransportMode::Http` to require HTTP.
See the [GCS benchmarks](../bench/RESULTS-GCS.md) for the HTTP and gRPC measurements.
The default `Auto` uses HTTP, including on Compute Engine. With `gcs-grpc`,
`Grpc` prefers DirectPath on eligible Linux VMs and can use TLS.
`GrpcDirectPath` requires ALTS for Storage data
and fails when DirectPath is unavailable. `GrpcTls` forces TLS.
Select `GrpcBidi` for TLS with `BidiReadObject` only when the project has access.
All other gRPC modes use `ReadObject`. Set `GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true`
before you build the transport to skip DirectPath discovery.

### Cloud Storage routes

`Transport::gcs_routes()` returns cumulative counters shared by all transport clones.
Take snapshots before and after an isolated transfer. Compare `read_bytes`,
`write_bytes`, `read_rpcs` and `write_rpcs` under `direct_path_alts`, `grpc_tls`
and `http`. These counters include retries and partial transfers. Metadata and
discovery do not count as object data. Use the receipt or download report to
check completion. A DirectPath-only run must show data on ALTS and no data on
the other routes.

`last_route` identifies the most recent data request. `last_direct_peer` identifies
the last DirectPath network family. Both start empty. The snapshot also gives
the negotiated ALTS record protocol, calls with bound credentials, connection
attempts, ADS streams and route lookups. It contains no peer addresses or tokens.

With the `gcs-grpc` feature and a gRPC transport,
`Uploader::gcs_staging_compatible` checks the bucket settings.
Check object permissions separately. `Uploader::compose_gcs` combines one to 32
`GcsSnapshot` values from `list_objects` in slice order. Use sources in the destination
bucket. Each source generation is pinned. The destination receives the supplied metadata
and condition. The operation keeps the sources.

#### Migrating callers

- Replace direct reads of `RemoteObject` fields with `url()`, `auth()` and `coding()`.
  Use `RemoteObject::http` to specify a coding for an HTTP request.
- Parse sync targets as `PrefixUrl`. Use `ListedObject::key()` and `size()` for listing
  results. Keys from a file have no size until a probe succeeds.
- Use `GcsBucketName` and `GcsKey` for `GcsObject`. Use `S3Provider` for an
  `S3ObjectTarget` override and convert it to `Provider` for part planning.
- Read `SourceRecord::source_version()` to distinguish HTTP validators from a GCS generation.

### GCS credentials

`GcsAuth::discover` finds credentials in Google's application default credentials order and
reads only files. The first request that needs a token checks the metadata server. If the
server is initially unreachable or has no service account, `MetadataProbe` returns `None` and checks
again on the first request after 10 seconds. The delay doubles after each miss, up to 5 minutes.
If the service account disappears, the probe uses any valid cached token, then returns to
unsigned requests and the same retry schedule. A late `401` from an earlier request follows
that schedule too. While the account is known, connection failures remain retryable.
`GcsTokenProvider::metadata` requires a token.

```rust
use blob_beam::gcs_auth::GcsAuth;
use blob_beam::{ObjectSource, SourceResolver};

let discovered = GcsAuth::discover(&|name: &str| std::env::var(name).ok())?;
eprintln!("gs:// credentials: {}", discovered.origin);
let resolver = SourceResolver {
    gcs_auth: discovered.auth,
    ..SourceResolver::default()
};
let object = resolver.resolve(&"gs://my-bucket/data/x.bin".parse::<ObjectSource>()?)?;
```

`GcsTokenProvider` is the token source on its own: `token()` returns the cached token or one
refresh shared by concurrent callers. The first request within 5 minutes of expiry triggers
refresh. For tokens that last less than 10 minutes, the threshold is half their lifetime.
If refresh fails, callers can still use an unexpired token that GCS has not refused.
`force_refresh(&refused)` returns a valid replacement from the cache or requests one after
a `401`. If a refresh already in progress returns any token refused by its callers, they share
one replacement attempt. If it fails or all callers cancel, the next `token()` can fetch again,
even if the metadata server still issues the same value. `is_refreshable()` tells a fixed
token from one that refreshes.
Build one from a key file with
`GcsTokenProvider::from_credentials(CredentialsFile::from_path(path)?)?`, or wrap a token with
`GcsTokenProvider::static_token(BearerToken::parse(token)?)`. Pass
`.with_token_endpoint(TokenEndpoint::insecure_http(url)?)` on the credentials to point them at
a local mock token server.

## Uploads

Uploads go through an `Uploader`, which checks a job before anything is sent:

```rust
use blob_beam::source::{Addressing, S3Auth, S3Endpoint};
use blob_beam::upload::{
    ContentDigest, ObjectMetadata, Overwrite, S3ObjectTarget, StateDir, UploadConfig, UploadJob,
    UploadOutcome, UploadSource, UploadTarget, Uploader,
};

// multipart upload journals go here ($XDG_STATE_HOME/blob-beam/uploads, else
// ~/.local/state/blob-beam/uploads)
let config = UploadConfig::new(StateDir::user_default()?);
let uploader = Uploader::with_transport(transport, config, blob_beam::upload::silent());
let prepared = uploader.prepare(UploadJob {
    source: UploadSource::open("/data/x.bin")?,
    target: UploadTarget::s3(S3ObjectTarget::new(
        S3Endpoint::new(None, "us-east-1", Addressing::Auto)?,
        "my-bucket".parse()?,
        "data/x.bin".parse()?,
        S3Auth::Unsigned,
    ), Overwrite::IfAbsent),
    metadata: ObjectMetadata::new(),
    digest: ContentDigest::Report,
})?;
let report = uploader.upload(&prepared).await?;
match report.outcome {
    UploadOutcome::Uploaded { etag, crc64nvme, .. } => {
        println!("{etag} {crc64nvme:?} BLAKE3 {:?}, {} parts resumed", report.blake3, report.parts_resumed)
    }
    UploadOutcome::Skipped { etag, .. } => println!("{etag} already held these bytes"),
    UploadOutcome::GcsUploaded { receipt, .. } | UploadOutcome::GcsSkipped { receipt } =>
        println!("generation {}", receipt.generation()),
    UploadOutcome::Conflict => println!("the key already exists; nothing was written"),
    UploadOutcome::Unknown { reason } => println!("a reply was lost and HEAD could not settle it: {reason}"),
}
```

`Overwrite::IfChecksumDiffers` replaces the object unless it already holds the source's bytes,
in which case nothing is sent and the outcome is `UploadOutcome::Skipped` (see
[Skipping objects already stored](uploads.md#skipping-objects-already-stored)). `Overwrite::Always`, the
usual choice, sends no `HeadObject` before the upload (only resume recovery may send one).

### Migrating upload jobs

For `UploadJob`, `WriterJob` and `GrowingJob`, replace the old `target` and
`overwrite` fields with one `UploadTarget::s3(target, overwrite)` or
`UploadTarget::gcs(target, policy)`. The prepared and reported checksum is
`UploadChecksum`. S3 keeps the JSON spellings `crc64nvme` and `none`.
GCS uses `crc32c`. Handle `UploadMethod::Resumable`, `UploadMethod::Composed`, `UploadMethod::Sharded` and both GCS outcomes
in exhaustive matches. `holds_source()` covers both providers.

```rust
use blob_beam::gcs::GcsBucketTarget;
use blob_beam::gcs_auth::{BearerAuth, GcsAuth};
use blob_beam::upload::{GcsWritePolicy, UploadTarget, WritePrecondition};

let auth = GcsAuth::discover(&|name: &str| std::env::var(name).ok())?.auth;
let GcsAuth::Bearer(source) = auth else { eyre::bail!("credentials required") };
let provider = source.provider().await?.ok_or_else(|| eyre::eyre!("credentials required"))?;
let bucket = GcsBucketTarget::new("my-bucket".parse()?,
    GcsAuth::Bearer(BearerAuth::Provider(provider)));
let target = UploadTarget::gcs(bucket.object("data/x.bin".parse()?),
    GcsWritePolicy::Write(WritePrecondition::IfAbsent));
```

Use `WritePrecondition::IfGenerationMatch(generation)` for a guarded replacement.
For closed files, `GcsWritePolicy::SkipIfChecksumMatches` compares size,
requested metadata and full CRC32C. `ObjectMetadata::set_content_header`
sets GCS content properties. Set `UploadConfig::gcs_sidecars` to a directory
to save local JSON receipts with BLAKE3. A local write failure leaves the verified
receipt in the report and sets `cleanup_pending`. `BulkUploadReport::has_unsettled()`
includes these failures.

`UploadMethod::Multipart` on GCS writes XML parts directly to the destination.
`UploadMethod::Composed` uses the same part layout for one temporary source.
With an explicit gRPC mode, `UploadMethod::Sharded { plan }` describes the
temporary objects. `plan.count()` gives the stream count and `plan.range(i)`
returns a zero-based byte range relative to the input. Set
`UploadConfig::gcs_shard_size` with `PartSize::new` to change the 256 MiB
target. Preparation selects a candidate. Before staging, the uploader checks
the bucket settings and object permissions. The report gives the method used.
`parts_resumed` counts verified shards reused after restart.
`CleanupRef::GcsJournal` identifies pending cleanup separately from the receipt.

A forced gRPC mode returns `gcs::HttpOnlyAdministration` for XML administration.
Use an HTTP transport with the same state directory to list and clean up
inactive XML and shard journals.

Use `uploader.list_gcs_uploads(&bucket, "data/", 100).await?` to scan up to
100 remote listing pages and merge local obligations. `100` limits the remote
scan rather than truncating the response: if page 100 still carries a
continuation marker, the call returns an error (and returns neither partial
pages nor local obligations); narrow the prefix or raise the page limit. Pass
a selected entry to `uploader.abort_gcs_upload(&bucket, &entry, false).await?`.
The final argument controls whether to include journaled work. A return value
of `false` means the uploader kept the entry. A held lock returns an error.

## Inspecting and cleaning up objects

Pass `ObjectTarget::S3(target)` or `ObjectTarget::Gcs(target)` to
`Uploader::head` by reference. It returns `ObjectReply<ObjectInfo>` with
`ObjectInfo::S3(RemoteObjectInfo)` or `ObjectInfo::Gcs(GcsInfo)`.
For GCS, call `delete_object(DeleteTarget::Gcs(&target, generation))` to remove
only that generation. For S3, `Uploader::delete_object` sends a
`DeleteObject`, retrying transient failures (unconditionally, as the AWS SDKs do, so a retry
after a lost reply can delete an object another writer put there meanwhile). `Uploader::list_uploads` and
`Uploader::abort_upload` list and abort open multipart uploads in a bucket, and
`StateDir::journaled_uploads` names the ones a local journal will resume.

`Uploader::list_objects(&bucket, prefix, limit)` returns `GcsSnapshot` values for a
`GcsBucketTarget`. For an `S3BucketTarget` it lists the objects whose keys start with
`prefix` as `s3proto::BucketObject`s (key, size, and the ETag and last-modified time when the
store gives them), following `ListObjectsV2` continuation tokens to the end or until `limit`
objects are in, and asking each page for no more than the limit still needs. The prefix is any
string, so `runs/r1/` lists a directory and `runs/r1/a.bin.part-` lists the keys that continue
it. Pages are retried like other requests; a `403` or `404` fails at once with a `StatusError`
in the report. A page that is cut off, lists a key outside the prefix, or repeats an earlier
continuation token fails the listing instead of ending it early or looping.

```rust,no_run
use std::num::NonZeroUsize;

use blob_beam::upload::{S3BucketTarget, Uploader};

# async fn example(uploader: &Uploader, bucket: &S3BucketTarget) -> eyre::Result<()> {
let parts = uploader
    .list_objects(bucket, "runs/r1/model.bin.part-", NonZeroUsize::new(10_000))
    .await?;
for object in &parts {
    println!("{} {}", object.key, object.size);
}
# Ok(())
# }
```

`Uploader::head` and `Fetcher::fetch_bytes` (a small object read into memory) answer `404` and
`403` as `ObjectReply::Missing` and `ObjectReply::Forbidden`, each with a `StatusError`, and
retry neither. This lets a caller treat `404` as gone, retry a `403`, or, under a
prefix-scoped `s3:ListBucket` grant where S3 answers `403` for a missing key, fall back to
listing the key. `into_found` turns both into errors, and `into_option` turns `404` into
`None`. An error from a status that fails the call carries its `StatusError`, except for
`408`, `429` and `5xx`, which are retried and end as text once retries run out, and redirects,
which can fail before their status is classified:

```rust
use blob_beam::transport::{ObjectReply, StatusError};

match uploader.head(&target).await {
    Ok(ObjectReply::Found(info)) => println!("{info:?}"),
    Ok(ObjectReply::Missing(_)) => println!("no such object"),
    Ok(ObjectReply::Forbidden(_)) => println!("denied, or missing under a prefix-scoped grant"),
    Err(err) => match err.downcast_ref::<StatusError>() {
        Some(status) => println!("HEAD answered {}", status.status()),
        None => println!("HEAD failed: {err:#}"),
    },
}
```

`blob_beam::retry::retry` runs any request built on `Transport::send_write` with the same
backoff as the built-in calls: each attempt returns an `AttemptError` (from
`WriteResponse::into_error`, say), and `408`, `429`, `5xx` and transport failures are retried.
A failed token replacement leaves the original `401` response intact. `token_error` gives
the cause, and `into_error()` allows a retry if that error is transient.

## Upload plans

To upload many objects (including split ranges of large files) through the global scheduler,
build an `UploadPlan`:

```rust
use blob_beam::source::{Addressing, S3Auth, S3Endpoint};
use blob_beam::upload::{
    BulkUploadOptions, ContentDigest, LocalRange, ObjectMetadata, Overwrite, S3ObjectTarget,
    UploadJob, UploadPlan, UploadSource, UploadTarget, WholeFileDigest, WholeFileDigestMode,
};

let endpoint = S3Endpoint::new(None, "us-east-1", Addressing::Auto)?;
let bucket = "my-bucket".parse()?;
let target = |key: &str| -> eyre::Result<S3ObjectTarget> {
    Ok(S3ObjectTarget::new(endpoint.clone(), bucket.clone(), key.parse()?, S3Auth::Unsigned))
};

// split a 40 GiB file into 24 GiB + 16 GiB ranges that upload concurrently and compute both
// per-object and whole-file BLAKE3 in a single read (or use `ContentDigest::metadata("blake3")`
// + `WholeFileDigestMode::metadata("whole-blake3")` to attach them as user metadata via hash-ahead)
let mut plan = UploadPlan::default();
let split = 24u64 << 30;
let file_len = std::fs::metadata("/data/blocks.zst")?.len();
for (i, (offset, len)) in [(0, split), (split, file_len - split)].into_iter().enumerate() {
    plan.jobs.push(UploadJob {
        source: UploadSource::deferred_range("/data/blocks.zst", LocalRange { offset, len })?,
        target: UploadTarget::s3(target(&format!("run/blocks.zst.part-{i:04}"))?, Overwrite::IfAbsent),
        metadata: ObjectMetadata::new(),
        digest: ContentDigest::Report,
    });
}
plan.whole_files.push(WholeFileDigest {
    jobs: vec![0, 1],
    mode: WholeFileDigestMode::Report,
});

let report = uploader.upload_plan(&plan, BulkUploadOptions::default()).await?;
println!(
    "{} objects at {:.1} MB/s, whole-file BLAKE3 {:?}",
    report.objects.len(),
    report.mb_per_sec(),
    report.whole_files[0].blake3
);
```

## Streams and growing files

A stream of unknown length goes through an `UploadWriter`, an `AsyncWrite` sink, and a file
another task is still appending to goes through a `GrowingFile`, alone or inside a plan:

```rust
use blob_beam::upload::{
    GrowingFile, GrowingJob, GrowingLen, StreamDigest, StreamPartSize, UploadPlan, WriterJob,
};
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;

// a stream: the part size is fixed now, from the size hint; finish() commits the object
let mut writer = uploader.writer(WriterJob {
    target: UploadTarget::s3(target("logs/run.zst")?, Overwrite::IfAbsent),
    metadata: ObjectMetadata::new(),
    digest: StreamDigest::Report,
    part_size: StreamPartSize::SizeHint(20 << 30),
})?;
writer.write_all(b"...").await?;
let report = writer.finish().await?;

// a growing file: the producer sends Committed(len) after each flush and Final(len) once
let (progress, follow) = watch::channel(GrowingLen::Committed(0));
let mut plan = UploadPlan::default();
plan.growing.push(GrowingJob {
    source: GrowingFile::open("/data/index.bin", follow)?,
    target: UploadTarget::s3(target("run/index.bin")?, Overwrite::IfAbsent),
    metadata: ObjectMetadata::new(),
    digest: StreamDigest::None,
    expected_len: 40 << 30,
});
// ...the producer appends, then: progress.send_replace(GrowingLen::Final(len));
```

## Modules

| Module | Use |
|---|---|
| `transport` | `Transport` and `TransportConfig`: the HTTP client, its settings and the request budget, shared by every engine on it; `send_write` for `PUT`/`POST`/`DELETE`; `ObjectReply` and `StatusError` |
| `retry` | `retry`, `RetryPolicy`, `AttemptError`, `GaveUp`: the backoff loop every request uses, for callers' own requests |
| `engine` | `Fetcher`, `FetchConfig`, `DownloadJob`, events and reports for one file; `Fetcher::download_to_sink` with `RangeSink`, `ObjectLen`, `SinkJob`, `SinkVerification`, `SinkReport` and `BytesSink` for downloads into memory |
| `upload` | `Uploader`, `UploadTarget`, `UploadJob`/`PreparedUpload`, `UploadPlan`/`BulkUploadOptions`/`BulkUploadReport`/`WholeFileDigest`, `UploadSource` (open or deferred, whole file or range), `UploadConfig` (`UploadBudget`, `PartSize`, `SinglePutMax`, `ChecksumMode`, `StateDir`), `Overwrite`, `ObjectMetadata`/`MetadataName`, `ContentDigest` (`None`/`Report`/`Metadata`), `UploadWriter`/`WriterJob`/`StreamPartSize`/`StreamDigest` (streams of unknown length), `GrowingFile`/`GrowingJob`/`GrowingLen` (files still being written), `Provider`, `UploadOutcome`/`UploadReport`/`UploadEvent`/`UploadCounters`, `walk_tree`, `Uploader::head`/`delete_object`/`list_objects`, `Uploader::list_uploads`/`abort_upload` |
| `source` | `ObjectSource` (`s3://`, `gs://`, `https://`), `S3Endpoint`, `S3Auth`, `SourceResolver`, `Auth`, `BearerToken` |
| `gcs` | `GcsBucketTarget`, `GcsObjectTarget`, `GcsPrefixUrl`, `GcsSelection`, `Generation`, `GcsSnapshot` |
| `gcs_auth` | `GcsAuth::discover` (Google application default credentials), `GcsTokenProvider` (cached, single-flight, refreshed tokens), `CredentialsFile`, `MetadataProbe`/`MetadataServer`, `TokenEndpoint`, `TokenError` |
| `sigv4` | `S3Signer::sign_request` and `load_credentials` (environment, then `~/.aws/credentials`) |
| `s3proto` | S3 multipart types (`UploadId`, `PartNumber`, `ETag`, `VersionId`, `S3Error`) and the `InitiateMultipartUpload`, `CompleteMultipartUpload`, `ListParts`, `ListMultipartUploads` and `ListObjectsV2` (`BucketObject`, `ListObjectsPage`) reply parsers, `S3Timestamp` |
| `checksum` | `Crc32c` for GCS and `Crc64Nvme` for S3. SIMD CRC-64/NVME, `combine` for whole-object checksums from parts, and the `x-amz-checksum-crc64nvme` header form |
| `cloudfront` | `CloudFrontSigner` for custom-policy signed queries |
| `bulk` | `run_bulk`: many files under one connection budget, then part joins |
| `manifest` | `Manifest::load` / `Manifest::plan`: a JSON file list into a `BulkPlan` |
| `sync` | `list_objects` (S3 or GCS) or `read_keys_file`, then `plan_sync` |
| `stage` | `pull_stage`: a sealed `BLAKE3SUMS` + `ASSEMBLE` staging run through CloudFront |
| `cli` | `run`, `run_as`, `run_from` and `Cli` (feature `cli`) |

## Wrapper binaries

A wrapper binary that ships the same CLI under its own name is three lines:

```rust
fn main() -> blob_beam::cli::Result<()> {
    blob_beam::cli::run_as("my-fetch")
}
```

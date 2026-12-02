# blob-beam

Resumable, parallel blob downloads and checksummed S3 uploads, as a Rust library and the
`blob-beam` CLI. Downloads come from:

- AWS S3 (`s3://`)
- S3-compatible stores: Cloudflare R2, Backblaze B2, MinIO, Wasabi, Tigris and GCS S3 interop
- CloudFront signed URLs, including sealed BLAKE3 staging runs
- GCS (`gs://`)
- Plain or presigned HTTPS

Uploads (`put`, `put-tree`) send one local file, a byte range of one, or a whole directory
tree to S3 or S3-compatible objects under one global scheduler, with CRC-64/NVME checked end
to end on AWS and conditional writes (`--if-absent`, `--if-match`). Interrupted multipart
uploads resume on the next run, `--skip-existing checksum` skips objects the store already
holds (same size and full-object CRC-64/NVME), `--blake3` reports each object's BLAKE3 from the
upload's own reads, and library plans support concurrent split ranges with whole-file BLAKE3 and bounded
hash-ahead metadata digests.

It has no AWS SDK: SigV4 and CloudFront RSA signing are pure Rust (`ring`, `sha2`). It runs on
Unix (Linux and macOS).

## Install

```sh
cargo install blob-beam                     # the blob-beam binary
cargo install blob-beam --features http2    # only if you need --http2
```

| Feature | Default | What it adds |
|---|---|---|
| `cli` | on | `blob_beam::cli` and the `blob-beam` binary (clap, color-eyre) |
| `http2` | off | `--http2` / `TransportConfig::http2`, through reqwest's `http2` |

`http2` is opt-in because turning on reqwest's `http2` unifies into every crate of a downstream
workspace, whose HTTPS clients would then negotiate h2 through ALPN.

## Library

```toml
[dependencies]
blob-beam = { version = "0.4", default-features = false }
```

`default-features = false` leaves out clap and color-eyre.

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
connection budget, stall timeout or HTTP/2, or to share one budget between several engines,
build a `Transport` and pass it in:

```rust
use std::num::NonZeroUsize;
use std::time::Duration;

use blob_beam::{FetchConfig, Fetcher, Transport, TransportConfig};

let transport = Transport::new(TransportConfig {
    connections: NonZeroUsize::new(64).unwrap(),
    stall_timeout: Duration::from_secs(30),
    http2: false,
})?;
let fetcher = Fetcher::with_transport(transport.clone(), FetchConfig::default(), blob_beam::engine::silent());
```

Uploads go through an `Uploader`, which checks a job before anything is sent:

```rust
use blob_beam::source::{Addressing, S3Auth, S3Endpoint};
use blob_beam::upload::{
    ContentDigest, ObjectMetadata, Overwrite, S3ObjectTarget, StateDir, UploadConfig, UploadJob,
    UploadOutcome, UploadSource, Uploader,
};

// multipart upload journals go here ($XDG_STATE_HOME/blob-beam/uploads, else
// ~/.local/state/blob-beam/uploads)
let config = UploadConfig::new(StateDir::user_default()?);
let uploader = Uploader::with_transport(transport, config, blob_beam::upload::silent());
let prepared = uploader.prepare(UploadJob {
    source: UploadSource::open("/data/x.bin")?,
    target: S3ObjectTarget::new(
        S3Endpoint::new(None, "us-east-1", Addressing::Auto)?,
        "my-bucket".parse()?,
        "data/x.bin".parse()?,
        S3Auth::Unsigned,
    ),
    metadata: ObjectMetadata::new(),
    overwrite: Overwrite::IfAbsent,
    digest: ContentDigest::Report,
})?;
let report = uploader.upload(&prepared).await?;
match report.outcome {
    UploadOutcome::Uploaded { etag, crc64nvme, .. } => {
        println!("{etag} {crc64nvme:?} BLAKE3 {:?}, {} parts resumed", report.blake3, report.parts_resumed)
    }
    UploadOutcome::Skipped { etag, .. } => println!("{etag} already held these bytes"),
    UploadOutcome::Conflict => println!("the key already exists; nothing was written"),
    UploadOutcome::Unknown { reason } => println!("a reply was lost and HEAD could not settle it: {reason}"),
}
```

`Overwrite::IfChecksumDiffers` replaces the object unless it already holds the source's bytes,
in which case nothing is sent and the outcome is `UploadOutcome::Skipped` (see
[Skipping objects already stored](#skipping-objects-already-stored)). `Overwrite::Always`, the
usual choice, sends no `HeadObject` before the upload (only resume recovery may send one).

`Uploader::head(&target)` returns what the store holds (size, ETag, CRC64NVME and its checksum
type, version ID, user metadata) as an `ObjectReply`. `Uploader::delete_object` sends a
`DeleteObject`, retrying transient failures (unconditionally, as the AWS SDKs do, so a retry
after a lost reply can delete an object another writer put there meanwhile). `Uploader::list_uploads` and
`Uploader::abort_upload` list and abort open multipart uploads in a bucket, and
`StateDir::journaled_uploads` names the ones a local journal will resume.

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
    Ok(ObjectReply::Found(info)) => println!("{} bytes", info.size),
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

To upload many objects (including split ranges of large files) through the global scheduler,
build an `UploadPlan`:

```rust
use blob_beam::source::{Addressing, S3Auth, S3Endpoint};
use blob_beam::upload::{
    BulkUploadOptions, ContentDigest, LocalRange, ObjectMetadata, Overwrite, S3ObjectTarget,
    UploadJob, UploadPlan, UploadSource, WholeFileDigest, WholeFileDigestMode,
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
        target: target(&format!("run/blocks.zst.part-{i:04}"))?,
        metadata: ObjectMetadata::new(),
        overwrite: Overwrite::IfAbsent,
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
    target: target("logs/run.zst")?,
    metadata: ObjectMetadata::new(),
    overwrite: Overwrite::IfAbsent,
    digest: StreamDigest::Report,
    part_size: StreamPartSize::SizeHint(20 << 30),
})?;
writer.write_all(b"...").await?;
let report = writer.finish().await?;

// a growing file: the producer sends Committed(len) after each flush and Final(len) once
let (progress, follow) = watch::channel(GrowingLen::Committed(0));
let mut plan = UploadPlan::default();
plan.growing.push(GrowingJob {
    source: GrowingFile::open("/data/index.zblk", follow)?,
    target: target("run/index.zblk")?,
    metadata: ObjectMetadata::new(),
    overwrite: Overwrite::IfAbsent,
    digest: StreamDigest::None,
    expected_len: 40 << 30,
});
// ...the producer appends, then: progress.send_replace(GrowingLen::Final(len));
```

| Module | Use |
|---|---|
| `transport` | `Transport` and `TransportConfig`: the HTTP client, its settings and the request budget, shared by every engine on it; `send_write` for `PUT`/`POST`/`DELETE`; `ObjectReply` and `StatusError` |
| `retry` | `retry`, `RetryPolicy`, `AttemptError`, `GaveUp`: the backoff loop every request uses, for callers' own requests |
| `engine` | `Fetcher`, `FetchConfig`, `DownloadJob`, events and reports for one file |
| `upload` | `Uploader`, `UploadJob`/`PreparedUpload`, `UploadPlan`/`BulkUploadOptions`/`BulkUploadReport`/`WholeFileDigest`, `UploadSource` (open or deferred, whole file or range), `UploadConfig` (`UploadBudget`, `PartSize`, `SinglePutMax`, `ChecksumMode`, `StateDir`), `Overwrite`, `ObjectMetadata`/`MetadataName`, `ContentDigest` (`None`/`Report`/`Metadata`), `UploadWriter`/`WriterJob`/`StreamPartSize`/`StreamDigest` (streams of unknown length), `GrowingFile`/`GrowingJob`/`GrowingLen` (files still being written), `Provider`, `UploadOutcome`/`UploadReport`/`UploadEvent`/`UploadCounters`, `walk_tree`, `Uploader::head`/`delete_object`, `Uploader::list_uploads`/`abort_upload` |
| `source` | `ObjectSource` (`s3://`, `gs://`, `https://`), `S3Endpoint`, `S3Auth`, `SourceResolver` |
| `sigv4` | `S3Signer::sign_request` and `load_credentials` (environment, then `~/.aws/credentials`) |
| `s3proto` | S3 multipart types (`UploadId`, `PartNumber`, `ETag`, `VersionId`, `S3Error`) and the `InitiateMultipartUpload`, `CompleteMultipartUpload`, `ListParts` and `ListMultipartUploads` reply parsers, `S3Timestamp` |
| `checksum` | `Crc64Nvme`: SIMD CRC-64/NVME, `combine` for whole-object checksums from parts, and the `x-amz-checksum-crc64nvme` header form |
| `cloudfront` | `CloudFrontSigner` for custom-policy signed queries |
| `bulk` | `run_bulk`: many files under one connection budget, then part joins |
| `manifest` | `Manifest::load` / `Manifest::plan`: a JSON file list into a `BulkPlan` |
| `sync` | `list_objects` (ListObjectsV2) or `read_keys_file`, then `plan_sync` |
| `stage` | `pull_stage`: a sealed `BLAKE3SUMS` + `ASSEMBLE` staging run through CloudFront |
| `cli` | `run`, `run_as`, `run_from` and `Cli` (feature `cli`) |

A wrapper binary that ships the same CLI under its own name is three lines:

```rust
fn main() -> blob_beam::cli::Result<()> {
    blob_beam::cli::run_as("my-fetch")
}
```

## How a download runs

1. **Probe.** `HEAD` first. If `HEAD` answers `403`, `405` or `501` (a presigned `GetObject`
   URL does not cover `HEAD`), it sends `GET Range: bytes=0-0` instead:
   - `206` gives the size.
   - `416 bytes */0` is an empty file.
   - `200` means the server ignores ranges, and that same body is streamed straight to the part
     file.
2. **Lock.** `<dest>.blob-beam.part` is opened without following a symlink and locked with a
   non-blocking exclusive `flock` before the resume state is read or the file resized. A second
   download of the same destination, in this process or another, fails at once with "locked".
   The lock lasts until the file is renamed into place or the download gives up, and any write
   still in flight lands first. It is then released explicitly, so a child process the program
   started meanwhile never keeps it.
3. **Plan.** Ranges are used only when bytes from separate requests can be checked against each
   other: the server accepts ranges, and there is a strong `ETag` (sent as `If-Match`) or a
   digest. Without both, the file comes from one whole-body `GET` that starts over from byte 0
   on any failure, and is never resumed across runs. Otherwise, files at or below
   `--min-parallel-size` (4 MiB) are one range. Larger files are `--chunk-size` ranges (16 MiB,
   rounded down to a power of two). A file smaller than `concurrency × chunk` uses smaller
   chunks (`max(2 MiB, size / concurrency)`, again a power of two) so it still parallelizes.
   Power-of-two chunks are whole subtrees of the file's BLAKE3 tree (see step 5).
4. **Fetch.** `--concurrency` workers (16) pull chunks from a shared queue, each over its own
   HTTP/1.1 connection; `--http2` turns that off.
   - Every request holds a permit from the global `--connections` budget, which defaults to
     `max(concurrency, 32)` and is shared across all files.
   - Every range response must be a `206` with the exact `Content-Range` and byte count. It
     must also keep the probe's `ETag`, which is sent as `If-Match` when strong. A `412` or a
     changed `ETag` fails the download, so bytes of two versions are never mixed.
   - Transient failures are retried with exponential backoff and jitter, up to
     `--max-retries` (8) without progress: `408`, `429`, `5xx`, resets, short bodies, and
     reads stalled past `--stall-timeout` (45 s). `Retry-After` is honored up to 30 s.
   - A retry resumes mid-chunk, after the last byte received. If every byte of a chunk arrived
     but the body still failed, the whole chunk is fetched again.
   - There is no whole-request timeout, and decompression is off, so lengths are exact.
5. **Write.** Bytes are coalesced into 2 MiB buffers (`FetchConfig::write_buffer`) and written with
   `pwrite` on the blocking pool. The buffers come from one page-aligned pool of about
   `connections × 3 × 2 MiB` and are not zeroed before use. A buffer is taken while its
   connection fills it and returned once its write lands, so a write still in flight can keep
   a buffer after its request has given its connection back; the pool's size bounds memory
   either way, however many files run.
   - `--write-mode direct` (the default) writes ranged downloads around the page cache: a
     second descriptor opened with `O_DIRECT` on Linux (through `/proc/self/fd`, so it is the
     locked file), `F_NOCACHE` on macOS. Many workers writing one large file through the page
     cache contend on that file's mapping lock and fill memory with pages that are only dropped
     again. A buffer is written direct up to the last multiple of the file system's alignment
     (`statx` `STATX_DIOALIGN`); the rest waits for the chunk's next bytes, and the file's
     unaligned last block is written through the cache. A direct write the file system refuses
     (`EINVAL`) is written through the cache instead.
   - A download writes through the page cache when its file system reports no direct-I/O
     alignment (tmpfs, most network and FUSE file systems, Linux before 6.1), when its chunks
     are off that alignment, when it streams one response, when `--write-mode buffered` asks
     for it, and when it must read the file back to check it (step 7). `--json` reports the
     mode used as `write_mode`.
   - With `--blake3`, each chunk is hashed as it is written, in order, as one subtree of the
     file's BLAKE3 tree (BLAKE3's `hazmat` API), on the same blocking task that writes it.
6. **Checkpoint.** About once a second the engine `fsync`s the part file, then atomically
   rewrites `<dest>.blob-beam.state.json`. The state records:
   - the redacted source, for people reading the file
   - a fingerprint of the source: the BLAKE3 of scheme, host, port, path and the sorted query
     parameters, leaving out per-signing ones (`Policy`, `Signature`, `Key-Pair-Id`,
     `Hash-Algorithm`, `Expires`, `AWSAccessKeyId`, `GoogleAccessId`, `sig`, `token`,
     `X-Amz-*`, `X-Goog-*`, in any case)
   - size and chunk size
   - `ETag` and `Last-Modified`
   - completed chunks, as runs of indices
   - with `--blake3`, each completed chunk's subtree hash

   A joined file (see [Many files](#many-files)) records each of its sources this way. State
   files from blob-beam 0.2 (version 2) still resume; they hold no chunk hashes.

   A later run resumes only unfinished chunks when the fingerprint, size and
   `ETag`/`Last-Modified` all still match, so a re-signed URL resumes but `?id=2` never
   continues a download of `?id=1`. Otherwise it starts over and says why.
7. **Finish.** If a digest was given, the file is checked:
   - `--blake3` merges the chunk hashes into the root hash, so a fresh ranged download whose
     chunks are subtrees of the file's tree does not read its file back. A resumed download
     does not trust the hashes in its state: before
     fetching anything it reads every finished chunk of `<dest>.blob-beam.part` back from
     disk (a thread per core) and hashes it again. A chunk whose bytes no longer match its
     saved hash is fetched again; with no saved hash to compare (a version 2 state), the
     chunk's hash from disk goes into the root hash, so a changed byte fails the check below.
     When the chunks are not all subtrees of the file's tree (a joined file with a part that
     is not a whole number of chunks, other than the last), or the file came in one response,
     the part file is mmapped and hashed on every core instead. Bytes are checked as they
     arrive and when a resume starts; the part file is locked against other blob-beam runs,
     but a different process writing into it during a download is not detected.
   - `--sha256` is read sequentially in 4 MiB blocks.

   On a mismatch the part file and its state are deleted, and the destination is never
   created. Otherwise the part file is renamed onto the destination and the state is deleted.
8. **Page cache.** On Linux, with `--drop-page-cache` (default `true`),
   `posix_fadvise(DONTNEED)` drops the whole file once, after reading it back or after the
   final sync, so a large pull does not evict hot indexes. A direct write leaves nothing to
   drop but its unaligned last block.

An existing destination is skipped when it matches its digest. Without a digest (`get` without
`--sha256`/`--blake3`, `manifest` entries without one, every `sync` file, and `--no-verify`),
it is skipped when it exists with the expected or remote size, since there is no per-file
completion record beside it that would keep the output directory from being clean. `--force`
downloads it again.

### Many files

`run_bulk` (used by `pull-stage`, `manifest` and `sync`) downloads a plan under the one
connection budget in two lanes:

- **Small files** (known to be at most `--min-parallel-size`) download `--small-streams` (64)
  at a time, each with a single `GET` and no `HEAD`. Files whose size is not known are probed
  first, at the same concurrency, and then join the lane their size picks. An existing
  destination is checked in the lane its size picks, so a check that fails downloads it under
  that lane's limits.
- **Large files** download `--file-concurrency` at a time, largest first, so the biggest file
  does not start last and set the run's tail. A file probed for its size joins the queue when
  its probe returns, and each free slot takes the largest file queued by then. While small files remain, the large lane holds
  at most `connections - min(small_streams, connections / 4)` requests, so small files always
  have connections; it gets them back once the small lane is done.
- **Joins.** A file split into parts (an `ASSEMBLE` line, a manifest `assemble` entry) is
  downloaded straight into `<base>.blob-beam.part` at each part's offset, as one download of
  several sources with one resume state, so the parts never touch the disk and nothing is
  copied. A BLAKE3 is checked from the chunk hashes when every part but the last is a whole
  number of chunks, and by reading the joined file back once otherwise (or for a SHA-256). Only the joined file's digest is checked then, since
  no part is ever a file of its own. The parts are downloaded as files and copied in instead
  when `--keep-parts` is set, when a part belongs to more than one join or is listed twice,
  when the join has no digest but a part does (so that part is checked), or when a part or
  its `.blob-beam.part` is already on disk. Those copies run four joins at a time, each on up
  to 8 threads using `copy_file_range` (a reflink on XFS and Btrfs), and the joined file is
  hashed once after. A copied join also removes the `.blob-beam.part` and state an
  interrupted in-place join of the same file left behind.

The working files beside a destination are `<dest>.blob-beam.part`,
`<dest>.blob-beam.state.json` (with its `.tmp`), and `<dest>.blob-beam.partial` for joins
and `BLAKE3SUMS`. The long suffixes mean an object really named `data.part` downloads next to
`data` without a clash.

Every URL in errors, events, progress lines, JSON output and the state file is a
`RedactedUrl`, `scheme://host[:port]/path?<redacted>`, so signatures and tokens never reach
logs. The URL sent on the wire is the original, byte for byte. A URL whose query would be
re-encoded is refused rather than sent with a broken signature.

Redirects are followed by hand, up to 10:

- A hop to another origin gets no `Authorization`, `x-amz-date`, `x-amz-security-token` or
  `x-amz-content-sha256` header.
- A redirect from `https` to `http` is refused.
- When the original request carried credentials (a signed query or auth headers), a redirect
  to another origin whose URL carries signature parameters (`Signature`, `X-Amz-Signature`,
  `Policy`, `X-Goog-Signature`, `AWSAccessKeyId`) is refused, so a still-valid signature is
  never handed to a third party.

S3 and GCS error bodies contribute only their `<Code>`, and only when it is
`[A-Za-z0-9._-]`. `<Message>` is shown only when it cannot be quoting a URL, query or signature
(no `://`, `?`, `Signature=`, `X-Amz-` or `X-Goog-`). The CLI takes source URLs and signed
queries as plain strings and parses them itself, so a malformed one is never echoed back.

## Write requests

`Transport::send_write` sends one `PUT`, `POST` or `DELETE` under a permit from the shared
request budget. It is the building block for S3 uploads, and it differs from the download path:

- It never follows a redirect. Any `3xx` is a fatal error naming the redacted URL.
- The body is one `Bytes` buffer, sent with its exact `Content-Length` in 64 KiB slices of that
  buffer (no copies). `WriteBody::unsigned` sends it as `UNSIGNED-PAYLOAD`; `WriteBody::sha256`
  puts its SHA-256 in the signature, for buckets that require signed payloads.
- The attempt fails as transient when no slice is taken for `--stall-timeout`, or when no
  response headers arrive within `--stall-timeout` of the last slice.
- The progress callback counts bytes handed to the connection. That is bytes sent, not bytes
  the server accepted.
- SigV4 signs `host`, every `x-amz-*` header (metadata, checksums, checksum type) and
  `If-Match`/`If-None-Match`. Downloads sign only `host` and their `x-amz-*` headers.
- A `2xx` that arrives before the whole body was sent is a fatal error, never a success. When
  the call returns, any unsent body is cut off and its connection closed, so a write never
  runs on outside its budget permit.
- `Host` always comes from the URL; a `Host` header is refused, since it would not match the
  signature.
- Any other status comes back as a `WriteResponse`, even when an error status's body stalls
  (the body is then empty). `s3_error()` parses the S3 error code and request ID, and
  `into_error()` classifies it as downloads do: `408`, `429` and `5xx` are transient, honoring
  `Retry-After`. Its message carries only the code and request ID, because an S3 `Message` can
  quote the query (an upload ID) that the redacted URL hides.

`s3proto` parses the replies into typed values. A `CompleteMultipartUpload` that answers
`200 OK` and then an `<Error>` document (after whitespace) parses as an error, and
`InternalError`, `SlowDown`, `ServiceUnavailable` and `RequestTimeout` count as transient.

## How an upload runs

1. **Prepare.** `Uploader::prepare` refuses a job that cannot run before sending anything:
   - `--if-absent`/`--if-match` on a provider whose conditional writes are not known to work.
     AWS, R2 and MinIO are known; any other endpoint is `other` until it is tested (`--provider`
     overrides the guess from the host).
   - A part size outside 5 MiB to 5 GiB, a memory budget smaller than one part, or an object
     that needs parts larger than the memory budget to stay within 10,000 parts.
   - An object or part larger than the provider stores: R2 takes objects up to 5 TiB less
     5 GiB and requests (a `PutObject` or one part) up to 5 GiB less 5 MiB; the others take
     5 GiB requests and 10,000 parts.

   A file up to `--single-put-max` (64 MiB) that fits the memory budget goes as one
   `PutObject`. Anything else is a multipart upload of `--part-size` parts (64 MiB, grown to
   the next whole MiB when 10,000 would not cover the file), all the same size but the last.
   With `--blake3` the part size is rounded up to a power of two (doubled again while 10,000
   parts would not cover the file), so each part is one subtree of the object's BLAKE3 tree.

   With `--skip-existing checksum` (`Overwrite::IfChecksumDiffers`) the upload may stop before
   sending anything; see [Skipping objects already stored](#skipping-objects-already-stored).
2. **Read.** The file is opened once, and every part is read with `pread` from that descriptor,
   so a path renamed or replaced mid-upload cannot mix two files. Multipart parts skip the page
   cache: on Linux the descriptor is reopened with `O_DIRECT` (through `/proc/self/fd`, so it is
   the same file) and each part is read into a buffer aligned to the filesystem's direct-I/O
   alignment (`statx` `STATX_DIOALIGN`); a last part that does not end on that alignment is read
   as the aligned length and trimmed. On macOS the descriptor is opened with `F_NOCACHE`. A
   filesystem that refuses direct I/O (tmpfs, or a kernel without `STATX_DIOALIGN`), a range
   whose offset or part size is off the alignment, a single `PutObject`, and an object already
   hashed ahead for its metadata digest all read through the page cache instead (the last so the
   upload reads the pages the hash just filled rather than the disk a second time). The report's
   `read_mode` says which one an upload used, and a file that cannot be reopened for direct
   reads falls back to buffered ones. The file's device, inode, size, `mtime` and `ctime` are
   recorded at open and checked again when the upload starts and before the `PutObject` or
   `CompleteMultipartUpload`; any difference fails the upload and nothing is committed. A write
   that changes none of them (such as one through a shared memory map whose pages were already
   dirty) goes unseen, so the file must not change until the upload ends.
3. **Buffers.** Part buffers come from one pool of `--memory` bytes (4 GiB), reused across parts
   and uploads. A buffer goes back to the pool only when the last reference to its bytes drops,
   so a body still owned by a connection is never overwritten. Buffers are page-aligned, take
   and are charged whole 4 KiB pages, and are never zeroed before a read fills them, so a fresh
   buffer is first touched by the thread that reads into it. Each part is read and checksummed
   on the blocking pool before it waits for a request slot, so disk reads never hold a
   connection and reading one part overlaps sending others. Parts of one object run
   concurrently: up to `min(connections, memory / part size)` sending and, memory allowing,
   as many again read ahead.
4. **Send.** Each part, or the single `PutObject`, carries its CRC-64/NVME as
   `x-amz-checksum-crc64nvme` (`--checksum crc64nvme`, the default on AWS; `none` elsewhere
   until tested). The multipart upload is created with `x-amz-checksum-algorithm: CRC64NVME` and
   `x-amz-checksum-type: FULL_OBJECT`, and completed with the whole-object CRC, combined from the
   part CRCs without reading the file again, so the store checks the assembled object end to
   end. Bodies go as `UNSIGNED-PAYLOAD`; `--signed-payload` signs each body's SHA-256 instead
   (hashed with its CRC on the blocking pool) for buckets whose policy requires it. Every new object carries `x-amz-meta-blob-beam-write: <uuid>`, a marker unique to this
   write. Retries, backoff, `Retry-After` and stall detection are those of downloads; a part's
   retry count restarts only once the part is acknowledged. With `--drop-page-cache`, an upload
   read through the page cache drops its range once, when the upload ends.
5. **Complete.** The `CompleteMultipartUpload` reply is parsed as XML; a `200 OK` whose body is
   an `<Error>` is retried when transient (`InternalError`, `SlowDown`). Then:
   - `InvalidPart`: one `ListParts` pass, which resends every part whose size, ETag or CRC does
     not match what was acknowledged, then completes again.
   - `409 ConditionalRequestConflict`: the upload is aborted and started over with a new upload
     ID, up to 3 times, unless a `HeadObject` shows the condition already fails (a HEAD that
     is denied leaves it to the condition on the next Complete).
   - `412`, or `404` for `--if-match` on a missing key: the outcome is `conflict`, and the
     upload is aborted.
6. **Ambiguous replies.** A retry can meet its own earlier attempt: a lost Complete reply turns
   the retry into `NoSuchUpload`, and a lost conditional `PutObject` reply turns it into `412`.
   Then `HeadObject` with `x-amz-checksum-mode: ENABLED` decides: the object counts as uploaded
   only if it carries this write's marker, the source size and (with checksums) the
   `FULL_OBJECT` CRC. Otherwise the outcome is `unknown`, never a success. The same check runs
   when every attempt of a `PutObject` or Complete failed without a definite reply, since one
   of them may have landed.
7. **Failure.** A fatal error stops every part from starting another attempt, waits for the
   attempts already on the wire (S3 may still store a part in progress during an abort), then
   aborts the multipart upload. If the abort itself fails, the error says so and `blob-beam put` prints the upload ID (the one place
   it is shown; it is a capability and appears in no URL, event or other error).

### Resume

Every multipart upload keeps a journal under `--state-dir` (default
`$XDG_STATE_HOME/blob-beam/uploads/`, else `~/.local/state/blob-beam/uploads/`; never inside
the source tree). There is one file per upload, named by the BLAKE3 of the endpoint, bucket,
key, the source's canonical path and its byte range (or "whole file", so a file that changed
length still finds its old upload), and readable only by its owner.

- **Lock.** A `.lock` file beside the journal is locked for the whole run, so a second
  `put` of the same file to the same key fails at once with "locked by another blob-beam
  upload". It is released explicitly when the run ends, so a child process the program
  started meanwhile never keeps it.
- **What it binds.** The journal records the destination, the source's identity (device,
  inode, size, `mtime`, `ctime`) and range, the part layout, the checksum mode, payload
  signing, `--blake3`, a hash of the user metadata, the overwrite condition, the write marker,
  the upload ID and each acknowledged part (number, size, ETag, CRC and, with `--blake3`, its
  subtree hash).
- **When it is written.** Durably (temp file, `fsync`, rename, directory `fsync`) before
  each `CreateMultipartUpload` attempt is sent, with the upload ID before any part is sent,
  and before `CompleteMultipartUpload` is sent. Acknowledged parts are batched about once a second, plus
  once more on the way out.
- **When it goes away.** Once the outcome is settled (`uploaded`, `conflict` or `unknown`), or
  once the run aborted its own upload. A run that stops any other way (killed, network down,
  disk error) keeps it, and so does an `unknown` that came from a failed `HeadObject`, so
  the next `put` checks again instead of uploading a second copy.

The next `put` of the same file to the same key picks it up:

- **Something changed** (the file, the metadata, the part size, the checksum mode, ...): the
  old upload is aborted (a failed abort is reported and left to the lifecycle rule) and a new
  one starts.
- **Parts were being sent**: `ListParts` (every page) shows which parts are stored. A part
  counts as done only when its size, its exact ETag and (with checksums) its CRC match the
  journal; every other part is sent again. If the upload no longer exists, `HeadObject` with
  this write's marker decides between "already uploaded" and a new upload.
- **Complete may have been sent**: `HeadObject` in checksum mode first. The marker, size and
  whole-object CRC prove the object is this write, and nothing is sent again. Otherwise
  `CompleteMultipartUpload` is retried on the same upload ID; if the upload is gone and the
  object is not this write, the outcome is `unknown`. Nothing is uploaded again blindly.
- **A Create reply was lost**: a Create whose reply never came may still have created an
  upload that nobody knows the ID of. When a Create needed a retry, or a journal shows Create
  attempts whose reply was never saved, the run lists this exact key's uploads
  (`ListMultipartUploads`) and aborts every other upload initiated between the first and the
  last of those attempts (give or take 60 s for clock skew). A stream or growing file keeps no
  journal, so it does the same at once when its Create fails or is stopped after an attempt
  that got no definite refusal. Only a concurrent writer of the same key inside that window
  could lose an upload to this.

Single `PutObject` uploads keep no journal; a killed one is simply sent again.

With `--skip-existing checksum`, a run whose object turns out to be stored already aborts the
upload its journal held (and any a lost Create reply may have left) and removes the journal; if
that abort fails, the journal stays so the next run tries again.

Add an `AbortIncompleteMultipartUpload` lifecycle rule to the bucket anyway (for example,
7 days): it removes uploads whose journal was deleted or whose machine is gone.

### How a bulk upload runs

`Uploader::upload_plan` (and `blob-beam put-tree`) runs every object through **one global
scheduler** (single-object `Uploader::upload` uses the same part queue and worker machinery):

1. **Prepare up front.** `Uploader::prepare_plan` validates every job, refuses colliding
   targets, and checks every `WholeFileDigest` group (contiguous ranges from 0 to EOF on the
   same file, power-of-two part sizes and aligned range offsets for `Report` mode, and user
   metadata room for `Metadata` mode) before a single byte is sent.
2. **Large lane (multipart).** Multipart objects enter in largest-first (LPT) order so huge
   files start first and never become a late tail. At most `max_open_uploads` (default 16)
   multipart sessions are open at once, and split ranges of one file run concurrently. All open
   sessions submit their parts into one shared part queue; the worker pool always pops from the
   **oldest open session** first, so sessions finish and release their slots early while
   keeping every connection busy.
3. **Small lane (single PUT).** Objects at or below `--single-put-max` run on an independent
   queue of up to `small_streams` (default 64) concurrent `PutObject` requests, so thousands of
   small files never wait behind large parts and large parts never wait behind small files.
4. **Shared budget and buffer reservation.** Both lanes share the one `Transport` connection
   budget and the one `BufferPool`, and disk reads never hold a request permit. When a plan has
   both lanes and memory fits at least one largest part plus one largest single PUT, the large
   lane stays capped so the small lane always keeps reserved buffer headroom (at least its
   largest single PUT, up to the sum of its top `small_streams` PUTs capped at 25% of memory);
   that reserve returns to the large lane once the small lane finishes. Connections are split
   the same way: while a `PutObject` is in flight or queued, large parts may hold at most
   `connections - min(small_streams, connections / 4)` requests, so the small lane always has
   its share of connections (none is reserved below 4 connections); once the small lane is idle
   the large lane may use all of them again. Every resource acquisition follows the strict
   acyclic order
   `hash_budget → large_cap → BufferPool → disk I/O → large_requests → Transport`, excluding
   deadlock: changing the large lane's request limit acquires nothing, and requests that are
   not large parts (creates, completes, aborts, `PutObject`) never wait on it.
5. **Hash-ahead for metadata digests.** Objects with `ContentDigest::Metadata { key }` or
   groups with `WholeFileDigestMode::Metadata { key }` are hashed ahead of the upload queue,
   one unit at a time (large units largest first, then small ones), bounded by
   `hash_ahead_bytes` (default 4 GiB) so the upload read is likely a page-cache hit:
   - Each range is cut into 4 MiB chunks hashed as BLAKE3 subtrees and merged, with 32
     reader threads each doing its own positional read into its own buffer (at most 128 MiB)
     and rayon hashing each chunk on every core. A split range at a multiple of 4 MiB shares
     the whole file's reads, so a group is read from disk once. There is no mmap, so a file
     truncated mid-hash is an error, not a `SIGBUS`.
   - The next unit, whatever its size, starts hashing once the hashed bytes still waiting to
     upload are at most `hash_ahead_bytes`, so hashing a file larger than the budget overlaps
     the upload of the one before. The waiting bytes never exceed the budget plus one unit,
     nothing waiting always admits the next unit, and since admission ignores size, no unit
     waits for budget another could take. Acknowledged parts release their share as they land.
   - The large lane holds open slots back for larger multipart jobs still being hashed, but
     not while the hash stage waits for budget, which only the ready jobs can release.
6. **Whole-file BLAKE3 (single pass).** For a `WholeFileDigestMode::Report` group of split
   ranges, each part buffer is also hashed at its file-relative offset (reusing the
   object-relative hash on range 0 when both trees have >1 part) with zero extra disk reads,
   and `BulkUploadReport::whole_files` returns the whole-file BLAKE3.
7. **Failure and resume.** The first fatal error stops scheduling new work (including
   hash-ahead, new sessions, new parts and new retries), lets in-flight requests drain, aborts
   the failing upload itself, and returns that error. Every other multipart session interrupted
   in progress flushes its acknowledged parts and **keeps its journal on disk** so rerunning
   resumes them. `Conflict` and `Unknown` outcomes are recorded per object in
   `BulkUploadReport::objects` without aborting the rest of the plan.
8. **Activity telemetry.** `Uploader::counters()` reports instantaneous `active_parts`,
   `active_puts`, `bytes_sent` and `bytes_confirmed` cheaply via atomics; setting
   `BulkUploadOptions::progress_interval` also emits periodic `UploadEvent::Progress` events,
   and `BulkUploadReport` records `peak_active_parts` and `peak_active_puts`.

### Skipping objects already stored

`--skip-existing checksum` on `put` and `put-tree` (`Overwrite::IfChecksumDiffers` in the
library) re-runs an upload without sending bytes the bucket already has, with no journal or
`x-amz-meta-*` digest needed: a retry from another machine, or an idempotent re-sync of large
objects over a slow link. Each object takes one more request first, and the default
(`Overwrite::Always`) adds none.

1. **HEAD.** Before any `PutObject` or `CreateMultipartUpload`, one `HeadObject` with
   `x-amz-checksum-mode: ENABLED`, under the same connection budget as every other request and
   retried like any other on a transient failure.
2. **Upload at once** when the key is missing (`404`, or a `403` for a caller without
   `s3:ListBucket`, which hides whether it exists), the stored size differs, the store returns
   no full-object CRC-64/NVME (R2, MinIO and other stores that keep none, or an object written
   without one), the object lacks one of the upload's metadata entries (`--meta` and
   `--blake3-meta` digests; entries only the stored object has are not compared), or the HEAD
   fails. The file has not been read yet, except by the hash a `--blake3-meta` digest
   (`ContentDigest::Metadata`) needs whatever the HEAD finds, which runs first.
3. **Compare** otherwise. When a `--blake3-meta` hash ran first, it took the CRC-64/NVME in
   the same pass, so nothing is read again, unless the range is in a whole-file
   `WholeFileDigestMode::Report` group, whose file-relative hashes that pass does not keep.
   Otherwise (a `comparing` line on stderr) the file is read once, the way the upload would
   read it (pool buffers, direct reads for multipart parts where the filesystem allows), and
   checksummed with CRC-64/NVME on the blocking pool, with the BLAKE3 report of `--blake3`
   (and a whole-file `WholeFileDigestMode::Report`) hashed in the same pass. The file's
   identity is checked again afterwards.
4. **Skip** when the CRCs match: no `PutObject`, `CreateMultipartUpload` or `UploadPart`, and
   the outcome is `skipped` (`already stored` in text output) with the stored ETag, CRC and
   version ID, plus the BLAKE3 from that read. A whole-file BLAKE3 over split ranges stays
   exact when some ranges were skipped and others uploaded.
5. **Upload** when they differ. A single `PutObject` that compared its own read sends the
   buffer it just compared, so the file is still read once; a multipart upload, or an upload
   whose CRC came from the `--blake3-meta` hash, reads the file again to send it.

The comparison works with `--checksum none` too: the CRC is computed only to compare, and the
upload that follows sends none. Whether the next run can skip the object it writes depends on
the store: S3 adds a full-object CRC-64/NVME of its own to an object uploaded without a
checksum, and stores that keep none make the next run upload again.
`--skip-existing checksum` conflicts with `--if-absent` and `--if-match`, and `put -` refuses
it, since a stream's bytes are not known before they are sent. No condition rides on the
upload, so a write landing between the HEAD and the upload is replaced, as without the flag.

CRC-64/NVME guards against accidental differences and partial writes. It is not a
cryptographic hash: someone with write access to the bucket could store different bytes with
the same size and CRC on purpose, and the upload would skip them. Use `--if-match` or a
BLAKE3 check of the stored object where that matters.

### BLAKE3

With `--blake3` (`ContentDigest::Report`), every part buffer is hashed as it is read, with no
extra read of the file. Each part's subtree chaining value (BLAKE3's `hazmat` API, started at
the part's offset in the object) is saved in the journal, and at the end the values are merged
in BLAKE3's own tree shape, which gives exactly what `b3sum` prints for the object (or for the
byte range). One part, or an empty file, is hashed as an ordinary root. A resumed upload uses
the saved values of the parts it does not send again.

### Streams and growing files

A stream (`blob-beam put -`, `Uploader::writer`) or a growing file (`GrowingFile`) has no length
until it ends, so the part size is fixed up front from the configured `--part-size`: as given,
or grown until 10,000 parts cover a size hint (`--size-hint`, `StreamPartSize::SizeHint`) or
expected length. With `--blake3` it is first rounded up to a power of two (`--part-size 96MiB
--blake3` sends 128 MiB parts, which `--memory` must hold). Only the library's
`StreamPartSize::Exact` takes a part size exactly as given, and refuses one that is not a power
of two with a BLAKE3 report. A stream that outgrows those 10,000 parts fails before part
10,001 is sent, and its upload is aborted.

- **Lazy create.** Nothing is sent until the stream is known to be longer than one part; one
  that ends within one part (an empty one included) goes as a single `PutObject`. A full part
  goes out only once the next byte arrives, so the last part is always known to be last.
- **Memory.** Part buffers come from the same pool as file uploads. A writer holds at most
  `min(memory / part size, 2 × connections)` parts (the one it fills plus those on the wire)
  and its writes wait for a buffer, so a fast producer never grows memory past the budget.
  Writers take a writer slot, then a buffer, then a connection, the same order as file
  sessions, so writers and plans never wait on each other in a cycle. One task interleaving
  several writers needs memory for one part per writer plus one.
- **Integrity.** Each part carries its CRC-64/NVME, Complete carries the combined
  `FULL_OBJECT` CRC, and with `--blake3` every part buffer is hashed as a BLAKE3 subtree, merged
  at the end into what `b3sum` prints. `--blake3-meta` is refused: the hash would have to be
  sent before the bytes exist. Conditions, the write marker and the HEAD proof of an ambiguous
  reply are those of file uploads.
- **Failure.** A part that fails for good, a stream dropped or abandoned before `finish`, a
  stream past the cap, or a producer mistake fails the upload and aborts its multipart upload,
  so a truncated object is never completed. A write cancelled while it waits for a buffer
  keeps that buffer once it frees, until the writer is used, finished or dropped. The end of
  the stream is the commit: `finish` completes whatever was written, so a caller that learns
  its producer failed calls `abort` instead. Every later write returns the failure. Streams keep
  no journal and never resume. A process killed before the store accepted its `PutObject` or
  `CompleteMultipartUpload` completes nothing and leaves any multipart upload to `blob-beam
  uploads abort` or the bucket's lifecycle rule; one killed after that leaves the object
  committed, though it never printed a report. `uploads abort` removes open multipart
  uploads only, never objects. A writer dropped outside
  a Tokio runtime cannot abort; `UploadWriter::abort` waits for the abort.

A `GrowingFile` is opened once and read with `pread` as its producer commits bytes. The producer
must:

- only append, and report a length (`GrowingLen::Committed`) only once those bytes are written
  and flushed; lengths never go back;
- send exactly one `GrowingLen::Final` with the file's whole length, and leave the file
  untouched after it until the upload ends;
- keep the path naming the same file (device and inode) until the upload ends.

Dropping the sender without `Final`, a `Final` shorter than what was committed, a file shorter
than what was committed, or a file replaced under its path fails and aborts the upload. These
checks see only the latest value on the watch channel, so a length that went back and forward
again between two of them, or a rewrite inside committed bytes, goes unseen: the append-only
contract is the guarantee, and the checks catch the mistakes they can.
spark-store's `write_zblk` and tar/zstd bundle writers fit this contract. Tantivy's own segment
files (`.store`, `.fast`, `.term`, `.fieldnorm`) are not written strictly append-only while
open, so upload them once closed, as ordinary files.

In an `UploadPlan`, each growing job is a large-lane session ordered (largest first) by its
`expected_len`. While it waits for bytes it holds one of the `max_open_uploads` slots but no
buffer or connection, and it queues a part only once its bytes are committed, so the other
sessions keep their workers. Its digest is a `StreamDigest`, so it can carry no metadata BLAKE3,
and it belongs to no `WholeFileDigest` group. Dropping an `upload_plan` future leaves a growing job's multipart
upload open for `blob-beam uploads abort` or a lifecycle rule; dropping an `upload_growing`
future aborts it.

## Single files

```sh
# public S3 object, unsigned (the default when no AWS credentials exist)
blob-beam get s3://pmc-oa-opendata/README.txt ./README.txt --no-sign-request

# signed S3: env keys, or ~/.aws/credentials (AWS_PROFILE / --profile, AWS_SHARED_CREDENTIALS_FILE)
AWS_REGION=us-west-2 blob-beam get s3://my-bucket/data/x.parquet /data/ --sha256 <hex>

# Cloudflare R2 (virtual-hosted), MinIO (path-style automatically for IP/localhost endpoints)
blob-beam get s3://bucket/key out --endpoint-url https://<account>.r2.cloudflarestorage.com --region auto
blob-beam get s3://bucket/key out --endpoint-url http://127.0.0.1:9000
# Backblaze B2 / Wasabi / Tigris / GCS interop: same, with that provider's endpoint and region

# presigned or CloudFront signed URL, BLAKE3-checked on every core
blob-beam get 'https://d111.cloudfront.net/a.bin?Policy=...&Signature=...&Key-Pair-Id=...' a.bin --blake3 <hex>

# GCS over HTTPS, optionally with an OAuth token (GOOGLE_OAUTH_ACCESS_TOKEN)
blob-beam get gs://gcp-public-data-landsat/index.csv.gz ./
```

`gs://` requests send `Accept-Encoding: gzip`, and nothing is ever decompressed. GCS then sends
an object stored with `Content-Encoding: gzip` exactly as stored. Without that header, GCS
decompresses it on the fly, which ignores `Range` and yields bytes that no longer match the
stored hash.

S3 settings come from flags first, then the environment:

| Setting | Flag | Environment, in order | Default |
|---|---|---|---|
| Endpoint | `--endpoint-url` | `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL` | AWS |
| Region | `--region` | `AWS_REGION`, `AWS_DEFAULT_REGION` | `us-east-1` |
| Path-style | `--path-style` | `AWS_S3_FORCE_PATH_STYLE` | automatic for dotted or non-DNS bucket names and IP/`localhost` endpoints |

Requests are signed with `x-amz-content-sha256: UNSIGNED-PAYLOAD`. When S3 answers with
`x-amz-bucket-region`, the error suggests `--region`.

`get` prints bytes, elapsed time, MB/s, chunks, resumed chunks and retries. `--json` prints the
same report as JSON. Progress lines go to stderr every 10 s; `-q` silences them.

## Uploads: `put`

```sh
# AWS: CRC-64/NVME end to end by default
blob-beam put ./x.parquet s3://my-bucket/data/x.parquet

# only create; if the key exists nothing is written and the exit status is 1
blob-beam put ./x.parquet s3://my-bucket/data/x.parquet --if-absent --meta run=2026-12-01 --json

# only replace a known version
blob-beam put ./x.parquet s3://my-bucket/data/x.parquet --if-match '"3858f62230ac3c915f300c664312c11f-9"'

# R2 (no checksum by default; --checksum crc64nvme to ask for it), home link sizing
blob-beam put ./x.bin s3://bucket/x.bin --endpoint-url https://<account>.r2.cloudflarestorage.com \
  --region auto --part-size 16MiB --memory 512MiB
```

| Flag | Default | Meaning |
|---|---|---|
| `--if-absent` | off | `If-None-Match: *` on the `PutObject` or `CompleteMultipartUpload` |
| `--if-match <etag>` | off | `If-Match`; quotes are added when missing |
| `--skip-existing checksum` | off | HEAD first and skip the upload when the object already holds the file's bytes ([details](#skipping-objects-already-stored)) |
| `--meta name=value` | none | user metadata (repeatable), lowercase names of `[a-z0-9._-]`, printable ASCII values, 2 KB in all |
| `--part-size` | `64MiB` | multipart part size, 5 MiB to 5 GiB |
| `--memory` | `4GiB` | part buffer memory; at least one part |
| `--single-put-max` | `64MiB` | largest file sent as one `PutObject` |
| `--checksum` | `crc64nvme` on AWS, `none` elsewhere | `crc64nvme` or `none` |
| `--provider` | from the endpoint host | `aws`, `r2`, `minio` or `other` |
| `--signed-payload` | off | sign each body's SHA-256 instead of `UNSIGNED-PAYLOAD` |
| `--blake3` | off | also compute the object's BLAKE3 (power-of-two parts) and print it |
| `--blake3-meta[=KEY]` | off | pre-hash the object with BLAKE3 and send it as `x-amz-meta-KEY` (default `blake3`) |
| `--state-dir` | `$XDG_STATE_HOME/blob-beam/uploads` | where multipart upload journals live |
| `--size-hint` | none | with `put -`: the length the stream is expected to reach, which sizes its parts |

The S3 endpoint, region, profile, path-style, `--connections`, `--stall-timeout`,
`--max-retries`, `--drop-page-cache`, `--json` and `-q` flags work as for `get`. The report
gives the outcome (`uploaded`, `skipped`, `conflict` or `unknown`), ETag, CRC64NVME, BLAKE3
(with `--blake3`), version ID, how success was confirmed (`reply` or `head`), bytes sent and
acknowledged, parts, parts resumed from an earlier run, retries, restarts and resent parts.
`conflict` and `unknown` print the report, then exit with status 1.

### Streams: `put -`

```sh
# upload a stream from stdin; the size hint picks a part size that 10,000 parts cover
tar -c ./pack | zstd | blob-beam put - s3://my-bucket/runs/r1/pack.tar.zst --size-hint 200GiB --blake3

# exact part size, only create
zstd -c big.log | blob-beam put - s3://my-bucket/logs/big.log.zst --part-size 128MiB --if-absent --json
```

`put -` reads stdin until it closes and uploads it as one object (see
[Streams and growing files](#streams-and-growing-files)). Without `--size-hint` the stream may
reach 10,000 parts of `--part-size` (625 GiB at 64 MiB; `--blake3` first rounds the part
size up to a power of two). A stream that ends within one part is
one `PutObject`. `--if-absent`, `--if-match`, `--meta`, `--blake3`, `--json`, `-q` and the
transport and S3 flags work as for files; `--blake3-meta` and `--skip-existing` are refused. Nothing is journaled:
if reading stdin fails, or the upload fails while stdin is still open, the upload is aborted
and `put -` exits with the error at once. A `put -` killed before the store accepted its
`PutObject` or `CompleteMultipartUpload` completes nothing (its multipart upload is left for
`blob-beam uploads abort` or a lifecycle rule); one killed after that leaves the object
committed without printing a report, and `uploads abort` does not remove objects.

End of stdin is the commit. `put -` cannot see the exit status of the command feeding it, so
when that command fails part way (a dump that errors out after writing half its output),
`put -` still uploads what it read; `set -o pipefail` reports the failure only after the object
exists. When a partial object would be harmful, write the output to a file, check the
producer's exit status, then `put` the file, or upload with `--if-absent` to a staging key and
copy it into place once the producer succeeded.

### Directory uploads: `put-tree`

```sh
# upload every regular file under ./pack to s3://my-bucket/runs/r1/<relative path>
blob-beam put-tree ./pack s3://my-bucket/runs/r1/ --connections 48

# skip files that already exist remotely with the same size (one ListObjectsV2, no per-file HEAD)
blob-beam put-tree ./pack s3://my-bucket/runs/r1/ --skip-existing size --blake3 --json

# skip files whose remote object holds the same bytes (one HEAD per file; same-size files are
# read once to compare their CRC-64/NVME), replacing the rest
blob-beam put-tree ./pack s3://my-bucket/runs/r1/ --skip-existing checksum

# refuse to overwrite any existing key
blob-beam put-tree ./pack s3://my-bucket/runs/r1/ --if-absent
```

`put-tree` walks `DIR` recursively, refusing symlinks under `DIR` (the root `DIR` itself may
be a symlink), non-regular files and non-UTF-8 filenames before sending anything. Files are
opened lazily as they run so trees of thousands of files stay well under `RLIMIT_NOFILE`.

| Flag | Default | Meaning |
|---|---|---|
| `--skip-existing size` | off | one `ListObjectsV2` of the prefix; skip files whose remote size matches |
| `--skip-existing checksum` | off | one `HeadObject` per file; skip files the object already holds byte for byte, by size and full-object CRC-64/NVME ([details](#skipping-objects-already-stored)); conflicts with `--if-absent` |
| `--if-absent` | off | `If-None-Match: *` per object |
| `--blake3` | off | compute each object's BLAKE3 in a single pass (`Report` mode; shown in `--json`) |
| `--blake3-meta[=KEY]` | off | pre-hash each object (bounded by `--hash-ahead`) and attach `x-amz-meta-KEY` (default `blake3`) |
| `--max-open-uploads` | `16` | most multipart uploads open at once |
| `--small-streams` | `64` | concurrent single-PUT uploads in the small lane |
| `--hash-ahead` | `4GiB` | byte budget for hashing metadata-digest inputs ahead of upload |

All `put` upload flags (`--part-size`, `--memory`, `--single-put-max`, `--checksum`,
`--provider`, `--signed-payload`, `--meta`, `--state-dir`), transport flags (`--connections`,
`--stall-timeout`, `--max-retries`, `--drop-page-cache`) and S3 flags apply. Progress lines go
to stderr every 10 s (`-q` silences them); `--json` prints the `BulkUploadReport`, whose
`skipped` counts files `--skip-existing size` left out and whose objects show `skipped` for
those `--skip-existing checksum` found already stored. Splitting
huge files into multiple range objects is a library `UploadPlan` feature, not a CLI flag.

### Open uploads: `uploads`

```sh
# open multipart uploads under a prefix; IDs are shown only with --show-ids
blob-beam uploads list s3://my-bucket/data/

# abort the ones under data/ older than a day, keeping those a local journal will resume
blob-beam uploads abort s3://my-bucket/data/ --older-than 24h

# one key, including an upload a local journal holds (its next put starts over)
blob-beam uploads abort s3://my-bucket/data/ --key data/x.parquet --include-journaled
```

`list` prints each upload's initiation time, a short fingerprint of its ID (or the ID with
`--show-ids`), its key, and whether a journal in `--state-dir` owns it; `--json` prints the same
as JSON. `abort` always needs a prefix: across a whole bucket (`s3://bucket/`) it needs
`--key`, so it never aborts by age alone. It skips uploads a local journal owns unless
`--include-journaled` is given; a journal whose run is still creating its upload protects
every upload of its key. Journals are read after the listing, so a `put` that starts while
`abort` lists is still seen. `--older-than` takes `s`, `m`, `h` or `d`.

## Staging runs: `pull-stage`

A staging run is a set of objects under `<prefix><run>/` behind CloudFront, sealed by two
plain-text files written once every object is in place:

- `BLAKE3SUMS`: one `<64 lowercase hex>  <name>` line per object, `ASSEMBLE` and every part
  included. Its own BLAKE3, handed to whoever pulls the run, seals it.
- `ASSEMBLE` (optional, read only when `BLAKE3SUMS` lists it): one `<whole blake3>  <base>
  <parts>` line per file uploaded in 1 to 9999 parts named with four digits,
  `<base>.part-0000`, `<base>.part-0001` and so on, to be joined back into `<base>`.

`pull-stage` downloads a sealed run into a directory and checks every file against the seal.

```sh
export STAGE_DOMAIN=d111111abcdef8.cloudfront.net STAGE_KEY_PAIR_ID=K2JCJMDEHXQW5F
export STAGE_PRIVATE_KEY=~/.config/blob-beam/staging-signer.key
export STAGE_SUMS_BLAKE3="<64-hex BLAKE3 of the run's BLAKE3SUMS>"   # replace with the digest
blob-beam pull-stage "$RUN" /data/run-1
```

- **Signing.** It signs one CloudFront custom policy for the whole run: `Resource
  https://<domain>/<prefix><run>/*`, expiring in `STAGE_URL_HOURS` (default 6, from 1 to 168).
  The signature is RSA PKCS#1 v1.5 over SHA-256 with `Hash-Algorithm=SHA256`, which CloudFront
  accepts alongside its SHA-1 default. SHA-1 is not offered, because `ring` signs only with
  SHA-256 or stronger. The key is a PEM file, PKCS#8 (`PRIVATE KEY`) or PKCS#1
  (`RSA PRIVATE KEY`). For the same key, policy and expiry the query matches, byte for byte,
  the one the OpenSSL recipe in `tests/fixtures/README.md` builds; a golden test pins this.
- **Ready-made query.** Instead of signing, `--signed-query` (`STAGE_SIGNED_QUERY`) or
  `--signed-query-file` takes a query signed elsewhere, such as `blob-beam stage-sign <run>`
  output. The private key then stays on another host.
- **Other origin.** `STAGE_ORIGIN` (`--origin`) sends requests somewhere else, such as a local
  mirror, while the signature still names `STAGE_DOMAIN`.
- **Prefix and concurrency.** `STAGE_PREFIX` (`--prefix`, default `staging/`) goes directly
  before the run, so runs live at `<prefix><run>/`, and `cache-` puts run `r1` at `cache-r1/`;
  `<prefix><run>` must be safe path segments. `STAGE_JOBS` (`--file-concurrency`, default 8)
  sets how many files download at once.
- **The seal.** It fetches `BLAKE3SUMS` and checks it against `STAGE_SUMS_BLAKE3` when that is
  set. Every line must be `<64 lowercase hex>  <name>`, and every name must be `/`-separated
  `[A-Za-z0-9._-]` segments with no `.` or `..`; `BLAKE3SUMS` may not list itself. The only
  remote objects fetched are `BLAKE3SUMS` and the names it lists, and the only files written
  under the output directory are those, the joined `<base>` files, and their working files
  (`.blob-beam.part`, `.blob-beam.state.json` and its `.tmp`, `.blob-beam.partial`), which are
  removed or renamed into place. Before `BLAKE3SUMS` itself is written, the run is refused if
  any name collides with another's working file or uses one as a directory, or if any existing
  component under the output directory is a symlink. The output directory itself may be a
  symlink.
- **Downloads.** Every file is downloaded with the engine above and checked with BLAKE3.
  `ASSEMBLE` (`<whole blake3>  <base>  <parts>`, at most 64 MiB) is fetched and checked
  first.
- **Joins.** `<base>.part-0000..N` are downloaded straight into `<base>.blob-beam.part` and
  checked against the whole file's BLAKE3 (see [Many files](#many-files)). With
  `--keep-parts`, or when a part is already on disk, the parts are downloaded as files and
  copied into a locked `<base>.blob-beam.partial`, which is hashed, checked and renamed to
  `<base>`. Downloaded parts are removed unless `--keep-parts`, and only after every join has
  succeeded. A part is skipped only
  when every joined file that reads it is already in place and checked (see `--no-verify`
  below).
- **Reruns.** A failed pull keeps the good files. Rerunning resumes the rest, including chunks
  of partly downloaded files.
- **`--no-verify`.** This skips the BLAKE3 hashing of files and joins for speed-critical boots.
  `BLAKE3SUMS` is still checked against `STAGE_SUMS_BLAKE3`, `ASSEMBLE` against its
  `BLAKE3SUMS` line, and parsing, path rules, byte counts, `ETag`/`If-Match`, `fsync` and
  atomic renames still apply. Without hashing, any existing file at a joined `<base>` counts as
  complete, even an empty one, so its parts are neither fetched nor joined, and local parts
  are removed. `--force` downloads and joins everything again.

`blob-beam stage-sign <run>` prints the signed query for a run, from the same `STAGE_*`
settings, so a host with the private key can hand it to one without.

## Manifests

```json
{
  "version": 1,
  "files": [
    { "source": "s3://bucket/a.bin", "rel_path": "a.bin", "blake3": "<hex>", "size": 123 },
    { "source": "https://host/b.bin?sig=...", "rel_path": "dir/b.bin", "sha256": "<hex>" },
    { "source": "gs://bucket/w.0", "rel_path": "w.bin.part-0000" },
    { "source": "gs://bucket/w.1", "rel_path": "w.bin.part-0001" }
  ],
  "assemble": [
    { "rel_path": "w.bin", "parts": ["w.bin.part-0000", "w.bin.part-0001"], "blake3": "<hex>" }
  ]
}
```

```sh
blob-beam manifest files.json /data/out --file-concurrency 8 [--no-verify] [--keep-parts]
```

Unknown fields are rejected. Each entry takes at most one of `sha256` and `blake3`. The rules
for `rel_path`, collisions and symlinks are the same as for `pull-stage`, and so are the join
rules: a part shared by several joins is fetched while any of them still needs building, and
removed only once all of them have succeeded. A joined file's directory is created if needed.
A given `size` must match the remote size.

## S3 prefixes: `sync`

```sh
blob-beam sync s3://pmc-oa-opendata/ /data/pmc --no-sign-request --suffix .xml --max-files 1000 --file-concurrency 16
blob-beam sync s3://bucket/run7/ /data/run7 --endpoint-url https://<acct>.r2.cloudflarestorage.com --region auto
blob-beam sync s3://bucket/ /data/x --keys-file keys.txt     # full keys, one per line, '#' comments
```

- **Listing.** It lists with `ListObjectsV2`, following continuation tokens, or reads
  `--keys-file` instead. A prefix is treated as a directory (`run7` means `run7/`).
  - Every page must close `</ListBucketResult>` and say `<IsTruncated>` `true` or `false`, so
    a cut-off body never passes for the last page.
  - A continuation token seen before fails the listing instead of looping.
  - With `--max-files`, listing stops once that many keys passing `--suffix` are in. Listings
    come in key order, the same order `--max-files` picks from.
- **What is skipped.** Directory markers (keys ending in `/`) are never fetched. An existing
  file is skipped by size (see above) unless `--force`.
- **Unsafe keys.** A key that is not a safe relative path below the prefix fails the run.
- **Concurrency.** Large files download `--file-concurrency` (4) at a time and small ones
  `--small-streams` (64) at a time over one shared connection pool (see
  [Many files](#many-files)). Listed sizes are known, so small files take one `GET` each
  (keys from `--keys-file` are probed first).

## Development

```sh
just check         # fmt, clippy and tests for default, --no-default-features and --all-features
just bench-upload  # local throughput harness: reference schedule vs P3a global scheduler
just bench-download # local bulk download harness against a rate-limited range server
just package       # the crate as crates.io receives it, built as a dependency with and without cli and http2
just doc           # the docs.rs build, with rustdoc warnings as errors
```

`just bench-upload` runs the `#[ignore]`d harness in `tests/bench_upload.rs` against an
in-process HTTP/1.1 sink S3 server capped at 100 MB/s per connection with 25 ms fixed request
latency, using a deterministic ~2.7 GiB synthetic tree shaped like a real staging release
(3 split files, 6 large, 8 medium, 2,000 small) written to a disk-backed scratch dir under
`$HOME/.cache/blob-beam-bench` (cleaned up on exit). It verifies every uploaded object
byte-for-byte via per-part BLAKE3 and CRC-64/NVME, prints end-to-end GB/s, objects/s and the
active-stream decile timeline for both schedules, and writes Markdown/JSON reports to
`_scratch/p3a-bench/` (override with `BLOB_BEAM_BENCH_OUT`).

`bench/` holds the real-S3 benchmark: the `s3-bench` example (`examples/s3_bench/`) writes a
release-shaped 155 GiB tree and uploads it with and without spark-pm's BLAKE3 staged format,
on an AWS Spot machine with an NVMe instance store. `bench/README.md` says how to build, dry-run and run it,
and `bench/RESULTS-P4.md` has the numbers.

`just bench-download` runs the `#[ignore]`d harness in `tests/bench_download.rs`: an
in-process range server capped per connection (400 Mbit/s and 10 ms per request by default)
serves a ~19 GiB release-shaped tree (3 split files, 6 large files, 9,000 small ones) to
`run_bulk`, and the harness reports GiB/s, user and system CPU, page faults, peak RSS and the
small-file tail as one JSON line per run. `BLOB_BEAM_DL_BENCH_*` variables set its shape
(`SCALE_DIV`, `SMALL_FILES`), digest (`none` or `blake3`), joins, known or probed sizes, the
write mode and the connection counts; `bench/RESULTS-DOWNLOAD.md` has the numbers.

Changes are listed in `CHANGELOG.md`. Pushing a `vX.Y.Z` tag publishes that version to
crates.io and as a GitHub release; `.github/workflows/package.yml` has the steps.
The tests are unit tests plus in-process HTTP/1.1 servers (`tests/e2e/`): a generic object
server and a mock S3 (`PutObject`, the multipart verbs and `HeadObject`, with SigV4 and
CRC-64/NVME checked from the wire). The suite covers:

- parallel work-stealing ranges with exact bytes and digests
- interrupted runs resuming only unfinished chunks, stale-`ETag` restarts, and source
  fingerprints (re-signed URLs resume, other objects never do)
- one whole-body `GET` without a strong `ETag` or digest
- mid-chunk TCP drops, stalls, `503`/`429` with `Retry-After`, and a chunk whose body broke
  after its last byte
- the part-file lock, and symlinked part files and output paths
- SHA-256 and BLAKE3 mismatches failing closed
- direct writes with aligned bodies and unaligned tails, the page cache on tmpfs, BLAKE3
  hashed in memory, resumed chunks hashed again from disk (a changed byte is fetched again
  with BLAKE3 and refused with SHA-256), and version 2 state files
- small files keeping their connections beside large ones, largest-first order, split files
  written in place and resumed, and kept parts copied into joins
- signed queries sent verbatim and redacted everywhere, including CLI output and the state file
- the `HEAD 403`, `200`-to-range and zero-byte probe paths
- SigV4 recomputed from the wire, and AWS's official test vectors in `src/sigv4.rs`
- auth stripped on cross-origin redirects, and signatures never redirected to another origin
- `Accept-Encoding: gzip` for stored-coding (`gs://`) objects only
- the global connection budget
- `pull-stage` round trips, reruns, and refusals: bad signature, traversal, digest mismatches
- `manifest` (including joins sharing a part, and `data` next to `data.part`), and paginated
  `sync`, looping continuation tokens, early stop and `--keys-file`
- signed `PutObject` and multipart round trips through the write path: metadata, checksums and
  `If-None-Match` in the signature, paginated `ListParts`, a full-object CRC-64/NVME combined
  from parts, and a `200` `Complete` carrying an `<Error>`
- write faults: a connection dropped mid-body, a stalled body, late response headers,
  `503 SlowDown`, refused redirects, a `200` before the body was sent, and an error status
  whose body stalls
- SigV4 for a `PUT` with metadata and a checksum against botocore
  (`tests/fixtures/sigv4-put-vector.py`), and CRC-64/NVME against the catalogue check value
  and a bitwise reference

`tests/fixtures/` holds a test-only RSA key and the query an OpenSSL pipeline signs with it
(see `tests/fixtures/README.md`).

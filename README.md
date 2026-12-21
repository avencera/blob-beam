# blob-beam

Fast, resumable blob downloads and checksummed S3 and GCS uploads, as a Rust library and the
`blob-beam` CLI.

It downloads from AWS S3, S3-compatible stores (Cloudflare R2, Backblaze B2, MinIO, Wasabi,
Tigris, GCS S3 interop), GCS, CloudFront signed URLs, and plain or presigned HTTPS. It uploads
files, byte ranges, stdin streams and whole directory trees to S3, S3-compatible stores and Google Cloud Storage.

There is no AWS or Google Cloud SDK: SigV4, CloudFront signing and Google OAuth are pure Rust. It runs on Linux and macOS.

On a 100 Gbps AWS machine it downloaded 154 GiB of large files from S3 at 7.52 GiB/s (2.2×
s5cmd, 3.8× the AWS CLI) and uploaded the same files at 8.84 GiB/s
([download results](bench/RESULTS-DOWNLOAD.md#real-s3-at-100-gbps),
[upload results](bench/RESULTS-UPLOAD.md#after-the-direct-read-change)).

On a 100 Gbps Compute Engine VM with eight local NVMe SSDs, the same 154 GiB
large set reached 4.81 GiB/s up and 2.58 GiB/s down (at 15.85 GiB peak RSS)
with the default GCS transport, compared with 2.28 GiB/s down for stock
`gcloud storage` on the same VM (and 3.10 / 2.45 GiB/s on an earlier VM).
In RAM (`tmpfs`, without the SSD ceiling), upload reached 8.19–8.31 GiB/s
(97.4–100.0 Gbps 10–90% steady) versus 1.86 GiB/s for `gcloud storage`. On the
same 53.92 GiB prefix across matching VMs, `tmpfs` downloads reached 5.39–5.45 GiB/s
buffered and 8.50–8.52 GiB/s with opt-in `--write-mode mmap` (versus 3.97–5.64
GiB/s for `gcloud storage`). Downloading directly into application memory via
`Fetcher::download_to_sink` with full BLAKE3 verification reached 9.56–9.74
GiB/s loading complete objects into `BytesSink` per object, 8.49–8.91 GiB/s
retaining all 53.92 GiB live in RAM simultaneously, and 10.51–10.70 GiB/s into
a counting-only sink (no retention). See the
[GCS measurements](bench/RESULTS-GCS.md) for both VM sizes, the `tmpfs` and
in-memory results, the download sweep, and the 9,213-file full-tree results.

## Install

The installer is available in releases after 0.7.0. It supports Linux on x86_64 and arm64 (glibc 2.28 or newer) and macOS on Apple
silicon and Intel:

```sh
curl -fsSL https://github.com/avencera/blob-beam/releases/latest/download/install.sh | bash
```

The script checks the archive's SHA-256 and installs `blob-beam` to `~/.local/bin`. Options
go after `bash -s --`, such as `--version X.Y.Z` or `--install-dir /usr/local/bin`, or in
`BLOB_BEAM_VERSION` and `BLOB_BEAM_INSTALL_DIR`.

[cargo-binstall](https://github.com/cargo-bins/cargo-binstall) (install with `cargo install cargo-binstall`) installs the same binaries:

```sh
cargo binstall blob-beam
```

Or build from source, on any Unix including musl systems such as Alpine:

```sh
cargo install blob-beam                     # build from source
cargo install blob-beam --features http2    # only if you need --http2
```

The prebuilt binaries use the default features. For `--http2`, build from source with `--features http2`.
Each release includes `SHA256SUMS.txt`. Starting with the next release after 0.7.0, each archive
also has a `.sha256` file. For 0.7.0, use `cargo binstall`. Its Linux binaries require glibc 2.35 or newer.

## Usage

```sh
# download, with parallel ranges and a BLAKE3 check
blob-beam get s3://my-bucket/data/x.bin /data/x.bin --blake3 <hex>

# public bucket, no credentials
blob-beam get s3://pmc-oa-opendata/README.txt ./README.txt --no-sign-request

# any S3-compatible store
blob-beam get s3://bucket/key out --endpoint-url https://<account>.r2.cloudflarestorage.com --region auto

# upload only if the key doesn't exist yet (otherwise writes nothing and exits 1)
blob-beam put ./x.parquet s3://my-bucket/data/x.parquet --if-absent

# replace only the GCS generation you inspected
blob-beam put ./x.parquet gs://my-bucket/data/x.parquet --if-generation-match 1734567890123456

# upload stdin
tar -c ./pack | zstd | blob-beam put - s3://my-bucket/runs/r1/pack.tar.zst --size-hint 200GiB

# upload a directory, skipping objects the bucket already holds
blob-beam put-tree ./pack s3://my-bucket/runs/r1/ --skip-existing checksum

# download many files
blob-beam sync s3://bucket/run7/ /data/run7
blob-beam sync gs://my-bucket/images/ /data/images --suffix .jpg
blob-beam manifest files.json /data/out
blob-beam pull-stage "$RUN" /data/run-1

# list or clean up unfinished multipart uploads
blob-beam uploads list s3://my-bucket/data/
blob-beam uploads abort s3://my-bucket/data/ --older-than 24h
```

Credentials come from `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` or `~/.aws/credentials`
(`--profile`). Without any, S3 requests go unsigned. `gs://` requests use Google application
default credentials: `GOOGLE_APPLICATION_CREDENTIALS`, `gcloud auth application-default login`,
or the GCE/GKE metadata server, with tokens refreshed on demand
([details](docs/cli.md#gcs-credentials)). `--json` prints a machine-readable
report. The [CLI reference](docs/cli.md) has every command and flag.

Use `gs://` with `get`, `sync`, a mixed `manifest`, `put`, `put -`, `put-tree` and `uploads`. Each download checks the stored
object's generation and CRC32C before it publishes the file. Gzip objects stay compressed.
GCS uploads require credentials and verify the stored generation, size and CRC32C.
Use `--if-absent` to prevent replacement or `--skip-existing checksum` to avoid
sending a matching file. HTTP uses parallel XML parts for large files. A guarded upload can
publish a temporary object with one conditional compose. See [GCS uploads](docs/uploads.md#google-cloud-storage)
for bucket requirements and recovery.

The default build includes `gcs-grpc`. The default `auto` mode uses HTTP, including on
Compute Engine. Use `--gcs-transport grpc` to prefer DirectPath on eligible Linux VMs
and use gRPC over TLS if DirectPath is unavailable.
Use `--gcs-transport grpc-direct` to require ALTS or `grpc-tls` to force TLS.
With an explicit gRPC mode, large files can use up to 32 parallel streams.
The uploader checks bucket policy and permissions before it creates temporary
objects. It publishes the destination in one compose and removes the sources.
If staging is unavailable, it uses a single resumable stream.
Set `GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true` to disable discovery. Check
[`Transport::gcs_routes()`](docs/library.md#cloud-storage-routes) for actual data traffic.
For an HTTP-only CLI, install with `--no-default-features --features cli`.

## What it handles

- **Resumes.** Run a stopped download or multipart file upload again to reuse verified data. If the remote object changed in between, the download starts over rather than
  mixing two versions. GCS uses generation numbers. Other downloads need range support and
  a strong `ETag` or a supplied digest. GCS multipart uploads need list permission to resume.
  Stdin and JSON resumable sessions have no restart journal.
- **Verifies.** Downloads check SHA-256 or BLAKE3, and the destination appears only once the
  check passes. BLAKE3 is hashed as chunks land, so a fresh download isn't read back. On AWS,
  uploads send CRC-64/NVME for every part and the whole object, and S3 checks it; `--blake3`
  prints each object's BLAKE3 from the upload's own reads.
- **Shares one connection budget.** Many files download or upload under one limit, largest
  first, with small files kept moving beside large ones.
- **Doesn't clobber.** Use `--if-absent` to create, `--if-match` for an S3 ETag or
  `--if-generation-match` for a GCS generation. After a lost reply, the uploader checks
  which write landed.
- **Keeps secrets out of logs.** Signatures and tokens are redacted from every error, progress
  line, JSON report and state file.

## Library

```toml
[dependencies]
blob-beam = { version = "0.7", default-features = false }   # HTTP library without CLI or gRPC
```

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

The [library guide](docs/library.md) covers downloads into memory (for example GPU weight
streaming), uploads, upload plans with split files, streams, files still being written, and the
module map.

## Docs

- [CLI reference](docs/cli.md): every command, flag and environment variable
- [Library guide](docs/library.md): in-memory download, upload, plan, stream and retry examples
- [How downloads work](docs/downloads.md): probing, ranges, resume state, joins, redirects
- [Download verification](https://github.com/avencera/blob-beam/blob/master/docs/formal/README.md): crash recovery models and byte range proofs
- [How uploads work](docs/uploads.md): multipart, journals, resume, skipping stored objects,
  streams
- [Development](docs/development.md): `just` commands, benchmarks and what the tests cover

## License

Apache-2.0

# CLI reference

Every `blob-beam` command, its flags and its output.

## Downloads: `get`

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

# GCS over HTTPS with Google application default credentials (see below), or unsigned
blob-beam get gs://my-bucket/data/x.bin /data/ --blake3 <hex>
blob-beam get gs://gcp-public-data-landsat/index.csv.gz ./ --no-sign-request
```

HTTP `gs://` requests send `Accept-Encoding: gzip`, and nothing is ever decompressed. GCS then sends
an object stored with `Content-Encoding: gzip` exactly as stored. Without that header, GCS
decompresses it on the fly, which ignores `Range` and yields bytes that no longer match the
stored hash.

Use literal object names after the bucket slash. For example, quote
`'gs://my-bucket/data/a%2Fb?#'` to fetch the name `data/a%2Fb?#`. A percent sign is
part of the name. Slashes, including repeated slashes, are significant. The output
directory rules for `sync` still apply. A signed HTTPS URL uses ordinary HTTP rules.

Use `--gcs-transport` for all native Cloud Storage operations in a command.

| Value | Transport |
|---|---|
| `auto` (default) | Use HTTP, including on Compute Engine |
| `http` | XML and JSON over HTTPS |
| `grpc` | Prefer DirectPath when eligible. Use gRPC over TLS if it is unavailable |
| `grpc-direct` (also `grpc-directpath`) | Require DirectPath with ALTS. Fail if no direct route is available |
| `grpc-tls` | Storage v2 over TLS without DirectPath discovery |
| `grpc-bidi` | Same TLS connection settings with `BidiReadObject` for buckets with access |

DirectPath requires the default Compute Engine metadata service and permission to
read the bucket location. The client checks that the VM and bucket share a region.
Set `GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true` to skip discovery. With this setting,
`grpc` uses TLS. Strict DirectPath fails.
Set the variable to `false` or remove it to permit discovery. Library callers can
check actual data transfers with `Transport::gcs_routes()`.

For example, run `blob-beam get gs://my-bucket/data/x.bin x.bin --gcs-transport grpc-tls`.
The gRPC modes require the default `gcs-grpc` feature. A CLI built without it rejects
these modes before I/O. A forced gRPC request never switches to HTTP. Use HTTP for
`uploads list` and `uploads abort`. The `--http2` option applies only to HTTP requests.

Use `--write-mode` to choose how ranged downloads write their files.

| Value | Writes |
|---|---|
| `direct` (default) | Around the page cache (`O_DIRECT`, `F_NOCACHE`) where the file system allows it, else through it |
| `buffered` | Through the page cache |
| `mmap` | Linux tmpfs only: every range worker copies into one shared memory mapping of the file |

`mmap` speeds up large downloads into tmpfs such as `/dev/shm`, where `pwrite` holds a per-file
write lock and caps one file at about one core's copy rate. It falls back to `buffered` on any
other file system or OS, and when tmpfs has less free space than the rest of the file plus
64 MiB. It carries a crash risk: if another process fills the tmpfs during the download,
blob-beam is killed by `SIGBUS` instead of failing with an error. See
[Downloads](downloads.md) for details. `--json` reports the mode a download used as
`write_mode`.


Every GCS download checks CRC32C, including composite objects without an MD5 hash.

### GCS credentials

A `gs://` transfer looks for credentials in this order, the way Google's client libraries do:

| Source | Tokens |
|---|---|
| `--no-sign-request` | none: unsigned requests (public buckets) |
| `--bearer-token`, or `GOOGLE_OAUTH_ACCESS_TOKEN` | that token as is, never refreshed |
| `GOOGLE_APPLICATION_CREDENTIALS`: a service account key or `authorized_user` JSON file | refreshed |
| `$CLOUDSDK_CONFIG/application_default_credentials.json`, else `~/.config/gcloud/application_default_credentials.json` (`gcloud auth application-default login`) | refreshed |
| The GCE/GKE metadata server's default service account (`GCE_METADATA_HOST` moves it) | refreshed |
| None of these | none: unsigned requests |

A file that `GOOGLE_APPLICATION_CREDENTIALS` names but that is missing, unreadable or not one of
the two supported types is an error, and so is a gcloud file that exists but cannot be read
or parsed. Neither falls back to unsigned requests.

Credentials are looked for only for `gs://` transfers, so S3 and HTTPS downloads never read
Google files. The first `gs://` request that needs a token checks the metadata server.
If nothing answers the first check within 2 s, or the VM has no service account, requests go unsigned.
This also applies if the service account disappears and the cached token expires.
After discovery, a connection failure triggers a retry, not an unsigned request.
The next request after 10 s checks again. The delay doubles after each miss, up to 5 minutes.
Set `NO_GCE_CHECK=true` to skip these checks. For `GCE_METADATA_HOST`, use a host and optional
port without credentials, a query or a fragment.

Service accounts ask for the `devstorage.read_write` scope. Requests share a cached token.
For refreshable tokens, the next request triggers refresh within 5 minutes of expiry, or
halfway through the token's lifetime if it lasts less than 10 minutes. If GCS answers `401`
and a different token is available, the request is sent once more. If the metadata server
confirms the service account is gone, a download retries unsigned. A second `401` fails it.
Unless `-q` is given, `get` and `manifest` print where the credentials
came from (`blob-beam: gs:// credentials: service account sa@p.iam.gserviceaccount.com from
/keys/sa.json (GOOGLE_APPLICATION_CREDENTIALS)`). Keys, tokens and secrets are never printed.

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

All transfer commands also accept `--dns-pool` (`--dns-refresh`, `--dns-pool-size`) and
`--max-connection-age` for multi-front-end rotation and long-lived transports
([details](downloads.md#many-front-ends-the-dns-pool)).

## Uploads: `put`

### Google Cloud Storage

```sh
blob-beam put log.gz gs://my-bucket/log.gz --if-absent --content-encoding gzip --json
blob-beam put log.gz gs://my-bucket/log.gz --if-generation-match 1734567890123456
tar -c ./pack | blob-beam put - gs://my-bucket/pack.tar --blake3
blob-beam put-tree ./pack gs://my-bucket/run/ --skip-existing checksum --blake3-meta
```

GCS requires a Google credential provider. Use one condition per destination.
`--if-absent` creates an object only if there is no live generation.
`--if-generation-match N` replaces one object only at generation N, a decimal
integer from 1 through 9223372036854775807. It cannot apply to a tree.
The CLI rejects a condition with either skip mode. It also rejects
`--if-match`, S3 endpoint and signing options, `--provider`, `--checksum` and
`--no-sign-request` for GCS writes. AWS environment defaults have no effect.

Use `--meta name=value` for custom metadata and `--content-type` or
`--content-encoding` for stored content properties. `--blake3` reports the digest.
`--blake3-meta[=KEY]` needs a closed file. `--gcs-sidecars DIR` saves an atomic
JSON receipt with BLAKE3 for each confirmed or matching object generation.
The name contains a hash of the object URL and the generation. A local write
failure sets `cleanup_pending` and exits with status 1. The report still
identifies the confirmed object.

For large closed files, an explicit gRPC mode can upload several temporary
objects at once. `--gcs-shard-size` sets the target size (default 256 MiB,
range 5 MiB to 5 GiB). The uploader uses at most 32 streams and reserves
an 8 MiB buffer per active stream. `--connections` and `--memory` limit
parallelism. A single stream needs no staging. `auto` keeps its existing
choice of HTTP multipart or one gRPC stream. Check `method.kind` in the
JSON report for `sharded`, `resumable`, `single`, `multipart` or `composed`.

GCS reports `gcs_uploaded` or `gcs_skipped` with a receipt containing
`generation`, `size` and `crc32c`. A failed condition gives `conflict`.
An unconfirmed write gives `unknown`. Both exit with status 1.
See [GCS uploads](uploads.md#google-cloud-storage) for limits and recovery.

### S3 options

```sh
# AWS: CRC-64/NVME end to end by default
blob-beam put ./x.parquet s3://my-bucket/data/x.parquet

# only create; if the key exists nothing is written and the exit status is 1
blob-beam put ./x.parquet s3://my-bucket/data/x.parquet --if-absent --meta run=2026-12-01 --json

# only replace a known version
blob-beam put ./x.parquet s3://my-bucket/data/x.parquet --if-match '"3858f62230ac3c915f300c664312c11f-9"'

# R2 (no checksum by default; --checksum crc64nvme to ask for it), sized for a slow link
blob-beam put ./x.bin s3://bucket/x.bin --endpoint-url https://<account>.r2.cloudflarestorage.com \
  --region auto --part-size 16MiB --memory 512MiB
```

| Flag | Default | Meaning |
|---|---|---|
| `--if-absent` | off | `If-None-Match: *` on the `PutObject` or `CompleteMultipartUpload` |
| `--if-match <etag>` | off | `If-Match`; quotes are added when missing |
| `--skip-existing checksum` | off | HEAD first and skip the upload when the object already holds the file's bytes ([details](uploads.md#skipping-objects-already-stored)) |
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
[Streams and growing files](uploads.md#streams-and-growing-files)). GCS uses the same conditions as a file and fixed 8 MiB resumable chunks. On S3, without `--size-hint` the stream may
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
For GCS, `size` uses a JSON or gRPC listing. `checksum` checks size, requested metadata and full
CRC32C. A miss permits replacement. Use `--if-absent` to protect existing objects.
The following table describes S3.

| Flag | Default | Meaning |
|---|---|---|
| `--skip-existing size` | off | one `ListObjectsV2` of the prefix; skip files whose remote size matches |
| `--skip-existing checksum` | off | one `HeadObject` per file; skip files the object already holds byte for byte, by size and full-object CRC-64/NVME ([details](uploads.md#skipping-objects-already-stored)); conflicts with `--if-absent` |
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

### Open uploads with `uploads`

`uploads ls` is an alias for `uploads list`. Use the same `--state-dir` as the writer.

```sh
blob-beam uploads ls gs://my-bucket/data/ --json
blob-beam uploads abort gs://my-bucket/data/ --older-than 24h
blob-beam uploads abort gs://my-bucket/ --key data/x.parquet --include-journaled
```

GCS lists XML uploads and local cleanup work under the destination key.
`remote_xml` has a matching fingerprint. `local_staged` includes temporary
objects that need cleanup. `unclaimed` has no matching local fingerprint.
`initiating` means the journal has no creation reply. `local_direct` has
no matching open upload in this listing. `unknown` needs reconciliation.
Use `--gcs-transport http` to list or abort uploads, including inactive
gRPC shard journals. Select the destination prefix and the writer's state
directory. The command skips a publication with an unknown result.
GCS rejects `--show-ids`. The output contains a fingerprint or journal name.

A bucket root requires an exact `--key` for abort. Narrow the prefix and age
to avoid stopping other users' open XML uploads. By default, abort keeps
journaled work. Even with `--include-journaled`, a locked writer or uncertain
destination commit is protected. See [recovery](uploads.md#google-cloud-storage).

#### S3 multipart administration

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
  any name collides with another's working file or uses one as a directory (names compare
  without regard to case, as on a case-insensitive file system such as macOS's APFS), or if
  any existing component under the output directory is a symlink. The output directory itself may be a
  symlink.
- **Downloads.** Every file is downloaded as [downloads.md](downloads.md) describes and checked with BLAKE3.
  `ASSEMBLE` (`<whole blake3>  <base>  <parts>`, at most 64 MiB) is fetched and checked
  first.
- **Joins.** `<base>.part-0000..N` are downloaded straight into `<base>.blob-beam.part` and
  checked against the whole file's BLAKE3 (see [Many files](downloads.md#many-files)). With
  `--keep-parts`, or when a part is already on disk, the parts are downloaded as files and
  copied into a locked `<base>.blob-beam.partial`, which is hashed, checked and renamed to
  `<base>`. Downloaded parts are removed unless `--keep-parts`, and only after every join has
  succeeded. A part is skipped only
  when every joined file that reads it is already in place and checked (see `--no-verify`
  below).
- **Reruns.** A failed pull keeps the good files. Rerunning resumes the rest, including chunks
  of partly downloaded files.
- **`--no-verify`.** This skips the BLAKE3 hashing of files and joins, when speed matters more
  than the check.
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
A given `size` must match the remote size. A manifest can mix `gs://`, `s3://`, and HTTPS
sources in one join. `--no-verify` skips manifest digests and keeps GCS CRC32C checks.

## S3 and GCS prefixes with `sync`

```sh
blob-beam sync gs://my-bucket/run7/ /data/run7 --suffix .bin --max-files 100
blob-beam sync s3://pmc-oa-opendata/ /data/pmc --no-sign-request --suffix .xml --max-files 1000 --file-concurrency 16
blob-beam sync s3://bucket/run7/ /data/run7 --endpoint-url https://<acct>.r2.cloudflarestorage.com --region auto
blob-beam sync s3://bucket/ /data/x --keys-file keys.txt     # full keys, one per line, '#' comments
```

- A prefix names a directory (`run7` means `run7/`). Use `--keys-file` to supply full keys
  without listing the bucket.
  - GCS JSON and gRPC listings supply size, generation and CRC32C. The download fails if the
    listed generation changes. An empty page with a next token continues the listing.
  - S3 uses `ListObjectsV2`. Every page must close `</ListBucketResult>` and say `<IsTruncated>` `true` or `false`, and
    every object must have a `Key` and a `Size`, so a cut-off body never passes for the last
    page.
  - A continuation token seen before, or a key outside the prefix, fails the listing instead
    of looping or reading another listing.
  - With `--max-files`, listing stops once that many keys passing `--suffix` are in. Listings
    come in key order, the same order `--max-files` picks from.
- The command skips directory markers (keys ending in `/`). S3 can skip a file of the
  same size unless you use `--force`. GCS downloads the file again.
- **Unsafe keys.** A key that is not a safe relative path below the prefix fails the run.
- **Concurrency.** Large files download `--file-concurrency` (4) at a time and small ones
  `--small-streams` (64) at a time over one shared connection pool (see
  [Many files](downloads.md#many-files)). Listed sizes are known, so small files take one `GET` each
  (keys from `--keys-file` are probed first).

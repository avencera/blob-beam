# Development

## Commands

```sh
just check         # fmt, clippy and tests for default, --no-default-features and --all-features, and lib-deps (no CLI crates in library builds, no blake3 mmap without the mmap feature)
just bench-upload  # local upload harness: per-file schedule vs the global scheduler
just bench-download # local bulk download harness against a rate-limited range server
just bench-dns-pool # system resolution vs the DNS pool against a local multi-VIP mock
just package       # the crate as crates.io receives it, built as a dependency with and without cli and http2
just doc           # the docs.rs build, with rustdoc warnings as errors
```

## Cloud Storage writes

Run `cargo test --locked --test e2e gcs_write` for the loopback tests. They bind a
test credential provider to the emulator. The ordinary read emulator stays unsigned.

Run `cargo test --locked --test e2e gcs_mpu` for multipart recovery and compose.
The restart test uses a sparse file and sends 1,001 parts over loopback.
For the ignored live test, provision an empty regional STANDARD bucket named
`bbgcs-pr4-<12 hex digits>-data` with uniform access, public access prevention
and soft delete disabled. Set `BB_GCS_MPU_BUCKET` to its name and
`GOOGLE_OAUTH_ACCESS_TOKEN` to a Google OAuth token. The test writes
`direct`, `race`, `open` and temporary sources. Use an exit trap to abort
remaining XML uploads and delete the objects and bucket.

```sh
cargo test --locked --test e2e gcs_mpu::live_xml_compose_and_abort -- --ignored --exact --nocapture
```

The ignored `live_resumable_finalization_barriers` test needs an authenticated
gcloud CLI and a disposable bucket named `bbgcs-<12 hex digits>-data`.
Set `CLOUDSDK_CORE_PROJECT` to the project ID, `BB_GCS_RACE_BUCKET` to the bucket
name and `GOOGLE_OAUTH_ACCESS_TOKEN` to a Google OAuth token. The test writes
two objects with a random prefix. Remove the bucket and its contents on exit.

```sh
cargo test --locked --test e2e gcs_write::live_resumable_finalization_barriers -- --ignored --exact --nocapture
```

On December 11, 2026, the live test passed both conditions in a regional
STANDARD bucket. After GCS acknowledged 8 MiB with 308, a competing write
created the first key or replaced the second. Both final PUTs returned 412.
Both competing generations and their bytes remained intact. This permits
direct conditional resumable uploads.

## Benchmarks

`just bench-upload` runs the `#[ignore]`d harness in `tests/bench_upload.rs` against an
in-process HTTP/1.1 sink S3 server capped at 100 MB/s per connection with 25 ms fixed request
latency, using a deterministic ~2.7 GiB synthetic tree (3 split files, 6 large, 8 medium,
2,000 small) written to a disk-backed scratch dir under
`$HOME/.cache/blob-beam-bench` (cleaned up on exit). It verifies every uploaded object
byte-for-byte via per-part BLAKE3 and CRC-64/NVME, prints end-to-end GB/s, objects/s and the
active-stream decile timeline for both the global scheduler and a simple per-file schedule
(8 parts per object, one file's split objects in series), and writes Markdown/JSON reports to
`_scratch/bench-upload/` (override with `BLOB_BEAM_BENCH_OUT`).

`bench/` holds the real-S3 benchmark: the `s3-bench` example (`examples/s3_bench/`) writes a
155 GiB synthetic tree and uploads it with and without BLAKE3 metadata digests,
on an AWS Spot machine with an NVMe instance store. `bench/README.md` says how to build, dry-run and run it,
and `bench/RESULTS-UPLOAD.md` has the upload numbers.

`just bench-download` runs the `#[ignore]`d harness in `tests/bench_download.rs`: an
in-process range server capped per connection (400 Mbit/s and 10 ms per request by default)
serves a ~19 GiB synthetic tree (3 split files, 6 large files, 9,000 small ones) to
`run_bulk`, and the harness reports GiB/s, user and system CPU, page faults, peak RSS and the
small-file tail as one JSON line per run. `BLOB_BEAM_DL_BENCH_*` variables set its shape
(`SCALE_DIV`, `SMALL_FILES`), digest (`none` or `blake3`), joins, known or probed sizes, the
write mode and the connection counts; `bench/RESULTS-DOWNLOAD.md` has the numbers, including real S3 at 100 Gbps.

`just bench-dns-pool` runs the `#[ignore]`d harness in `tests/bench_dns_pool.rs`: one host name
in front of in-process front ends ("VIPs"), each with a bandwidth ceiling shared by its
connections and a per-connection ceiling, one VIP throttled far below the rest, and the same
`GET` workload pulled with the system order and with the pool. The upstream answers either with
a random subset in random order per lookup (`rotating`, like a resolver that does not cache) or
with the same list every time (`fixed`, like a caching stub). `DNS_BENCH_*` variables set the
shape, and each run is appended as a JSON line to `_scratch/dns-pool-bench/runs.jsonl`.

## Releases

Changes are listed in `CHANGELOG.md`. Pushing a `vX.Y.Z` tag publishes that version to
crates.io and as a GitHub release; `.github/workflows/package.yml` has the steps.

## Tests

The tests are unit tests plus in-process HTTP/1.1 servers (`tests/e2e/`): a generic object
server, a mock S3 (`PutObject`, the multipart verbs and `HeadObject`, with SigV4 and
CRC-64/NVME checked from the wire), and a mock Google token endpoint and metadata server
(JWT signatures checked against the test key). The suite covers:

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
- GCS XML and JSON reads through an unsigned loopback emulator, including empty listing
  pages, repeated tokens, exact-generation metadata, mixed joins, stored gzip with chunked
  responses, interrupted transfers, changed generations and CRC32C failures on both
  whole and ranged downloads. Run these tests with `cargo test --test e2e gcs_read`.
- GCS auth: application default credentials order, service account JWTs and refresh-token
  grants, unsigned requests, backoff and recovery after a metadata server disconnect,
  successful and failed refreshes shared by 100 callers, delayed and concurrent `401`
  responses during refresh, cancellation, expired replies, unsigned recovery after loss of
  the default service account, delayed refusals during unsigned access, one retry after a
  `401` on reads and writes (including a
  rejection before the upload body arrives), and no key, token or secret in any error
  or CLI output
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
- the DNS pool: connections spread round-robin over several servers behind one host name
  (where the system order piles them on the first), a `503` moving new connections off its
  address, a max connection age moving a keep-alive transport onto fresh addresses, and (unit
  tests) TTL refresh bounds, IPv4/IPv6 order, single-address hosts, eviction, failed and
  cancelled refreshes
- SigV4 for a `PUT` with metadata and a checksum against botocore
  (`tests/fixtures/sigv4-put-vector.py`), and CRC-64/NVME against the catalogue check value
  and a bitwise reference

`tests/fixtures/` holds a test-only RSA key and the query an OpenSSL pipeline signs with it
(see `tests/fixtures/README.md`).

# Development

## Commands

```sh
just check         # formatting, lint, feature tests and dependency boundaries
just bench-upload  # local upload harness: per-file schedule vs the global scheduler
just bench-download # local bulk download harness against a rate-limited range server
just bench-dns-pool # system resolution vs the DNS pool against a local multi-VIP mock
just package       # the crate as crates.io receives it, built as a dependency with six feature combinations
just doc           # the docs.rs build, with rustdoc warnings as errors
```

## Cloud Storage acceptance tests

Run `cargo test --locked --test e2e gcs_grpc::shards` for the loopback
tests of publication, restart, cleanup and policy fallback. No credentials
are required. The three `gcs_live` tests are ignored by default. Keep
cloud credentials out of CI.

The live tests require a disposable Linux Compute Engine VM and a same-region
STANDARD bucket with soft delete disabled. The tests check the project, VM
name, bucket and attached account against `BB_GCS_GCE_RUN` and the metadata
service. Set `BB_GCS_CLI` to the absolute path of the release CLI on the VM.
Run the prebuilt test executable once per route in a writable directory
with gcloud installed. The controller owns the bucket, account, VM and disk
and must remove them after the tests.

```sh
./acceptance --ignored --exact gcs_live::http
GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true ./acceptance --ignored --exact gcs_live::tls
env -u GOOGLE_CLOUD_DISABLE_DIRECT_PATH ./acceptance --ignored --exact gcs_live::direct
```

Each test checks boundary sizes, CLI and library transfers, restart, checksum
skip and concurrent conditions. It uses gcloud to check stored data and
metadata. The HTTP test also checks XML administration. The gRPC tests use
`ReadObject` for range reads.

## Storage v2 transport tests

`cargo test --locked --lib gcs::direct` checks ALTS admission, token isolation,
the handshake relay and authenticated records. The record tests use synthetic
keys and [grpc-go test vectors](https://github.com/grpc/grpc-go/tree/f3c26c55/credentials/alts/internal/conn).
`cargo test --locked --test e2e gcs_alts::` runs a local handshaker and a
fragmented HTTP/2 storage service. These tests need no cloud account.

The private ALTS transport requires the attached VM account, the default GCE
metadata service, a matching region and a trusted peer identity. A metadata
host override makes the route ineligible. Storage calls on this transport use
a separate token cache for `transport=alts`. If the token request fails, the
caller must discard the route and acquire ordinary credentials for TLS.
The client sends the Storage target name to the GCE handshaker. The captured
configuration supplies no account list. As in grpc-go, the client uses the
service identity from the authenticated handshake and checks the peer network.

### DirectPath discovery

The private protobuf definitions follow Envoy go-control-plane `9c4befd3c419`
and grpc-go `f3c26c55`. Both control services use TLS with ordinary credentials.

| Service or message | Wire fields |
|---|---|
| `/envoy.service.discovery.v3.AggregatedDiscoveryService/StreamAggregatedResources` | Request version 1, node 2, names 3, type 4, nonce 5, error 6. Response version 1, resources 2, type 4, nonce 5 |
| Listener and HTTP connection manager | API listener 19, RDS 3 or inline routes 4, HTTP filters 5. Route plugins 12, action plugin 37 |
| Cluster | Type 2, EDS config 3, circuit breakers 10, DNS assignment 33, load balancing 41, load reporting server 42 |
| Endpoint assignment | Groups 2, group endpoints 2, weight 3, priority 5, endpoint health 2. Resource wrapper TTL 6 |
| Locality and endpoint policies | Child policy 1, weight expiration 4. ORCA CPU 1, request rate 6, error rate 7, application utilization 9 |
| `/grpc.lookup.v1.RouteLookupService/RouteLookup` | Request target type 3, keys 4, reason 5, stale header 6. Response header 2, targets 3 |
| Route lookup config | gRPC builders 2, service 3, timeout 4, max age 5, stale age 6, cache limit 7, default 9 |

ADS connects to `directpath-pa.googleapis.com:443`. The xdstp resource authority
is `traffic-director-c2p.xds.googleapis.com`. The client accepts the captured
inline or RDS route with empty HTTPFault and Router filters, EDS with locality
and client-side weighted round robin or round robin, and the Storage DNS fallback.
It accepts v3 self load reporting configuration without starting a reporting stream.
Unsupported policy messages cause a negative acknowledgment. TLS fallback always
uses `storage.googleapis.com:443`. Only ALTS requests receive lookup header data.

The client caches the VM zone per credential. It caches bucket locations for
five minutes. After a discovery timeout or a rejected ALTS credential, preferred
modes use TLS for that bucket for 30 seconds. Strict mode can try DirectPath
again immediately. Each process selects a stable subset of healthy peers per
locality to reuse connections across endpoint updates. A failed peer can be
replaced from the rest of the assignment.

Run `cargo test --lib gcs::direct` for captured discovery, lookup and local
TLS and ALTS storage tests. `cargo test --test e2e gcs_direct::` checks public
route selection. The ignored `gce_data` test requires an isolated GCE run with
a temporary bucket and attached account. Run it first with strict DirectPath
and then with `GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true` on the same VM. Compare
`Transport::gcs_routes()` with the independently downloaded bytes and CRC32C.
The `blob_beam::directpath` debug log reports discovery stages and numeric
RPC status codes. If the proof fails, its JSON file includes the last test
stage, route counters and up to 48 of these events.

## Storage v2 over TLS

`PROTOC=/nonexistent just check` tests the checked-in wire types. The default
features are `cli` and `gcs-grpc`. `just lib-deps` and `just package` check library,
HTTP/2 library, gRPC library and CLI-only builds. The packaged consumers also
cover defaults and all features. CI runs local tests without cloud credentials.

The wire inventory follows [googleapis b958589](https://github.com/googleapis/googleapis/blob/b958589/google/storage/v2/storage.proto).
Use the prefix `/google.storage.v2.Storage/` for each method below. The numbers
are protobuf field numbers.

| Method | Request and reply fields used for integrity and routing |
|---|---|
| GetObject | bucket 1, object 2, generation 3, optional guard 4 |
| ListObjects | parent 1, size 2, token 3, prefix 6. Objects 1 and next token 3 |
| ReadObject | generation 3, offset 4, limit 5, guard 6. Data 1, checksums 2, range 3, metadata 4 |
| BidiReadObject | spec 1 with handle 13 and routing token 14, ranges 8. Metadata 4, ranges 6, handle 7 |
| BidiWriteObject | ID 1 or spec 2, offset 3, data 4, checksums 6, lookup 7, flush 8, finish 9 |
| StartResumableWrite | spec 1 with resource 1, optional guard 3 and size 8. ID 1 |
| QueryWriteStatus, CancelResumableWrite | ID 1. Query and write return persisted size 1 or resource 2 |
| GetBucket | name 1. Class 7, hold 14, versioning 17, encryption 20, retention 22, Autoclass 28, soft delete 31, hierarchy 32, object retention 33 |
| ComposeObject | destination 1, sources 2, optional guard 4, checksums 10, delete sources 11 |
| DeleteObject | bucket 1, object 2, generation 4. Omit live generation guard 5 when deleting a specific revision |

`Object` has name 1, bucket 2, generation 3, size 6, checksums 16 and metadata 22.
CRC32C is optional fixed32 at field 1 in `ObjectChecksums` and 2 in `ChecksummedData`.
An absent generation guard allows replacement. A present zero requires absence.
`google.rpc.Status` carries code 1 and repeated details 3. Decode only the known
`type.googleapis.com/google.storage.v2.` details `BidiReadObjectRedirectedError`,
`BidiWriteObjectRedirectedError` and `BidiReadObjectError`, and
`type.googleapis.com/google.rpc.ErrorInfo`. Bidirectional calls use the literal
bucket resource in `x-goog-request-params`. Other methods escape the slashes.
Always escape a routing token.

The opt-in tests require gcloud, `CLOUDSDK_CORE_PROJECT` and `BB_GCS_GRPC_BUCKET`.
Use an empty regional STANDARD bucket named `bbgcs-<12 hex digits>-pr5` with
uniform bucket-level access, public access prevention, soft delete disabled,
Object Versioning disabled, and no retention policy, object retention, default
event-based hold, Autoclass, customer-managed encryption, or hierarchical
namespace (every check in `gcs_staging_compatible` must pass):

```sh
gcloud storage buckets create "gs://$BB_GCS_GRPC_BUCKET" \
  --location=us-central1 --default-storage-class=STANDARD \
  --uniform-bucket-level-access --public-access-prevention --soft-delete-duration=0
```

Arrange to delete the objects and bucket on exit.

```sh
cargo test --locked --test e2e gcs_grpc::live:: -- --ignored --nocapture --test-threads=1
```

On December 11, 2026, in us-central1, TLS `ReadObject` verified 9 bytes and
8,388,609 bytes. The latter used parallel ranges. `BidiReadObject` returned
`PermissionDenied` with “The BidiReadObject RPC is not yet available for general
use, or for bucket (<bucket>) or its project.” This restriction applies to the
tested bucket and project. The test resumed a write at byte 262,144 after an
interruption. For both direct and resumable writes, a competing creation or
replacement caused `FailedPrecondition` at finish. All four competing generations
and their bytes survived.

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

# Changelog

All notable changes to blob-beam are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- `install.sh` checks the SHA-256 checksum and installs the binary to `~/.local/bin`.
  Use `--version` to select a release or `--install-dir` to change the destination.
- Each archive has a separate `.sha256` file.

### Changed

- Linux binaries now require glibc 2.28 or newer, down from 2.35.
- Release archive names now include the version, as in `blob-beam-vX.Y.Z-<target>.tar.gz`.

### Fixed

- Periodic checkpoints discard invalid GCS segments even if other ranges finish late.
- HTTP downloads no longer use malformed entity tags such as `*` to pin ranges.
- `ByteRange::new` rejects the one inclusive range whose length exceeds `u64::MAX`.

## [0.7.0] - 2026-12-12

### Added

- Added `cargo binstall blob-beam` support (`[package.metadata.binstall]` in `Cargo.toml`) and
  release workflow jobs to build, verify (including a Linux glibc 2.35 ceiling check), and attach
  prebuilt `blob-beam` CLI archives (plus `SHA256SUMS.txt`) for `x86_64-unknown-linux-gnu`,
  `aarch64-unknown-linux-gnu`, `aarch64-apple-darwin`, and `x86_64-apple-darwin` to GitHub
  releases.
- Added `Fetcher::download_to_sink` for parallel ranged downloads into caller-owned memory with
  no file system I/O, for GPU weight loaders and in-memory pipelines. A `RangeSink` gets
  `prepare(ObjectLen)` with the exact length before any write, then concurrent
  `write_at(offset, Bytes)` calls with the network buffers themselves and natural
  backpressure. The download keeps the file path's `ETag` and GCS generation pinning,
  mid-range retries, connection budget, BLAKE3 subtree hashing (on the blocking pool, without
  read-back) and GCS CRC32C checks. `SinkVerification` accepts no digest or a BLAKE3 only.
  `BytesSink` assembles an object in one striped allocation and returns it as `Bytes` without
  a copy. `s3-bench download` adds `--sink memory` (counting ceiling, reaching 10.51–10.70 GiB/s
  on 100 Gbps GCS) and `--sink bytes` / `--retain-bytes` (full-object `BytesSink` loading with
  BLAKE3 verification, reaching 9.56–9.74 GiB/s per-object and 8.49–8.91 GiB/s holding all
  53.92 GiB live in RAM simultaneously), and `steady` accepts their in-process BLAKE3 checks in
  place of `check-download`.
- `WriteMode::Mmap` and `--write-mode mmap` (also in `s3-bench download`): opt-in mapped writes for
  ranged downloads into Linux tmpfs, reaching 8.50–8.52 GiB/s on 100 Gbps GCS (1.51×–2.15×
  same-VM `gcloud storage`). Range workers coalesce received bytes into bounded 512 KiB
  pool buffers and copy them into a shared mapping of the locked part file across cores on the
  blocking pool, instead of `pwrite`, whose per-inode write lock caps one tmpfs file at about
  2.2 GiB/s. It falls back to buffered writes off tmpfs, on other OSes, and when tmpfs lacks room
  for concurrent mapped and buffered downloads (plus checkpoint files) in this process plus 64 MiB.
  Another process exhausting the tmpfs mid-download can crash the process with `SIGBUS`.
  `DownloadReport::write_mode` reports `mmap` when it was used.

## [0.6.1] - 2026-12-12

### Changed

- Scaled GCS gRPC transport pools up to 32 channels (8 streams per channel) and up to 32 control
  permits with `TransportConfig::connections`, propagated the channel budget into DirectPath
  routing, configured 16 MiB stream / 64 MiB connection HTTP/2 flow-control windows on ALTS
  channels, and read ALTS ciphertext directly into `BytesMut` spare capacity without a per-read
  16 KiB stack copy.
- Streamed each parallel gRPC upload shard over a single persistent `BidiWriteObject` RPC (cutting
  154 GiB large-set data RPCs from 19,727 to 374) with `QueryWriteStatus` resume, throttled shard
  journal checkpoints by `checkpoint_interval`, parallelized shard cleanup, and skipped redundant
  `HEAD` calls when shard proof already pins the owned generation.
- Bounded concurrent in-flight GCS XML multipart part buffers across open uploads in a bulk plan
  via a shared large-lane part-reader budget (`connections + ceil(connections / 4)`), reducing
  100 Gbps peak upload RSS from 49.3 GiB to 15.85 GiB while raising 8-SSD upload throughput to
  4.81 GiB/s median (8.19 GiB/s / 97.43 Gbps 10–90% steady in `tmpfs`).
- Added `--write-buffer` (default `2MiB`) to `s3-bench download` for disk write-coalescing sweeps.
- Replaced contended concurrent buffered `pwrite` tasks with a self-draining per-file blocking
  `BufferedQueue` (ascending-offset drain, 512 KiB L2/L3-hot buffer cap, 8 MiB per-file write-ahead
  budget, and inline hardware CRC32C when BLAKE3 is not requested) plus work-conserving max-min
  fair connection sharing (`LaneShare`) across concurrent large files in `run_bulk`. On 100 Gbps
  GCP `tmpfs` downloads (53.92 GiB), throughput rose from 3.49 GiB/s to 5.45 GiB/s on DirectPath
  ALTS (5.38 GiB/s repeat) and 5.12–5.32 GiB/s on HTTP (beating same-VM `gcloud storage` at
  4.90 GiB/s) while cutting kernel `sys` time 5.9×–7.5× and HTTP peak RSS over 2×.

### Fixed

- Recovered ambiguous GCS single-object `PUT` transient errors (`5xx`, `408`, and transport drops)
  by inspecting destination state first and retrying with backoff when safe under the write
  precondition (`Unconditional`, `IfAbsent` on `404`, or `IfGenerationMatch` when the expected
  generation is unchanged), resolving `has_unsettled()` failures on 9,213-file `Auto` full-tree
  uploads.

## [0.6.0] - 2026-12-12

### Added

- Generation-pinned, CRC32C-verified Google Cloud Storage (`gs://`) downloads (`get`, `manifest`)
  with generation-checked resume, unsigned fallback when no credentials are present, and native
  `gs://` prefix support in `sync`.
- Native Google Cloud Storage uploads (`put`, `put -`, `put-tree`) with CRC32C verification,
  optional BLAKE3 reporting, conditional writes (`--if-absent`, `--if-generation-match`),
  `--skip-existing checksum` using full-object CRC32C without requiring MD5, XML multipart
  uploads, guarded compose, durable upload journals, and `uploads list`/`abort`.
- Pure-Rust Google Application Default Credentials (`gcs_auth::GcsTokenProvider` and `GcsAuth`):
  static bearer tokens (`--bearer-token`, `GOOGLE_OAUTH_ACCESS_TOKEN`), service account keys and
  `authorized_user` JSON files (`GOOGLE_APPLICATION_CREDENTIALS`, gcloud's
  `application_default_credentials.json`), and the GCE/GKE metadata server with shared cached
  tokens, proactive refresh, and one-shot `401` retry. `get` and `manifest` print where the
  credentials came from unless `-q` is given.
- Default-on `gcs-grpc` feature (disabled cleanly with `default-features = false`) adding
  pure-Rust `google.storage.v2` gRPC transfers over TLS, pure-Rust ALTS (`ALTSRP_GCM_AES128_REKEY`)
  with DirectPath (`google-c2p` ADS, RLS, and weighted locality routing), and parallel gRPC
  staged-shard uploads (up to 32 shards published atomically via guarded compose, configured with
  `--gcs-shard-size` or `UploadConfig::gcs_shard_size`).
- `--gcs-transport` (`TransportConfig::gcs_transport: GcsTransportMode`): `auto` uses HTTP
  (including on Compute Engine, based on 50 Gbps and 100 Gbps benchmarks in
  `bench/RESULTS-GCS.md`); `grpc`, `grpc-tls`, `grpc-direct` (`grpc-directpath`), `grpc-bidi`,
  and `http` select a transport explicitly.

### Changed

- Breaking: `UploadJob`, `WriterJob`, and `GrowingJob` now take `target: UploadTarget`
  (`UploadTarget::s3(target, overwrite)` or `UploadTarget::gcs(target, policy)`) instead of
  separate S3 target and overwrite fields.
- Breaking: `Uploader::head` takes `ObjectTarget` and returns `ObjectReply<ObjectInfo>`
  (`ObjectInfo::S3` or `ObjectInfo::Gcs`); `Uploader::delete_object` takes
  `impl Into<DeleteTarget>` (existing `&S3ObjectTarget` callers continue to convert).
  `Uploader::list_objects` is now generic over `B: ListBucket` and returns `Vec<B::Entry>`.
- Breaking: `UploadOutcome` adds `GcsUploaded { receipt, confirmed_by }` and
  `GcsSkipped { receipt }`; `UploadMethod` adds `Resumable`, `Sharded`, and `Composed`.
- Breaking: `UploadConfig` adds `gcs_shard_size` and `gcs_sidecars` (use
  `..UploadConfig::new(state_dir)` or populate the new fields); `TransportConfig` adds
  `gcs_transport` (use `..TransportConfig::default()` or set it).
- Breaking: `Provider` adds `Provider::Gcs`; `S3ObjectTarget::provider` is now `S3Provider`,
  which also owns `detect` and `conditional_writes`.
- Breaking: `PreparedUpload::checksum()`, `GrowingUpload::checksum()`, and
  `UploadReport::checksum` now use `UploadChecksum` instead of `ChecksumMode`.
- Breaking: `RemoteObject` is now opaque with `url()`, `auth()`, and `coding()` accessors and a
  `RemoteObject::http(..)` constructor.
- Breaking: `sync::list_objects` takes `&PrefixUrl` instead of `&S3PrefixUrl`, and
  `sync::ListedObject` is now an enum (`Key` / `Listed`).
- Breaking: `state::SourceRecord`'s `validator` field is now `version: SourceVersion<GcsRecord>`
  (existing on-disk state files remain readable via serde alias).
- Breaking: `SourceResolver::gcs_token` is now `SourceResolver::gcs_auth: GcsAuth`,
  `Auth::Bearer` holds `gcs_auth::BearerAuth`, `BearerToken::new` is now `BearerToken::parse`,
  and `WriteResponse` adds `token_error: Option<gcs_auth::TokenError>`.
- `--no-sign-request` also sends `gs://` requests unsigned. XML multipart `uploads list`/`abort`
  requires HTTP and returns `gcs::HttpOnlyAdministration` under explicit gRPC modes.

## [0.5.0] - 2026-12-07

### Added

- An opt-in `mmap` feature (off by default) that hashes a whole file for its BLAKE3 through a
  memory map, about 1.5 times as fast from page cache, for hosts where mapping large files is
  safe.
- `Uploader::list_objects(&bucket, prefix, limit)`: a signed, retried `ListObjectsV2` listing
  of the keys that start with any prefix (`runs/r1/` or `runs/r1/a.bin.part-`), as
  `s3proto::BucketObject`s with key, size, and the ETag and last-modified time when listed.
  It follows continuation tokens to the end or until `limit` objects are in, asking each page
  for no more than the limit still needs. A `403` or `404` fails at once with a `StatusError`
  in the report; a cut-off page, an empty key, keys encoded without being asked for, a key
  outside the prefix, or a repeated continuation token fails the listing.
- `s3proto::parse_list_objects` and `ListObjectsPage`, the strict `ListObjectsV2` page parser
  that `sync::list_objects` and `Uploader::list_objects` share.

- A rotating DNS pool, opt-in with `--dns-pool` or `TransportConfig::dns =
  DnsMode::Pool(..)`: each host's distinct addresses from several lookups accumulate in a
  bounded pool (`--dns-pool-size`, 32), refreshed after `--dns-refresh` (10 s) or a reported
  TTL in the background, and each new connection starts one address further round it. An
  address that answered `5xx` or stalled a body goes last in new connections' attempts to that
  host for 30 seconds; when every address is cooling (a single-address host after a `5xx`),
  new connections still use them.
- `--max-connection-age` (`TransportConfig::max_connection_age`): replaces the HTTP client's
  connection pool once it is that old, so long-lived transports reconnect onto fresh
  addresses.
- `Transport::with_lookup` and the `dns::HostLookup` trait, for a custom resolver such as a
  TTL-aware DNS client.

### Changed

- Breaking: `TransportConfig` has two new fields, `dns` and `max_connection_age`; a struct
  literal needs them or `..TransportConfig::default()`.
- BLAKE3 file hashing (`digest::blake3_file`, and the read-back check of a download that
  cannot use its chunk hashes) no longer memory-maps the file by default. It reads 4 MiB
  chunks positionally on up to 32 threads, each hashed on the thread that read it, so it holds
  at most 128 MiB of buffers per file however large, a file truncated mid-hash is a read error
  rather than a `SIGBUS`, and it never waits on rayon's pool, so it is safe to call from
  inside a rayon task. blake3 is built without its `mmap` feature unless blob-beam's opt-in
  `mmap` feature asks. On a 4 GiB file (24 cores, NVMe) it reads from disk as fast as a
  mapped hash (0.87 s against 0.96 s for `b3sum`) and hashes from page cache at about two
  thirds of its speed (0.23 s against 0.15 s).
- `digest::blake3_file` and `digest::sha256_file` refuse anything but a regular file, so a
  FIFO fails at once instead of blocking the open until something writes to it.
- `bulk::check_layout`, and so every `manifest`, `sync` and `pull-stage` run, compares names
  without regard to case: two names that differ only in case, or a file whose directory
  matches another file in another case (`Dir` and `dir/x`), are refused on every host, since
  on a case-insensitive file system (macOS's APFS by default) they are the same file.
- Breaking: `S3Endpoint::list_url` takes the prefix as any `&str` (not only an `S3Prefix`)
  and an optional `max-keys`.
- Breaking: `sync::parse_list_page` and `sync::ListPage` are replaced by
  `s3proto::parse_list_objects` and `s3proto::ListObjectsPage`. A listed object must now have
  a `Size`, and a `sync` listing that names a key outside its prefix fails while listing.
- `put-tree --skip-existing size` lists through `Uploader::list_objects`.

## [0.4.1] - 2026-12-02

### Fixed

- A resumed download checked against a BLAKE3 no longer trusts the chunk hashes in its resume
  state. 0.3.0 and 0.4.0 merged the saved hashes of finished chunks without reading them, so a
  byte changed in `<dest>.blob-beam.part` between runs passed the check and was renamed onto
  the destination. A resumed BLAKE3 download whose chunks are subtrees of the file's tree now
  reads every finished chunk back from disk and hashes it again before fetching the rest; a
  chunk that no longer matches its saved hash is fetched again, and a chunk with no saved hash
  (a version 2 state) is judged by the file's BLAKE3, which fails closed and removes the part
  file and its state. Fresh downloads with such chunks still hash them in memory with no extra
  read. Other digest-checked downloads (SHA-256, a whole-body response, or a joined file whose
  parts are not whole chunks) read the whole file back, as before.

## [0.4.0] - 2026-12-02

### Added

- `ObjectReply` (`Found`, `Missing` for `404`, `Forbidden` for `403`) and `StatusError`, the
  status, redacted URL and message of a failed request. When a status fails a read,
  `Uploader::head`, `Uploader::delete_object` or `WriteResponse::into_error`, the
  `eyre::Report` now holds a `StatusError`, so `downcast_ref::<StatusError>()` gives the status
  without matching on the message. Redirects, and `408`, `429` and `5xx` once retries run out,
  still end as text.
- `Uploader::delete_object`: a `DeleteObject` with transient failures retried. A
  `404 NoSuchKey` counts as deleted. Retries are unconditional, so one after a lost reply can
  delete an object another writer put at the key in between.
- The bucket-region hint in an error message is kept only when the `x-amz-bucket-region`
  header looks like a region.
- `blob_beam::retry::retry` is public, along with `GaveUp` (which converts into
  `eyre::Report`), `RetryNotice`, `AttemptError::transient` and `AttemptError::fatal`, so
  callers can retry their own `Transport::send_write` requests.

### Changed

- `Fetcher::fetch_bytes` returns `ObjectReply<Bytes>` and `Uploader::head` returns
  `ObjectReply<RemoteObjectInfo>`, so a `404` and a `403` (which S3 also sends for a missing key
  under a prefix-scoped `s3:ListBucket` grant) are typed instead of errors whose text the
  caller had to match. Neither is retried. `ObjectReply::into_found` restores the old
  `fetch_bytes` behavior, and `ObjectReply::into_option` the old `head` behavior.

## [0.3.0] - 2026-12-02

### Added

- `Overwrite::IfChecksumDiffers` and `--skip-existing checksum` on `put` and `put-tree`: one
  checksum-mode `HeadObject` before the upload, and when the stored object has the source's
  size, a full-object CRC-64/NVME and the upload's metadata, one read of the source (with any
  BLAKE3 report hashed in the same pass) decides whether to skip it. A skipped object is
  `UploadOutcome::Skipped` with exact `UploadReport::blake3` and whole-file BLAKE3 reports,
  also for split files mixing skipped and uploaded ranges. A missing object, another size or
  a store that keeps no CRC-64/NVME uploads without a comparison read, and the hash of a
  `ContentDigest::Metadata` digest takes the CRC in the same pass, so a skip reads the file
  once (unless a whole-file BLAKE3 report needs another pass). CRC-64/NVME guards against accidental mismatches and partial writes, not against
  someone with write access to the bucket. Streams and growing files refuse the mode.
- `UploadOutcome::holds_source`, `BulkUploadReport::already_stored` and
  `UploadEvent::Comparing`.
- A real-S3 download benchmark: `s3-bench download` fetches a staged prefix as `get`, `sync`
  or `pull-stage` would (with or without BLAKE3), `check-download` compares the result with
  the manifest, `netsample --direction receive` samples a downloader's connections, `steady`
  reads a download's or another tool's steady phase, and `bench/s3-job.sh` runs it all with
  s5cmd and the AWS CLI (CRT) as `BENCH_PLAN=download`.
- `WriteMode`, `FetchConfig::write_mode` and the global `--write-mode` flag: ranged downloads
  write around the page cache by default (`O_DIRECT` on Linux into page-aligned pool buffers,
  `F_NOCACHE` on macOS), writing the unaligned tail, and whole files on file systems without
  direct I/O such as tmpfs, through the cache. `DownloadReport::write_mode` says which mode a
  download used (`None` when it wrote nothing), and `s3-bench download` takes `--write-mode` and `--small-streams`.
- `BulkOptions::small_streams` and `--small-streams` (64) for `manifest`, `sync` and
  `pull-stage`: small files download in their own lane beside the large ones.
- `DownloadReport::sources`, the number of remote objects a download wrote (more than one for
  a split file joined in place).
- `just bench-download`: a local bulk download benchmark against a rate-limited range server,
  with results in `bench/RESULTS-DOWNLOAD.md`.

### Changed

- `UploadOutcome` and `UploadEvent` have new variants, and `Overwrite::is_conditional` is false
  for `IfChecksumDiffers`, which sends no condition. `BulkUploadReport::has_unsettled` and
  `WholeFileDigestReport::blake3` count skipped objects as settled.
- A download checked against a BLAKE3 hashes each chunk in memory as it is written, as a
  subtree of the file's BLAKE3 tree, and merges the chunk hashes at the end, so it does not
  read the file back, even after a resume. Chunk sizes are powers of two for this. A joined
  file whose parts (other than the last) are not whole chunks, and a version 2 resume, still
  read the file back.
- The resume state is version 3: `ResumeState` holds `sources: Vec<SourceRecord>` (one per
  remote object) and `chunk_hashes` instead of a single source and validator. Version 2 state
  files still resume, reading the file back to check it.
- `run_bulk` downloads large files largest first, `file_concurrency` at a time, and keeps
  `min(small_streams, connections / 4)` connections for small files while any remain; every
  large-file request (probes, ranges and whole-body `GET`s) counts against that share. A file
  of known size at or below `min_parallel_size` takes one `GET` without a `HEAD`, and a file
  already in place is checked in the lane its size picks.
- A split file is downloaded straight into its joined file at each part's offset, with one
  resume state and no part files, unless `keep_parts` is set or a part is shared, repeated or
  already on disk; only the joined file's digest is checked then. The joins that still copy
  parts run in parallel through `copy_file_range`, opening each part only while copying it.
- `drop_page_cache` drops a download's pages once when it finishes instead of once per chunk.
- A download refuses a plan of more than 2^24 chunks (a server reporting an impossible size)
  instead of allocating for it, and sizes its part file before planning.
- `BulkOptions` has a `small_streams` field and implements `Default`; build it with
  `..BulkOptions::default()` or set the field.

### Fixed

- A download, or a resumed upload of the same file, no longer fails with "is locked by
  another blob-beam download" (or "upload") right after an earlier one in the same process
  gave up or finished, when another thread happened to spawn a child process meanwhile. The
  child shared the lock until it started its program; working-file and upload-journal locks
  are now released explicitly when blob-beam lets go of them.

## [0.2.0] - 2026-12-01

### Added

- Bulk uploads: `Uploader::upload_plan` and `blob-beam put-tree` schedule mixed trees across
  a work-stealing multipart lane (largest objects first) and a concurrent small-file lane
  under one connection and memory budget, with whole-file BLAKE3 over split-object ranges.
- Streaming uploads: `Uploader::writer` returns an `UploadWriter`, an `AsyncWrite` sink for
  bytes of unknown length, with a part size fixed up front (`StreamPartSize`), a single
  `PutObject` for streams within one part, backpressure inside the memory budget, conditional
  writes, CRC-64/NVME and an optional BLAKE3 report. Writes are cancel-safe, and
  `UploadWriter::stopped` lets a caller waiting on its own input notice a failed upload.
  `blob-beam put - s3://bucket/key` uploads stdin, with `--size-hint`, and exits with the
  error as soon as the upload fails, even while stdin stays open.
- Growing files: `GrowingFile` follows a producer's `GrowingLen` progress over a
  `tokio::sync::watch` channel and uploads parts as bytes are committed, alone
  (`Uploader::prepare_growing`, `Uploader::upload_growing`) or in an `UploadPlan`
  (`UploadPlan::growing`).
- `ReadMode`, `UploadConfig::read_mode`, `PreparedUpload::read_mode` and
  `UploadReport::read_mode`: multipart parts are read around the page cache by default
  (`O_DIRECT` on Linux, `F_NOCACHE` on macOS), falling back to buffered reads where the
  filesystem or the range's alignment does not allow it.
- `UploadCounters::buffered_bytes` and `peak_buffered_bytes`.
- Real-S3 (`s3-bench` example and `bench/`) and local (`just bench-read-path`) upload
  benchmarks, including single-pass `--digests report` verification and connection/CPU
  sampling.

### Fixed

- A plan with metadata digests no longer hangs when hashed split ranges wait for an open slot
  held back for a larger job whose hash waits for the budget those ranges hold.

### Changed

- `drop_page_cache` drops an upload's range once when the upload ends instead of once per
  acknowledged part, and only for uploads read through the page cache.
- While the small lane has a `PutObject` in flight or queued, large parts hold at most
  `connections - min(small_streams, connections / 4)` requests, so small files keep their
  share of connections; the large lane gets them back once the small lane is idle.
- Part buffers are page-aligned, are charged to the memory budget in whole 4 KiB pages, and
  are not zeroed before a read fills them.
- Metadata digests (`ContentDigest::Metadata`, `WholeFileDigestMode::Metadata`) hash each
  range in 4 MiB chunks on 32 parallel readers instead of one serial read loop, and a split
  range shares the whole file's reads.
- A plan's hash stage starts the next unit once the hashed bytes waiting to upload are at most
  `hash_ahead_bytes`, whatever the unit's size, so hashing a file larger than the budget
  overlaps the previous file's upload instead of waiting for it to finish.
- `UploadReport::source` is an `Option<PathBuf>`, `None` for a stream.
- `UploadPlan` has a `growing` field; build plans with `..UploadPlan::default()` or set it.

## [0.1.0] - 2026-12-01

### Added

- Parallel, resumable downloads from S3 (`s3://`), S3-compatible stores (Cloudflare
  R2, Backblaze B2, MinIO, Wasabi, Tigris, GCS S3 interop), CloudFront signed URLs,
  GCS (`gs://`) and plain or presigned HTTPS. A source that serves byte ranges is
  fetched in parallel chunks, and a later run reuses the saved chunks when the
  source, size and remote `ETag` or `Last-Modified` still match. A given SHA-256 or
  BLAKE3 digest is checked before any download is put in place.
- Single-object and multipart S3 uploads (`blob-beam put`) with CRC-64/NVME checked
  end to end on AWS, conditional writes (`--if-absent`, `--if-match`), an optional
  BLAKE3 of the uploaded bytes, and a durable journal that resumes an interrupted
  multipart upload on the next run. `blob-beam uploads` lists and aborts open
  multipart uploads.
- Sealed `BLAKE3SUMS` + `ASSEMBLE` staging runs behind CloudFront: `pull-stage`
  downloads, verifies and joins a run, and `stage-sign` prints the signed query for
  one, with CloudFront custom-policy RSA-SHA256 signing in pure Rust.
- `manifest` downloads a JSON file list, with optional digests and part joins, and
  `sync` downloads an S3 prefix or a list of keys, all under one connection budget.
- A library API (`Fetcher`, `Uploader`, `Transport`, `run_bulk` and more) that builds
  without clap or color-eyre under `default-features = false`, and an opt-in `http2`
  feature.

[Unreleased]: https://github.com/avencera/blob-beam/compare/v0.7.0...HEAD
[0.7.0]: https://github.com/avencera/blob-beam/compare/v0.6.1...v0.7.0
[0.6.1]: https://github.com/avencera/blob-beam/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/avencera/blob-beam/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/avencera/blob-beam/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/avencera/blob-beam/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/avencera/blob-beam/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/avencera/blob-beam/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/avencera/blob-beam/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/avencera/blob-beam/releases/tag/v0.1.0

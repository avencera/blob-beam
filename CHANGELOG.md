# Changelog

All notable changes to blob-beam are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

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
- `UploadCounters::buffered_bytes` and `peak_buffered_bytes`.
- The `s3-bench` example and `bench/`: a real-S3 upload benchmark that writes a tree shaped
  like a 155 GiB staged release, uploads it with blob-beam in spark-pm's staged format (BLAKE3
  metadata) and without BLAKE3 (CRC-64/NVME only), samples every run's connections, and
  verifies and deletes each run's objects (`bench/README.md`). `--digests report` hashes
  BLAKE3 in the upload's own pass and checks it against the manifest. Its P4b plan uploads the
  16 large files alone for a connection sweep, gates a comparison with the AWS CLI's CRT
  client and s5cmd on how close blob-beam came to saturating, and checks each run with one
  listing and a sample of `HeadObject`s. The job leaves its results tar and log under the
  run's `results/` for the submitter, since a released pool machine takes its log with it.
- `ReadMode`, `UploadConfig::read_mode`, `PreparedUpload::read_mode` and
  `UploadReport::read_mode`: multipart parts are read around the page cache by default
  (`O_DIRECT` on Linux, `F_NOCACHE` on macOS), falling back to buffered reads where the
  filesystem or the range's alignment does not allow it. `s3-bench upload --read-mode` and
  the `-buffered` run suffix compare the two.
- `cargo test --test bench_upload bench_read_path` (`just bench-read-path`): a local
  read-path benchmark against a mock S3 sink with per-connection rate and latency.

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

[Unreleased]: https://github.com/avencera/blob-beam/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/avencera/blob-beam/releases/tag/v0.1.0

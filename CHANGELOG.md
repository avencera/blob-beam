# Changelog

All notable changes to blob-beam are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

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

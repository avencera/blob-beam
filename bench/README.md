# Real-S3 upload benchmark (P4)

This directory holds the benchmark that compares blob-beam's uploader with spark-pm's on the
machine and network where spark-pm stages releases: an `aws-c6id-24xl` Spot machine
(c6id.24xlarge, 96 vCPU, 4 NVMe disks in RAID 0, 37.5 Gbps) uploading to the cloudlease
staging bucket in us-east-1 through the VPC's S3 gateway endpoint. Results are in
[RESULTS-P4.md](RESULTS-P4.md).

| File | What it is |
| --- | --- |
| `../examples/s3_bench/` | the `s3-bench` driver: `gen`, `upload`, `netsample`, `verify`, `delete`, `drop-cache` |
| `spark-pm-ref/` | spark-pm's own `put_tree`, wrapped with the settings `pack aws-run` stages a release with |
| `Dockerfile.build`, `build-binaries.sh` | builds both binaries against ubuntu:24.04's glibc |
| `p4-job.sh` | the pool job: scratch, binaries, tree, runs, verification, cleanup |

## What is compared

Both tools upload the same tree, from the same disk, each from a cold page cache, in the same
staged format, to their own prefix under the run:

- a file over 24 GiB becomes `<name>.part-NNNN` objects of 24 GiB, each with
  `x-amz-meta-blake3` (its own BLAKE3), `whole-blake3` and `whole-parts`
- every other file is one object with `x-amz-meta-blake3`

| Run | Tool and settings |
| --- | --- |
| `ref` | spark-pm `put_tree` at spark-harness `5166881`: 48 part bodies in flight, 128 MiB parts, 8 parts per object, 32 files at once, split objects one after another, an 8-thread runtime (`pack/aws_run.rs`) |
| `bb-c48-p64` | blob-beam defaults on the same budgets: 48 connections, 6 GiB of buffers (the reference's 48 x 128 MiB), 64 MiB parts |
| `bb-cN-pM` | blob-beam with N connections, M MiB parts and 2 x N x M MiB of buffers |

Each tool hashes what it uploads during its own run: spark-pm hashes each file (and each split
part) before uploading it, and blob-beam hashes ahead of its upload queue
(`ContentDigest::Metadata` and `WholeFileDigestMode::Metadata`).

### The tree

`s3-bench gen` writes 9,213 files, 154.9 GiB, shaped like the 9.39M PMC release staged on
2026-12-01: the exact sizes of its 3 split files (55.8, 36.8 and 31.1 GiB), its 5 files of 1.9
to 16.8 GiB and 8 files of 79 to 490 MiB, its 12 largest small files, and 9,185 small files
drawn from the release's size quantiles (median 74 KiB). The bytes are pseudo-random,
incompressible and fixed by `--seed`. Every block is generated, written and hashed by one
thread; BLAKE3 subtree hashes are merged where BLAKE3's own tree merges them, so the manifest's
BLAKE3 and CRC-64/NVME of every object come from the bytes as written, with no read-back.

### Measurements

- **Wall time** is the uploader process's run time (`netsample`), from start to exit.
- **Active streams** come from two places. `netsample` reads `bytes_acked` of every TCP
  connection the uploader opened, with `ss`, every 250 ms; a connection is active in a period
  when that count grew. This is the same counter for both tools. blob-beam runs also record
  `Uploader::counters()` (`UploadPart` and `PutObject` requests on the wire) every 250 ms.
- **Per-connection and per-peer rates** are bytes over the periods a connection was active.
  Bytes acknowledged after a connection's last sample before it closes are missed, so the
  `netsample` byte total is a little under the tree size.
- **Retries and 503s**: blob-beam counts its retry events and those for `503`/`SlowDown`;
  for both tools `netsample` also counts log lines that mention a retry, a `503` or `SlowDown`.
- **Verification** after every run: one `ListObjectsV2` of the run's prefix must hold exactly
  the manifest's keys and sizes, and `HeadObject` on every split part, every object over
  64 MiB and every 40th other object must show the manifest's `blake3`, `whole-blake3` and
  `whole-parts`. When S3 reports a CRC-64/NVME for an object, it must equal the CRC of the bytes
  written.

## Build

On `code`, as a homebased task (spark-pm takes several minutes to compile):

```sh
homebased task run --name "P4 build bench binaries" -- \
  bench/build-binaries.sh ~/.cache/blob-beam-p4/bin-<commit> <blob-beam commit> 5166881
```

It exports both sources with `git archive` (so neither checkout changes), builds them with
Docker Buildx in an ubuntu:24.04 image, and prints the two sha256s.

## Dry run

Any S3-compatible server works; MinIO images are no longer published, so RustFS stands in:

```sh
homebased service start --name p4-rustfs --port 9100 -- docker run --rm --name p4-rustfs \
  -p 127.0.0.1:9100:9000 -e RUSTFS_ACCESS_KEY=p4dryrun -e RUSTFS_SECRET_KEY=p4dryrunsecret \
  -v ~/.cache/blob-beam-p4/rustfs-data:/data rustfs/rustfs:latest
# create bucket p4-bucket, then PUT both binaries under staging/dry-1/bin/
BENCH_DRY_RUN=1 SCRATCH=~/.cache/blob-beam-p4/dry BENCH_S3_ENDPOINT=http://127.0.0.1:9100 \
  BENCH_SCALE=0.002 BENCH_SMALL_FILES=300 BENCH_SPLIT_BYTES=33554432 \
  STAGE_BUCKET=p4-bucket STAGE_RUN=dry-1 AWS_ACCESS_KEY_ID=p4dryrun AWS_SECRET_ACCESS_KEY=p4dryrunsecret \
  bench/p4-job.sh <s3-bench sha256> <spark-pm-ref sha256>
```

## The paid run

Following private-workbench `ops/cloudlease/machines-deploy.md` ("Large Spot builds and
CloudFront staging"), from `code`:

1. Mint the run's credentials into a mode 600 env file (step 7), with
   `RUN=blob-beam-bench-1` and `STAGE_HOURS=2`.
2. Put both binaries under `staging/blob-beam-bench-1/bin/` with `main`'s default profile
   (the run's own credentials work only inside the VPC).
3. Check `homebased pool list`, then create the pool and submit the job:

   ```sh
   homebased pool create blob-beam-bench --machine-class aws-c6id-24xl --max 1 --slots 1 \
     --deadline 60m --spend-cap 4 --job-retries 0 --idle-limit 2m --min-free-disk 400 \
     --env-file ~/.config/cloudlease/stage-blob-beam-bench-1.env
   homebased ci run --class blob-beam-bench --repo https://github.com/avencera/blob-beam.git \
     --commit <commit> --kill-after 45m -- bench/p4-job.sh <s3-bench sha256> <spark-pm-ref sha256>
   ```

4. The job deletes everything under the run before it exits, on success or failure. Afterwards
   check the prefix is empty from `main`, that no `clm-managed` instance is left, and delete
   the env file.

The job prints its results as a base64 tar between `P4 RESULTS BEGIN` and `P4 RESULTS END`.

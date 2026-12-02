# Real-S3 upload benchmark (P4)

This directory holds the benchmark of blob-beam's uploader on the kind of machine and network
where spark-pm stages releases: an AWS Spot machine with an NVMe instance store, uploading to
the cloudlease staging bucket in us-east-1 through the VPC's S3 gateway endpoint. spark-pm
staged the 9.39M PMC release on a c6id.24xlarge (96 vCPU, 4 NVMe disks, 37.5 Gbps) at about
1.87 GiB/s; the benchmark runs on whichever `aws-nvme-NN` fleet class has Spot capacity, and
the results name the machine. Results are in [RESULTS-P4.md](RESULTS-P4.md);
[RESULTS-P3D.md](RESULTS-P3D.md) measures the upload read path locally.

| File | What it is |
| --- | --- |
| `../examples/s3_bench/` | the `s3-bench` driver: `gen`, `upload`, `netsample`, `verify`, `delete`, `drop-cache` |
| `Dockerfile.build`, `build-binaries.sh` | builds `s3-bench` against ubuntu:24.04's glibc |
| `p4-job.sh` | the pool job: scratch, binary, tree, runs, verification, cleanup |
| `readbench.c` | reads one file with N threads buffered, with a per-part drop, with `RWF_DONTCACHE` or with `O_DIRECT` ([RESULTS-P3D.md](RESULTS-P3D.md)) |

## What is measured

Every run uploads the same tree, from the same disk, from a cold page cache, to its own prefix
under the run. A file over 24 GiB becomes `<name>.part-NNNN` objects of 24 GiB with
`whole-parts`; every other file is one object.

| Run | Settings |
| --- | --- |
| `bb-c48-p64` | spark-pm's staged format: `x-amz-meta-blake3` on every object and `whole-blake3` on split parts, hashed ahead of the upload queue (`ContentDigest::Metadata`, `WholeFileDigestMode::Metadata`); 48 connections, 64 MiB parts, 24 GiB of buffers |
| `bb-nob3-c48-p64` | the same without BLAKE3 (`ContentDigest::None`, no hash-ahead): S3's full-object CRC-64/NVME is the only check, so this is the transfer alone and the gap to `bb-c48-p64` is the cost of the BLAKE3 metadata |
| `bb-cN-pM` | BLAKE3 metadata, N connections, M MiB parts and 8 x N x M MiB of buffers |
| `-hG` suffix | a G GiB BLAKE3 hash-ahead budget instead of 4 GiB |
| `-keep` suffix | the same run without blob-beam's page-cache drop (`posix_fadvise(DONTNEED)` once each object read through the cache is uploaded), to measure what the drop costs |
| `-buffered` suffix | the same run with multipart parts read through the page cache (`--read-mode buffered`) instead of around it with `O_DIRECT`, blob-beam's default, to compare the two on one machine. Use it on `bb-nob3-…` runs: BLAKE3 runs hash ahead and read through the cache either way. Direct reads need a file system that supports them; the result's `direct_objects` shows how many objects got them |
| `-perf` suffix | the same run with a system-wide `perf record -e cpu-clock -a -g` of 12 s from its 4th second; the job writes flat, per-binary and call-graph reports and installs `linux-tools` when `perf` is missing |

The budget of eight parts per connection is never what limits a run: blob-beam caps its
large-part workers at two per connection, each holding one part buffer, so large-part buffers
stay under 2 x N x M MiB whatever the budget. The budget never takes more than half the
machine's memory. The runs go in that order; a repeated label is refused, and when time runs
short the job skips the last runs, so the scaling runs go first. Each upload's time limit is
set just before it starts, and verification has its own limit, so the final delete always
has time to run.

`BENCH_SWEEP="48 96 192 256 384"` climbs connection counts without BLAKE3 instead (64 MiB
parts, or `BENCH_SWEEP_PART`) and stops at the first count that gains under 5% on the one
before; the best count then runs with 32 and 128 MiB parts (`BENCH_SWEEP_PARTS`, skipping
the sweep's own part size), and with
`BENCH_SWEEP_PROFILE=1` once more as a `-perf` run.

spark-pm's own uploader is not run: at spark-harness `5166881` its `put` always hashes a whole
file and each range before uploading (`put.rs`), so it cannot drop BLAKE3. Its 1.87 GiB/s on a
c6id.24xlarge is context for machines whose NIC baseline is at least that machine's 37.5 Gbps,
not a same-machine comparison.

### The tree

`s3-bench gen` writes 9,213 files, 154.9 GiB, shaped like the 9.39M PMC release staged on
2026-12-01: the exact sizes of its 3 split files (55.8, 36.8 and 31.1 GiB), its 5 files of 1.9
to 16.8 GiB and 8 files of 79 to 490 MiB, its 12 largest small files, and 9,185 small files
drawn from the release's size quantiles (median 74 KiB). The bytes are pseudo-random,
incompressible and fixed by `--seed`. Every block is generated, written and hashed by one
thread; BLAKE3 subtree hashes are merged where BLAKE3's own tree merges them, so the manifest's
BLAKE3 and CRC-64/NVME of every object come from the bytes as written, with no read-back.

### Measurements

- **Wall time** is the uploader process's run time (`netsample`), from start to exit, and
  throughput is the tree's bytes over it.
- **Active streams** come from two places. `netsample` reads `bytes_acked` of every TCP
  connection the uploader opened, with `ss`, every 250 ms; a connection is active in a period
  when that count grew. The uploader also records `Uploader::counters()` (`UploadPart` and
  `PutObject` requests on the wire) every 250 ms.
- **Per-connection and per-peer rates** are bytes over the periods a connection was active.
  Bytes acknowledged after a connection's last sample before it closes are missed, so the
  `netsample` byte total is a little under the tree size.
- **Retries and 503s**: blob-beam counts its retry events and those for `503`/`SlowDown`;
  `netsample` also counts retry lines in the log, and those for a `503` or `SlowDown`.
- **Stopping**: `netsample` runs the uploader in its own process group; if sampling fails, it
  kills the whole group (the `timeout` wrapper and the uploader behind it) and waits for it to
  exit before returning, so the job never deletes a prefix an uploader is still writing.
- **CPU, disk and kernel counters** for the whole job, once a second, in `sys.txt`: the `cpu`
  line of `/proc/stat` (user, system and softirq time; rustls TLS is user time), sectors read
  of every md and NVMe disk, page faults and frees from `/proc/vmstat`, TLB shootdown
  interrupts and TCP retransmits. `runs.txt` holds each run's start and end, to cut its window.
- **Fresh prefixes**: each run's prefix is emptied before it starts, so no object an earlier
  attempt left can count as uploaded.
- **Verification** after every run: a complete (paginated) `ListObjectsV2` listing of the run's
  prefix must hold exactly
  the manifest's keys and sizes, and `HeadObject` on every object (the job passes
  `--sample-every 1`; `verify` alone checks every split part, every object over 64 MiB and
  every 40th other one) must show the manifest's `whole-parts`, and on BLAKE3 runs its
  `blake3` and `whole-blake3`. When S3 reports a CRC-64/NVME for an object, it must equal
  the CRC of the bytes written; on the no-BLAKE3 run every sampled object must have one.

## Build

On `code`, as a homebased task:

```sh
homebased task run --name "P4 build s3-bench" -- \
  bench/build-binaries.sh ~/.cache/blob-beam-p4/bin-<commit> <commit>
```

It exports the source with `git archive` (so the checkout does not change), builds it with
Docker Buildx in an ubuntu:24.04 image, and prints the sha256.

## Dry run

Any S3-compatible server works; MinIO images are no longer published, so RustFS stands in:

```sh
homebased service start --name p4-rustfs --port 9100 -- docker run --rm --name p4-rustfs \
  -p 127.0.0.1:9100:9000 -e RUSTFS_ACCESS_KEY=p4dryrun -e RUSTFS_SECRET_KEY=p4dryrunsecret \
  -v ~/.cache/blob-beam-p4/rustfs-data:/data rustfs/rustfs:latest
# create bucket p4-bucket, then PUT s3-bench under staging/dry-1/bin/
BENCH_DRY_RUN=1 SCRATCH=~/.cache/blob-beam-p4/dry BENCH_S3_ENDPOINT=http://127.0.0.1:9100 \
  BENCH_SCALE=0.002 BENCH_SMALL_FILES=300 BENCH_SPLIT_BYTES=33554432 \
  STAGE_BUCKET=p4-bucket STAGE_RUN=dry-1 AWS_ACCESS_KEY_ID=p4dryrun AWS_SECRET_ACCESS_KEY=p4dryrunsecret \
  bench/p4-job.sh <s3-bench sha256>
```

RustFS stores no CRC-64/NVME, so there the no-BLAKE3 run's verification fails by design (it
requires one on every sampled object); S3 returns it to `HeadObject` with
`x-amz-checksum-mode: ENABLED`, which blob-beam sends.

## The paid run

Following private-workbench `ops/cloudlease/machines-deploy.md` ("Large Spot builds and
CloudFront staging"), from `code`:

1. Mint the run's credentials into a mode 600 env file (step 7), with
   `RUN=blob-beam-bench-1` and `STAGE_HOURS=2`.
2. Put `s3-bench` under `staging/blob-beam-bench-1/bin/` with `main`'s default profile
   (the run's own credentials work only inside the VPC).
3. Pick a fleet class. The cloudlease Worker's `aws-nvme-01` to `aws-nvme-42` hold every
   x86_64 type with at least 250 GB of NVMe SSD instance store offered in us-east-1b, 1d and
   1f, four per class, by NIC baseline bandwidth, highest first (private-workbench
   `ops/cloudlease/machines-deploy.md`). Take the first class whose Spot placement score
   (`aws ec2 get-spot-placement-scores --single-availability-zone` over its four types) is
   above 1 in one of those zones.
4. Check `homebased pool list`, then create the pool and submit the job; if all of the pool's
   creates fail on capacity, wait for it to be released and try the next class:

   ```sh
   homebased pool create blob-beam-bench --machine-class aws-nvme-NN --max 1 --slots 1 \
     --deadline 60m --spend-cap 4 --job-retries 0 --idle-limit 2m --stall-after 15m \
     --env-file ~/.config/cloudlease/stage-blob-beam-bench-1.env
   homebased ci run --class blob-beam-bench --repo https://github.com/avencera/blob-beam.git \
     --commit <commit> --kill-after 45m -- bench/p4-job.sh <s3-bench sha256>
   ```

5. The job deletes everything under the run before it exits, on success, failure or a
   signal, and stops starting runs (and stops a run's uploader) after `BENCH_BUDGET_SECS`
   (40 minutes) so that cleanup ends well inside `--kill-after`. Its trap cannot help when the
   machine is lost, when the job never fetched `s3-bench`, or with multipart uploads a killed
   uploader left open, which `ListObjectsV2` does not show and the run's credentials cannot
   list. So once the job has ended, however it ended, sweep the run from `main` with its
   default profile, then check that no `clm-managed` instance is left and delete the env file:

   ```sh
   bucket=cloudlease-staging-805695164769-us-east-1 prefix=staging/blob-beam-bench-1/
   aws s3api list-multipart-uploads --bucket $bucket --prefix $prefix \
     --query 'Uploads[].[Key,UploadId]' --output text |
     while read -r key id; do [ "$key" = None ] || aws s3api abort-multipart-upload \
       --bucket $bucket --key "$key" --upload-id "$id"; done
   aws s3 rm --recursive s3://$bucket/$prefix
   aws s3api list-objects-v2 --bucket $bucket --prefix $prefix --query KeyCount
   aws s3api list-multipart-uploads --bucket $bucket --prefix $prefix --query 'length(Uploads || `[]`)'
   ```

The job prints its results as a base64 tar between `P4 RESULTS BEGIN` and `P4 RESULTS END`.

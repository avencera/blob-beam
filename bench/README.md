# S3 and Google Cloud Storage benchmarks

The same driver and fixed input measure uploads and downloads on both services.

- [RESULTS-GCS.md](RESULTS-GCS.md) compares HTTP, gRPC TLS, DirectPath and gcloud
- [RESULTS-UPLOAD.md](RESULTS-UPLOAD.md): uploads, against s5cmd and the AWS CLI
- [RESULTS-DOWNLOAD.md](RESULTS-DOWNLOAD.md): downloads, against the same tools
- [RESULTS-READ-PATH.md](RESULTS-READ-PATH.md): the upload read path, measured locally

| File | What it is |
| --- | --- |
| `../examples/s3_bench/` | the `s3-bench` driver: `gen`, `link`, `upload`, `download`, `check-download`, `keys`, `netsample`, `verify`, `steady`, `delete`, `drop-cache`, `hash-rate` |
| `Dockerfile.build`, `build-binaries.sh` | builds `s3-bench` against ubuntu:24.04's glibc |
| `s3-job.sh` | the job on the benchmark machine: scratch disk, binary, tree, runs, verification, cleanup |
| `sweep-run.sh` | the last step after a job: copies its results out, aborts open multipart uploads, empties the run and checks that nothing is left |
| `readbench.c` | reads one file with N threads buffered, with a per-part drop, with `RWF_DONTCACHE` or with `O_DIRECT` ([RESULTS-READ-PATH.md](RESULTS-READ-PATH.md)) |

## The tree

`s3-bench gen` writes 9,213 files, 154.9 GiB, with the size distribution of a real dataset
release:

- 3 split files of 55.8, 36.8 and 31.1 GiB
- 5 files of 1.9 to 16.8 GiB and 8 files of 79 to 490 MiB
- 9,197 small files, median 74 KiB

The bytes are pseudo-random, incompressible and fixed by `--seed`. Each block is generated,
written and hashed by one thread, so the manifest's BLAKE3, CRC32C and CRC-64/NVME for every object
come from the bytes as written, with no read-back.

A file over 24 GiB is uploaded as `<name>.part-NNNN` objects of 24 GiB carrying `whole-parts`
metadata; every other file is one object. The **large set** is the 16 largest files (20
objects, 154.0 GiB), linked into a directory of their own.

## Google Cloud Storage

The [GCS results](RESULTS-GCS.md) cover 50 and 100 Gbps VMs on both local
NVMe SSDs and `tmpfs` (RAM). On a 100 Gbps VM with eight local SSDs, the
154 GiB large-set medians reached 4.81 GiB/s up (15.85 GiB peak RSS) and
2.58 GiB/s down with Auto (HTTP), compared with 2.28 GiB/s down for stock
`gcloud storage` on the same VM (and 3.10 / 2.45 GiB/s on an earlier VM).
In `tmpfs`, upload reached 8.19 GiB/s (97.43 Gbps 10–90% steady). Auto
selects HTTP.

Use `--gcs-transport` to select GCS. Without it the driver uses S3. GCS
uses Application Default Credentials. Leave `BENCH_S3_ENDPOINT` unset.
Use a new regional bucket with soft delete, retention and versioning off.
Give the VM account access only to this bucket. Use a dedicated disposable
VM for the system-wide cache drop and TCP sampling. Set `BUCKET` to the
bucket name. Follow [input preparation](RESULTS-GCS.md#machines-and-input)
first. Run this Bash example from the prepared directory with the binaries
in `PATH`. Keep result files outside the input and download trees.

```bash
set -euo pipefail
: "${BUCKET:?set the disposable bucket name}"
nic=100
n=192
memory=48GiB
mode=auto
id=$(openssl rand -hex 10)
dest="$PWD/dl-$id"
remote=(--bucket "$BUCKET" --prefix "$id/")
selection=(--manifest manifest.json --files large)
net=(--port 0 --interval-ms 100)
verify=("${remote[@]}" "${selection[@]}" --gcs-transport http --digests none)
cleanup_pair() {
  blob-beam uploads abort "gs://$BUCKET/$id/" --include-journaled \
    --state-dir "$PWD/state" --gcs-transport http
  s3-bench delete "${remote[@]}" --gcs-transport http
}
trap cleanup_pair EXIT
cold_cache() {
  sync -f .
  echo 3 > /proc/sys/vm/drop_caches
}
cold_cache
s3-bench netsample "${net[@]}" --direction send --label "$id-upload" \
  --log "$id-up.log" --out "$id-up.net" -- \
  /usr/bin/time -o "$id-up.time" -f '%U %S %M' \
  s3-bench upload "${remote[@]}" --label "$id-upload" --out "$id-up.json" \
  --dir large --state-dir "$PWD/state" --connections "$n" --memory "$memory" \
  --part-size 64MiB --small-streams 64 --max-open-uploads 16 --split-bytes 24GiB \
  --digests none --read-mode direct --gcs-transport "$mode" \
  --gcs-shard-size 256MiB --sample-ms 100
s3-bench verify "${verify[@]}" --out "$id-before"
cold_cache
s3-bench netsample "${net[@]}" --direction receive --label "$id-download" \
  --log "$id-down.log" --out "$id-down.net" --sync-dir "$dest" -- \
  /usr/bin/time -o "$id-down.time" -f '%U %S %M' \
  s3-bench download "${remote[@]}" "${selection[@]}" --label "$id-download" \
  --out "$id-down.json" --dest "$dest" --connections 96 --chunk-size 32MiB \
  --write-buffer 4MiB --file-concurrency 32 --small-streams 64 \
  --write-mode direct --gcs-transport "$mode" --mode get --sample-ms 100
s3-bench check-download "${selection[@]}" --layout objects --blake3 all \
  --dir "$dest" --out "$id-check"
s3-bench verify "${verify[@]}" --out "$id-after"
cmp "$id-before" "$id-after"
s3-bench steady --verify "$id-before" --nic-gbps "$nic" --net "$id-up.net" \
  --upload "$id-up.json"
s3-bench steady --verify "$id-before" --nic-gbps "$nic" --net "$id-down.net" \
  --download "$id-down.json" --check-download "$id-check"
```

Use 96 connections and 24 GiB of buffers at 50 Gbps. For the full tree,
use `--files all`, `--dir input` and `--mode sync`. Use `--files probe` for
the fixed file and prepare its link and staged directory with `link` and
`keys` as for the large set. For a digest report, use `--digests report`
on upload and on both listing checks. Add `--upload "$id-up.json"` to both
checks. Run warm-ups under separate prefixes and alternate client order.

To measure the in-memory download path (`Fetcher::download_to_sink`, no disk I/O),
replace `--dest "$dest" ... --write-mode direct` with `--sink memory --blake3` (counting
sink that drops bytes immediately) or `--sink bytes --blake3` (full object loading into
`BytesSink`, calling `take()` and verifying the assembled `Bytes` against the manifest;
add `--retain-bytes` to keep every assembled object resident until the run finishes), keep
`--mode get` (including `--mode get --files all` for the full tree, since `--mode sync`
takes no digests), and drop `--sync-dir` from `netsample`. Every object's BLAKE3 and GCS
CRC32C are checked in process, and the result records `"sink": "memory"` or `"sink": "bytes"`,
`verified_objects`, and (for `bytes`) `bytes_load` (retention mode, peak live bytes, and
per-object residence times). Skip `check-download` and pass no `--check-download` to
`steady`, which accepts an in-memory run whose `verified_objects` equals the object count.
`stage` needs `--sink file`.

For gcloud keep the timers and checks. Replace the measured upload with
`gcloud storage cp --recursive stage-large "gs://$BUCKET/$id"`. Create the
empty directory with `mkdir "$dest"` before the download and run
`gcloud storage cp --recursive "gs://$BUCKET/$id" "$dest"`. Flush `"$dest"`
and check `"$dest/$id"`. Use `stage-all` for the full tree. Omit the
`--upload` and `--download` arguments to `steady` for gcloud. Keep
`--check-download` on the receive side. Only count a pair after all checks
pass. For a verified download with repeated ranges, `steady` reports
`useful` and `retry_bytes`. It omits the 10–90% interval because the
samples cannot locate repeated bytes in time. Remove local output after
verification.

## Upload runs

Every run uploads the same tree, from the same disk and a cold page cache, to its own prefix.
`BENCH_RUNS` lists the runs in order:

| Run | Settings |
| --- | --- |
| `bb-cN-pM` | BLAKE3 metadata: `x-amz-meta-blake3` on every object and `whole-blake3` on split parts, hashed ahead of the upload queue (`ContentDigest::Metadata`, `WholeFileDigestMode::Metadata`); N connections, M MiB parts, 8 × N × M MiB of buffers |
| `bb-nob3-cN-pM` | no BLAKE3 (`ContentDigest::None`): S3's full-object CRC-64/NVME is the only check, so this is the transfer alone |
| `bb-rb3-cN-pM` | report BLAKE3 (`ContentDigest::Report`, `WholeFileDigestMode::Report`): hashed from the part buffers as they are sent, with no hash-ahead and no extra disk read, returned in the report and checked locally, not stored in S3 |
| `-hG` suffix | a G GiB hash-ahead budget instead of 4 GiB |
| `-large` suffix | the large set only |
| `-keep` suffix | no page-cache drop (`posix_fadvise(DONTNEED)` once each buffered object is uploaded), to measure what the drop costs |
| `-buffered` suffix | multipart parts read through the page cache (`--read-mode buffered`) instead of with `O_DIRECT`. Use it on `bb-nob3-` runs: BLAKE3 metadata runs read through the cache either way. The result's `direct_objects` shows how many objects got direct reads |
| `-perf` suffix | also records a system-wide `perf record -e cpu-clock -a -g` for 12 s from the run's 4th second (installs `linux-tools` when `perf` is missing) |

The buffer budget never limits a run: blob-beam holds at most two large-part buffers per
connection, so large-part buffers stay under 2 × N × M MiB, and the budget never exceeds half
the machine's memory. A repeated label is refused. When time runs short the job skips the last
runs, so put the important ones first.

`BENCH_SWEEP="48 96 192 256 384"` climbs connection counts without BLAKE3 instead (64 MiB
parts, or `BENCH_SWEEP_PART`) and stops at the first count that gains under 5% on the one
before. The best count then runs with 32 and 128 MiB parts (`BENCH_SWEEP_PARTS`), and with
`BENCH_SWEEP_PROFILE=1` once more as a `-perf` run.

## Upload comparison plan

`BENCH_PLAN=upload-compare` compares blob-beam with s5cmd and the AWS CLI using as few S3
requests as it can. Small files are about 80% of a full run's PUT requests, so the whole tree
goes up only twice:

1. The large set, no BLAKE3, 64 MiB parts, at 96, 192 and 256 connections (`BENCH_UP_CONNS`),
   stopping at the first count that gains under 5%.
2. The best count with 128 MiB parts, large set only.
3. A check on the best run so far: `s3-bench steady` takes its steady phase (10% to 90% of its
   bytes confirmed). The tools run only if that phase reached 85% of `BENCH_NIC_GBPS` or kept
   at least 90% of its connections busy at the 10th percentile. The job logs both numbers.
4. The whole tree at the best setting without BLAKE3, which shows the small-file tail.
5. The whole tree at the best setting with report BLAKE3 (`bb-rb3-`): one read of each file,
   hashed from the part buffers as they are sent.
6. If the check passed and `BENCH_TOOLS` is not `0`, the large set with two other uploaders,
   each to its own prefix from a cold page cache. Neither writes BLAKE3, so they compare with
   the no-BLAKE3 runs only.
   - `aws-crt`: AWS CLI 2.40.4 (`aws s3 cp --recursive`) with
     `preferred_transfer_client = crt`, `target_bandwidth` set to the NIC baseline, and every
     other setting at its default (8 MiB parts, a trailing CRC-64/NVME).
   - `s5cmd`: s5cmd 2.3.0 with `--numworkers 16` (every file at once), and `cp --concurrency`
     and `--part-size` set to blob-beam's best connection count and part size, following
     s5cmd's advice for a few large files.

   Both are downloaded from their publishers, pinned by version and sha256 in `s3-job.sh`.
   Each tool run starts only when its estimated cost is under `BENCH_TOOL_CAP_USD` ($1): its
   upload limit `BENCH_TOOL_SECS` (480 s) plus 400 s for deletes, cache drop and verification,
   at `BENCH_PRICE_PER_HOUR`, plus its PUT requests. Each tool's command line goes to
   `<run>.cmd.txt`, the versions to `tools.txt` and the CLI's config to `aws-config.txt`.

## Download plan

`BENCH_PLAN=download` measures downloads against the same two tools, with one upload in all:

1. A disk-write probe: 16 writers of `BENCH_DL_PROBE_MIB` (4 GiB) each with `O_DIRECT`, as
   the instance store's write ceiling (`disk-write.json`).
2. The source (`up-src`): the whole tree uploaded once under `src/`, without BLAKE3, at
   `BENCH_DL_SOURCE_CONNS` (192) connections and 64 MiB parts, then checked by one listing
   against the manifest. Every download reads this prefix.
3. The large set's 20 objects, no BLAKE3, `BENCH_DL_CHUNK` (16) MiB ranges, at 96, 192 and 256
   connections (`BENCH_DL_CONNS`), stopping at the first count that gains under 5%; then the
   best count with `BENCH_DL_CHUNK_ALT` (64) MiB ranges. All 20 objects download at once
   (`BENCH_DL_FILES_LARGE`, 32).
4. Unless `BENCH_TOOLS=0`, the same 20 objects with the same pinned tools, under the same cost
   cap (`BENCH_TOOL_SECS` plus 360 s of machine, plus GETs):
   - `dl-s5cmd`: `s5cmd --numworkers 20 run` over one `cp --concurrency <best connections>
     --part-size <best range MiB>` line per object (`dl-s5cmd.commands.txt`). Its concurrency
     is per object, not one shared budget, so it may keep many more requests in flight; each
     run's summary gives the connections busy at the median and the most open.
   - `dl-aws-crt`: `aws s3 cp --recursive` of `src/` with an `--include` per object, through
     the CRT client aimed at the NIC baseline. `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required`
     turns off its CRC-64/NVME validation, since neither blob-beam's no-BLAKE3 runs nor s5cmd
     check content while downloading; every run is checked afterwards.
5. The whole tree at the best setting, 64 files at once (`BENCH_DL_FILES_ALL`), three ways:
   - `dl-sync-nob3-…`, as `blob-beam sync` fetches a prefix (one listing, no digests)
   - `dl-get-b3-…`, with every object checked against its BLAKE3 as it lands
   - `dl-stage-b3-…`, as `pull-stage` fetches a run: every part checked, split files joined
     and checked against their whole BLAKE3. `pull-stage` reads `BLAKE3SUMS` through
     CloudFront, so the benchmark builds the same `run_bulk` plan from the manifest over SigV4
     instead.

| Run | Settings |
| --- | --- |
| `dl-MODE-DIGEST-cN-kM[-large]` | `s3-bench download --mode MODE` (`get`, `sync` or `stage`), `--blake3` for `b3`, N connections, M MiB ranges; `-large` fetches the large set only |
| `dl-s5cmd`, `dl-aws-crt` | the tools, on the large set only |

Every download run starts from an empty destination on the instance store and a dropped page
cache. Its time ends once the tool has exited and `sync -f` has flushed the destination file
system, so a tool that leaves dirty pages behind pays for writing them. `s3-bench
check-download` then checks the directory outside the timed run: exactly the manifest's files
at their sizes, no working files left over, and BLAKE3 for every file over 64 MiB and every
40th other (`BENCH_DL_CHECK=all` hashes every file, `none` none). Only checked runs get a
steady phase. The destination is emptied before the next run.

## Measurements

- **Wall time** is the tool's run time from start to exit, measured by `netsample`.
  Throughput is the run's bytes over it.
- **Steady phase** (`<run>.steady.json`): the rate between 10% and 90% of the run's bytes, as
  Gbps and as a share of the NIC baseline, with the requests in flight over that phase.
- **Active streams**: `netsample` reads `bytes_acked` (uploads) or `bytes_received`
  (downloads) of every TCP connection the tool opened, with `ss`, every 250 ms; a connection
  is active in a period when that count grew. blob-beam also records `Uploader::counters()`
  every 250 ms. Bytes moved after a connection's last sample are missed, so the `netsample`
  total is slightly under the tree size.
- **Retries and 503s**: blob-beam counts its retry and `503`/`SlowDown` events; `netsample`
  also counts retry lines in the log.
- **CPU, disk and kernel counters**, once a second for the whole job, in `sys.txt`: user,
  system and softirq time, sectors read per disk, page faults, TLB shootdowns and TCP
  retransmits. `runs.txt` holds each run's start and end.
- **Stopping**: `netsample` runs the tool in its own process group and kills the whole group
  if sampling fails, so the job never deletes a prefix a tool is still writing.
- **Upload verification** after every run: one paginated `ListObjectsV2` of the run's prefix
  must hold exactly the manifest's keys and sizes, then `HeadObject` checks every split part,
  every object over 64 MiB and every 40th other (about 250 on the whole tree). blob-beam's
  objects must carry `whole-parts`, and on BLAKE3 metadata runs `blake3` and `whole-blake3`;
  no-BLAKE3 and report runs must have a CRC-64/NVME on every sampled object. A report run's
  BLAKE3 for every object and split file must equal the manifest's. A tool's objects are one
  per file with no metadata; any CRC-64/NVME S3 reports must equal the CRC of the bytes
  written.

## Running it

### Build

```sh
bench/build-binaries.sh <out-dir> [blob-beam-ref]
```

It exports the source at the ref (default `HEAD`) with `git archive`, so the checkout is not
touched, builds `s3-bench` with Docker Buildx in an ubuntu:24.04 image, and prints the
binary's sha256. `WORK_ROOT` sets where the source is exported and `JOBS` the cargo job
count.

### Dry run

Any S3-compatible server works. With RustFS:

```sh
docker run --rm -p 127.0.0.1:9100:9000 -e RUSTFS_ACCESS_KEY=dryrun \
  -e RUSTFS_SECRET_KEY=dryrunsecret rustfs/rustfs:latest
# create bucket bench-bucket, then put s3-bench under staging/dry-1/bin/
BENCH_DRY_RUN=1 SCRATCH=/tmp/bench-dry BENCH_S3_ENDPOINT=http://127.0.0.1:9100 \
  BENCH_SCALE=0.002 BENCH_SMALL_FILES=300 BENCH_SPLIT_BYTES=33554432 \
  STAGE_BUCKET=bench-bucket STAGE_RUN=dry-1 AWS_ACCESS_KEY_ID=dryrun AWS_SECRET_ACCESS_KEY=dryrunsecret \
  bench/s3-job.sh <s3-bench sha256>
```

RustFS stores no CRC-64/NVME, so there the no-BLAKE3 run's verification fails by design (it
requires one on every sampled object). S3 returns it to `HeadObject` with
`x-amz-checksum-mode: ENABLED`, which blob-beam sends.

To dry-run the upload comparison plan, run a copy of the script with `bb-nob3-` replaced by
`bb-`, and `BENCH_PLAN=upload-compare BENCH_UP_CONNS="8 16 32" BENCH_NIC_GBPS=1` (so the
check passes on a local server), `BENCH_SCALE=0.02 BENCH_SPLIT_BYTES=268435456` and
`BENCH_TOOL_SECS=120`. The `bb-rb3-` run fails there on the missing CRC only; its verify JSON
shows whether every reported BLAKE3 matched.

The download plan runs against RustFS as is: `BENCH_PLAN=download BENCH_DL_CONNS="8 16 32"
BENCH_DL_PROBE_MIB=64 BENCH_SCALE=0.02 BENCH_SPLIT_BYTES=268435456 BENCH_TOOL_SECS=120`.

Both plans fetch the pinned tools from their publishers, as a real run does.

### Running on AWS

You need:

- A Spot or on-demand machine with an NVMe instance store and a network baseline of at least
  100 Gbps, so the NIC is not the limit. The published results used an i3en.24xlarge (96
  vCPUs, 8 × 7,500 GB NVMe, 100 Gbps).
- A bucket in the same region, reached through a VPC S3 gateway endpoint.
- Credentials for the run, given to the job as `STAGE_BUCKET`, `STAGE_REGION`,
  `STAGE_PREFIX`, `STAGE_RUN`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and
  `AWS_SESSION_TOKEN`.

Put the `s3-bench` binary under `<prefix><run>/bin/`, then run the job on the machine:

```sh
BENCH_PLAN=upload-compare BENCH_BUDGET_SECS=1800 bench/s3-job.sh <s3-bench sha256>
```

The job mounts the instance store at `/scratch` (RAID 0 across its disks), writes the tree,
and runs the plan. It stops starting runs after `BENCH_BUDGET_SECS` (default 40 minutes) so
its cleanup has time to finish. On any exit it deletes everything under the run, then leaves
`results/results.tgz` and `results/job.log` there and prints the same tar, base64-encoded,
between `BENCH RESULTS BEGIN` and `BENCH RESULTS END`. The download plan's first run cost
about $1.00 in machine time and requests.

The job cannot clean up when the machine is lost, or abort multipart uploads a killed uploader
left open, which the run's credentials cannot list. So once the job has ended, however it
ended, run `sweep-run.sh` with credentials that can list and abort multipart uploads in the
bucket:

```sh
bench/sweep-run.sh <bucket> <prefix><run>/ ./bench-results/
```

It copies the results out, aborts every open multipart upload under the run, deletes
everything under it, and exits non-zero unless the run then holds no object and no open
upload.

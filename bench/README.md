# Real-S3 upload and download benchmark (P4)

This directory holds the benchmark of blob-beam's uploader, and of its downloader (see
[P4-download](#p4-download)), on the kind of machine and network
where spark-pm stages releases: an AWS Spot machine with an NVMe instance store, uploading to
the cloudlease staging bucket in us-east-1 through the VPC's S3 gateway endpoint. spark-pm
staged the 9.39M PMC release on a c6id.24xlarge (96 vCPU, 4 NVMe disks, 37.5 Gbps) at about
1.87 GiB/s; the benchmark runs on a cloudlease class whose every type has NVMe instance store
and a default-card network baseline of at least 100 Gbps (see "The paid run"), and the results
name the machine. Results are in [RESULTS-P4.md](RESULTS-P4.md);
[RESULTS-P3D.md](RESULTS-P3D.md) measures the upload read path locally.

| File | What it is |
| --- | --- |
| `../examples/s3_bench/` | the `s3-bench` driver: `gen`, `link`, `upload`, `download`, `check-download`, `keys`, `netsample`, `verify`, `steady`, `delete`, `drop-cache` |
| `Dockerfile.build`, `build-binaries.sh` | builds `s3-bench` against ubuntu:24.04's glibc |
| `p4-job.sh` | the pool job: scratch, binary, tree, runs, verification, cleanup |
| `sweep-run.sh` | the submitter's last step: copies a run's results out, aborts its open multipart uploads, empties it and checks that nothing is left |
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
| `bb-rb3-cN-pM` | report BLAKE3 (`ContentDigest::Report`, `WholeFileDigestMode::Report`): every object's and split file's BLAKE3 hashed from the part buffers as they are sent, with no hash-ahead and no extra disk read, returned in the upload's report and written to its result, not stored in S3; S3's CRC-64/NVME as without BLAKE3 |
| `-hG` suffix | a G GiB BLAKE3 hash-ahead budget instead of 4 GiB |
| `-large` suffix | only the 16 large files (the 3 split files and the 13 files of 79 MiB to 16.8 GiB, 154.0 GiB), from a directory of hard links to them, and none of the 9,197 small files |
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

### P4b

`BENCH_PLAN=p4b` measures the read-path change (P3d) with as few S3 requests as it can. The
small files are about 80% of a full run's PUT requests, so they go up twice in all:

1. Large files only, no BLAKE3, 64 MiB parts, at 96, 192 and 256 connections
   (`P4B_CONNS`), stopping at the first count that gains under 5%.
2. The best count with 128 MiB parts, large files only.
3. **The gate**, decided from the best of those runs alone: `s3-bench steady` takes its
   steady phase, from 10% to 90% of its bytes confirmed, and the gate opens when that phase
   moved at least 85% of `BENCH_NIC_GBPS`, or kept at least 90% of its connections busy at
   the phase's 10th percentile. The job logs both numbers either way.
4. The whole tree at the best setting without BLAKE3, which shows the small-file tail.
5. The whole tree at the best setting with report BLAKE3 (`bb-rb3-`), the only hashing run:
   one read of each file, hashed from the part buffers as they are sent, so it measures
   single-pass BLAKE3 plus CRC-64/NVME with no second read of the disk. spark-pm's
   `x-amz-meta-blake3` format is no longer needed, so no metadata run is made.
6. Only when the gate opened: the same large files with two other uploaders, each to its own
   prefix, from a cold page cache. Neither writes BLAKE3, so they compare with the no-BLAKE3
   runs only.
   - `aws-crt`: AWS CLI 2.40.4 (`aws s3 cp --recursive`) with
     `preferred_transfer_client = crt` and `target_bandwidth` set to the NIC baseline, and
     every other setting at its default (8 MiB parts, a trailing CRC-64/NVME).
   - `s5cmd`: s5cmd 2.3.0 with `--numworkers 16` (every file at once) and `cp --concurrency`
     and `--part-size` set to blob-beam's best connection count and part size, following
     s5cmd's advice to raise per-file concurrency for a few large files.

   Both come from their publishers, pinned by version and sha256 in `p4-job.sh` (the AWS CLI
   zip's GPG signature was checked when it was pinned), and only once the gate opens. Each
   tool run starts only when its estimate is under `BENCH_TOOL_CAP_USD` ($1): its upload
   limit, `BENCH_TOOL_SECS` (480 s), plus 400 s for its pre-delete, cache drop, verification
   and delete (each with its own limit), all at `BENCH_PRICE_PER_HOUR`, plus its PUTs (every
   part, a start and a completion per file, and a tenth more for retries). Each tool's exact command line goes to `<run>.cmd.txt`, the
   versions to `tools.txt` and the CLI's config to `aws-config.txt`; credentials stay in the
   environment.

### P4-download

`BENCH_PLAN=p4-download` measures blob-beam's downloader against the same two tools, on the
same machine and tree, with one upload in all:

1. A disk-write probe: 16 writers of `P4D_PROBE_MIB` (4 GiB) each with `O_DIRECT` at once, as
   the instance store's write ceiling (`disk-write.json`).
2. **The source** (`up-src`): the whole tree uploaded once to `src/` under the run in the
   staged layout, without BLAKE3, at `P4D_UPLOAD_CONNS` (192) connections and 64 MiB parts
   (about 18 s and 11,700 PUT-class requests, about $0.06), then one listing checked against
   the manifest's keys and sizes (`verify --list-only`). Every download reads this prefix.
3. Large files only, no BLAKE3, `P4D_CHUNK` (16) MiB ranges, at 96, 192 and 256 connections
   (`P4D_CONNS`), stopping at the first count that gains under 5%; then the best count with
   `P4D_CHUNK_ALT` (64) MiB ranges. These runs fetch the 20 objects the 16 large files stage as
   (the 3 split files stay `.part-NNNN` objects), every one at once (`P4D_FILES_LARGE`, 32).
4. Unless `BENCH_TOOLS=0`, the same 20 objects with the same pinned tools as P4b, each only
   when its estimate is under `BENCH_TOOL_CAP_USD` ($1, from `BENCH_TOOL_SECS` plus 360 s of
   machine and its GETs):
   - `dl-s5cmd`: `s5cmd --numworkers 20 run` over one `cp --concurrency <best connections>
     --part-size <best range MiB>` line per object (`dl-s5cmd.commands.txt`), the per-file
     settings P4b gave it. Its budget is per object, not shared like blob-beam's, so it may
     keep many more requests in flight; each run's summary gives the connections netsample saw
     busy at the median and the most it saw open, so the comparison shows what each client
     actually used.
   - `dl-aws-crt`: `aws s3 cp --recursive` of `src/` with `--exclude '*'` and an `--include`
     per object, through the CRT client aimed at the NIC baseline, its parts at least the
     CLI's default 8 MiB. `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` turns off the
     CLI's default validation of the stored CRC-64/NVME, since neither blob-beam's no-BLAKE3
     runs nor s5cmd check content as they download; every run is checked afterwards.
5. The whole tree at the best setting, 64 files at once (`P4D_FILES_ALL`), three ways:
   `dl-sync-nob3-…` as `blob-beam sync` fetches a prefix (one listing, no digests),
   `dl-get-b3-…` with every object checked against its BLAKE3 as it lands (the gap to the sync
   run is BLAKE3's cost; the listing costs a few requests), and `dl-stage-b3-…` as
   `pull-stage` fetches a run (every part checked, each split file joined from its parts and
   checked against its whole BLAKE3, the parts then removed). `pull-stage` itself reads
   `BLAKE3SUMS` through CloudFront, so the bench builds the same `run_bulk` plan from the
   manifest over SigV4 S3 instead.

| Run | Settings |
| --- | --- |
| `dl-MODE-DIGEST-cN-kM[-large]` | `s3-bench download --mode MODE` (`get`, `sync` or `stage`) with `--blake3` for `b3`, N connections, M MiB ranges and per-file range workers up to N; `-large` fetches only the large files' objects |
| `dl-s5cmd`, `dl-aws-crt` | the tools, on the large files' objects only |

Every download run:

- starts from an empty destination (`dl-out/` on the instance store) and a dropped page
  cache, so every byte is written anew, and its time limit is set just before it starts;
- is timed and sampled by `netsample --direction receive`, which counts `bytes_received` of
  the downloader's connections (`<run>.net.json`), with `sys.txt` and `runs.txt` as for the
  uploads. Its wall time ends once the downloader has exited and `sync -f` has written the
  destination's file system out, so a tool that leaves its bytes dirty in the page cache pays
  for writing them, as blob-beam does when it drops each range from the cache. The run's time
  limit covers both, and every limit (the source's listing check included) stops short of the
  minute the final delete needs;
- is then checked by `s3-bench check-download` (`<run>.check.json`): the directory must hold
  exactly the manifest's files for its layout (staged objects, or for `stage` the tree's files
  joined) at their sizes, with no working file left over, and every file over 64 MiB and every
  40th other must match the manifest's BLAKE3 (`P4D_CHECK=all` hashes every file, `none`
  none). The check runs outside the timed process, after the tool has exited;
- gets a steady phase only once checked (`<run>.steady.json`): for blob-beam from its
  fetcher's `bytes_received` (`<run>.download.json`) and netsample's active connections, for
  a tool from netsample alone (no connection budget, so only the NIC share counts);
- is emptied again before the next run.

The job ends with `cost.json`: the machine from the job's start (the pool's boot and idle limit
come on top) and its estimated PUT and GET requests. GETs are counted from the bytes netsample
saw each run receive, failed runs included, at the run's range or part size (an upper bound
for the CRT client), plus a probe and a GET per object and a tenth for retries; at $0.0004 per
1,000 they are a few cents at most, and the pool's spend cap bounds the machine. The run root, `src/` included, is deleted
by the exit trap as for P4b, which then leaves `results/results.tgz` and `results/job.log`.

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
  throughput is the run's bytes (the whole tree's or the large files') over it.
- **Steady phase** (`<run>.steady.json`, every verified blob-beam run): the confirmed rate
  between 10% and 90% of the run's bytes, as Gbps and as a share of the NIC baseline, and the
  requests in flight over that phase.
- **Active streams** come from two places. `netsample` reads `bytes_acked` of every TCP
  connection the uploader opened (`bytes_received` with `--direction receive`, for
  downloads), with `ss`, every 250 ms; a connection is active in a period when that count
  grew. The uploader also records `Uploader::counters()` (`UploadPart` and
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
- **Verification** after every run: one complete (paginated) `ListObjectsV2` listing of the
  run's prefix must hold exactly the manifest's keys and sizes for the run's files (`--files
  all` or `large`) and layout, then `HeadObject` goes to every split part, every object over
  64 MiB and every 40th other object (about 250 on the whole tree, every object of a
  large-files run). A blob-beam run's objects are in spark-pm's staged layout and must show
  the manifest's `whole-parts`, and on BLAKE3 metadata runs its `blake3` and `whole-blake3`;
  on no-BLAKE3 and report runs every sampled object must have a CRC-64/NVME. A report run's
  BLAKE3 of every object and every split file, from its upload result, must equal the
  manifest's, checked locally with no request. A tool's objects are one per
  file at the file's own path (`--layout whole`) with no metadata, and a CRC-64/NVME is
  compared when S3 has one; `checksum_types` counts what S3 reported. Any CRC-64/NVME S3
  reports must equal the CRC of the bytes written.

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
`x-amz-checksum-mode: ENABLED`, which blob-beam sends. To dry-run the P4b plan, run a copy of
the script with `bb-nob3-` replaced by `bb-` (BLAKE3 labels), `BENCH_PLAN=p4b
P4B_CONNS="8 16 32" BENCH_NIC_GBPS=1` (so the gate opens on a local server),
`BENCH_SCALE=0.02 BENCH_SPLIT_BYTES=268435456` and `BENCH_TOOL_SECS=120`; it fetches the
pinned tools from their publishers as the paid run does. The `bb-rb3-` run fails there on the
missing CRC only: its verify JSON shows whether every reported BLAKE3 matched.

The download plan needs no copy: its source upload checks only the listing, and its downloads
check BLAKE3 against the manifest, so it runs against RustFS as is. Use `BENCH_PLAN=p4-download
P4D_CONNS="8 16 32" P4D_PROBE_MIB=64 BENCH_SCALE=0.02 BENCH_SPLIT_BYTES=268435456
BENCH_TOOL_SECS=120`; the tools come from their publishers as in the paid run.

## The paid run

Following private-workbench `ops/cloudlease/machines-deploy.md` ("Large Spot builds and
CloudFront staging"), from `code`:

1. Mint the run's credentials into a mode 600 env file (step 7), with
   `RUN=blob-beam-bench-1` and `STAGE_HOURS=2`.
2. Put `s3-bench` under `staging/blob-beam-bench-1/bin/` with `main`'s default profile
   (the run's own credentials work only inside the VPC).
3. Pick the class. It must guarantee NVMe instance store and a default-card network
   baseline of at least 100 Gbps, so blob-beam's ceiling is not the NIC's: P4 already moved
   about 56 Gbps. cloudlease's requirement-based classes (master `36b201e`) set no network
   floor, so their 96-vCPU NVMe class also offers 25 and 37.5 Gbps types. P4b asks for
   `aws-96c-nvme-100g-x86`, x86_64 with 96 vCPUs, at least 192 GiB, at least 30,000 GB of
   NVMe and `min_network_gbps` 100, excluding `i7ie*`: that leaves i3en.24xlarge, P4's machine
   (8 x 7,500 GB NVMe, 100 Gbps), in us-east-1f, 1b and 1d, at a $3.20 Spot limit
   (`price_per_hour_usd` $3.21 with the 40 GiB root and IPv4).
4. Check `homebased pool list`, then create the pool and submit the job. The spend cap keeps
   the machine within P4b's $3 for the machine and S3 together; the tool runs have their own
   estimate-checked limits:

   ```sh
   homebased pool create blob-beam-bench --machine-class aws-96c-nvme-100g-x86 --max 1 \
     --slots 1 --deadline 50m --spend-cap 2.75 --job-retries 0 --idle-limit 2m \
     --stall-after 15m --env-file ~/.config/cloudlease/stage-blob-beam-bench-N.env
   homebased ci run --class blob-beam-bench --repo https://github.com/avencera/blob-beam.git \
     --commit <commit> --kill-after 35m -- env BENCH_PLAN=p4b BENCH_BUDGET_SECS=1800 \
     bench/p4-job.sh <s3-bench sha256>
   ```

   For the download plan, the same pool with `--deadline 40m --spend-cap 2.00` and
   `--kill-after 30m -- env BENCH_PLAN=p4-download BENCH_BUDGET_SECS=1500`. Its first run
   took 19 minutes of machine (a 16-minute job plus boot and release, about $0.82 at the
   $2.61/h Spot price) and about $0.17 of requests, about $1.00 in all
   ([RESULTS-DOWNLOAD.md](RESULTS-DOWNLOAD.md#real-s3-at-100-gbps)).

   The job's log holds the results, but a pool machine may stop serving it once the job
   ends, and the idle limit releases the machine minutes later, taking the log with it. So
   the job also leaves its results tar and its whole log in the bucket (step 5); fetch the
   log too while the machine still serves it.
5. The job deletes everything else under the run before it exits, on success, failure or a
   signal, then puts `results/results.tgz` and `results/job.log` there, and stops starting runs (and stops a run's uploader) after `BENCH_BUDGET_SECS`
   (40 minutes by default, 30 for P4b) so that cleanup ends well inside `--kill-after`. Its
   trap cannot help when the machine is lost, when the job never fetched `s3-bench`, or with
   multipart uploads a killed uploader left open, which `ListObjectsV2` does not show and the
   run's credentials cannot list. So once the job has ended, however it ended, run
   `sweep-run.sh` from `code` with `main`'s default profile. It copies the results out,
   aborts every multipart upload left open under the run, deletes everything under it, and
   exits non-zero unless the run then holds no object and no open upload; the run's cleanup
   is complete only once it exits 0. Then check that no `clm-managed` instance is left and
   delete the env file:

   ```sh
   bench/sweep-run.sh cloudlease-staging-805695164769-us-east-1 \
     staging/blob-beam-bench-1/ ./p4-results/
   ```

The job prints its results as a base64 tar between `P4 RESULTS BEGIN` and `P4 RESULTS END`,
the same tar it leaves as `results/results.tgz`.

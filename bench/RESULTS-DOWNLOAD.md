# Download results

From real S3 on a 100 Gbps machine, blob-beam downloaded the 154.0 GiB large set at
**7.52 GiB/s** with 192 connections: **2.2x** s5cmd and **3.8x** the AWS CLI's CRT client on
the same objects, and 96% of the rate a direct-write probe got from the destination disks
([Real S3 at 100 Gbps](#real-s3-at-100-gbps)). Against a local range server with no rate cap,
the new download path is **30x** the old one on the same tree ([Local benchmark](#local-benchmark)).

## What changed

Uploads reached 8.84 GiB/s on a 100 Gbps machine once their parts were read around the page
cache with `O_DIRECT` ([RESULTS-READ-PATH.md](RESULTS-READ-PATH.md),
[RESULTS-UPLOAD.md](RESULTS-UPLOAD.md)). Downloads still had the problems uploads had before
that, and two of their own:

- every chunk was written through the page cache with a buffered `pwrite`, by up to 16 workers
  per file, and dropped from it with `posix_fadvise(DONTNEED)` chunk by chunk
- a BLAKE3 check read the whole file back after the download
- a split file was downloaded into part files and then copied, one join at a time, into the
  joined file
- small files shared the connection pool with large ones and finished as a tail

The new path:

- writes ranged downloads around the page cache (`WriteMode::Direct`)
- hashes BLAKE3 in memory as each chunk lands; chunks are powers of two, so each is a subtree
  of the file's BLAKE3 tree, and the chunk hashes are saved in the resume state
- downloads split files straight into the joined file
- gives small files their own lane with a reserved share of the connections, and starts large
  files largest first

## Real S3 at 100 Gbps

**Machine:** one Spot i3en.24xlarge in us-east-1d: 96 vCPUs (Xeon Platinum 8175M), 748 GiB,
8 x 7,500 GB NVMe in RAID 0 (ext4), a 100 Gbps ENA NIC, Ubuntu 24.04, kernel 7.0.0-1018-aws.
It reached a same-region bucket through a VPC gateway endpoint.

**The tree:** the 155 GiB benchmark tree from [RESULTS-UPLOAD.md](RESULTS-UPLOAD.md): 9,213
files and 154.9 GiB. Files over 24 GiB are staged as parts, so the bucket holds 9,217 objects.
The **large set** is its 16 largest files, 20 objects and 154.0 GiB. Three of those files are
split, into 3, 2 and 2 parts.

**Method:** `BENCH_PLAN=download` in `bench/s3-job.sh`
([download plan](README.md#download-plan), [running on AWS](README.md#running-on-aws)).

- Each run starts from an empty directory with the page cache dropped.
- Its time ends once the tool has exited and `sync -f` has flushed the destination file
  system, so a tool that leaves dirty pages behind pays for writing them.
- **GiB/s** is the size divided by that time.
- **Steady** is the receive rate between 10% and 90% of the bytes. blob-beam's comes from its
  own byte counter, the other tools' from `ss` (`s3-bench netsample`).
- **CPU** is the average number of busy cores out of 96 over the run, user + system.
- blob-beam wrote with `WriteMode::Direct`, 16 MiB ranges (`BENCH_DL_CHUNK`) and 64 small
  streams.
- Each configuration ran once, in the table's order, within 14 minutes. The ratios between
  tools therefore come from single runs a few minutes apart, and would also absorb any drift
  in S3 or the network.

### Results

| Run | Connections | Bytes | Time | GiB/s | Steady | CPU (cores) |
| --- | --- | --- | --- | --- | --- | --- |
| blob-beam `get`, large set | 96 | 154.0 GiB | 28.2 s | 5.47 | 48.8 Gbps | 13.3 (6.8 + 6.5) |
| blob-beam `get`, large set | **192** | 154.0 GiB | **20.5 s** | **7.52** | **66.9 Gbps** | 17.5 (8.7 + 8.8) |
| blob-beam `get`, large set | 256 | 154.0 GiB | 21.8 s | 7.08 | 63.5 Gbps | 14.8 (7.5 + 7.3) |
| blob-beam `get`, large set, 64 MiB ranges | 192 | 154.0 GiB | 27.2 s | 5.65 | 50.2 Gbps | 13.2 (6.2 + 7.0) |
| s5cmd 2.3.0, large set | 20 workers x 192 (peak 2,350 open) | 154.0 GiB | 45.8 s | 3.36 | 41.5 Gbps | 68.1 (2.5 + 65.6) |
| AWS CLI 2.40.4 (CRT), large set | CRT's own (peak 252 open) | 154.0 GiB | 77.9 s | 1.98 | 22.2 Gbps | 8.0 (2.0 + 6.0) |
| blob-beam `sync`, full tree | 192 | 154.9 GiB | 22.3 s | 6.96 | 64.5 Gbps | 16.9 (8.4 + 8.5) |
| blob-beam `get` + BLAKE3, full tree | 192 | 154.9 GiB | 21.8 s | 7.12 | 64.7 Gbps | 23.8 (12.7 + 11.1) |
| blob-beam stage + BLAKE3, full tree | 192 | 154.9 GiB | 24.0 s | 6.45 | 64.0 Gbps | 19.6 (10.8 + 8.8) |

- **The connection sweep** went 96, 192, 256, and stopped there because 256 did not beat 192
  by 5%. The best count, 192, was then retried with 64 MiB ranges (`BENCH_DL_CHUNK_ALT`),
  which were slower.
- **The other tools:** on the same 20 objects, blob-beam at 192 connections was **2.2x**
  s5cmd and **3.8x** the AWS CLI's CRT client. s5cmd spent about 66 cores of system CPU to
  blob-beam's 9.
  - s5cmd ran 20 workers, each with `--concurrency 192 --part-size 16`, the per-file settings
    from the [upload comparison](README.md#upload-comparison-plan).
  - The AWS CLI ran with `preferred_transfer_client = crt`, `target_bandwidth` set to
    100 Gbps, and checksum validation set to `when_required`.
- **The full tree** adds 9,197 small files. `sync` and `get` stayed within 8% of the
  large-set rate, and stage within 15%.
  - `get` with BLAKE3 hashed every file in memory as it landed and ran 21.8 s, against
    22.3 s for `sync` without a digest.
  - stage (`pull-stage`'s plan over SigV4) joined the three split files in place and wrote
    9,213 files in 24.0 s.
- **No run** had a retry or a 503 `SlowDown`.

### What limits it

blob-beam's best run used 64% of the NIC. It did use all of its connections: at the 10th
percentile, 99.5% of them were busy. The destination disks look like the limit.

- A write probe of 16 `dd` writers with `oflag=direct` (`BENCH_DL_PROBE_MIB`, 4 GiB each)
  wrote 64 GiB in 8.13 s. That is 7.87 GiB/s, or 67.6 Gbps.
- That probe is within 1% of blob-beam's steady 66.9 Gbps, and blob-beam's 7.52 GiB/s is
  96% of it.
- More connections did not help, and 256 was slower than 192.

The probe is only a lower bound for the disks, and no profile was taken, so this is an
inference rather than a measured cause. An upload from the same machine read the tree from
those disks at 9.96 GiB/s.

### Verification

`s3-bench check-download` checked every run against the tree's manifest after its time had
stopped. Every run passed.

- **Names and sizes:** every file, on every run.
- **BLAKE3** (`BENCH_DL_CHECK` sets how many files are hashed):
  - large set: all 20 objects;
  - full tree: 251 files, every large file plus a sample of small ones;
  - stage: 247 files, with the joined files checked whole.

### Cost

- **Machine:** 18 min 44 s from launch to termination, 985 s of it the job. That is about
  $0.82 at the $2.61/h Spot price, or $1.00 at the $3.21/h the job budgets for.
- **Requests:** an estimated 20,912 PUTs (the source upload) and 161,289 GETs, about $0.17.
- **In all,** about $1.00, and at most $1.17. Billing was not checked.

The job deleted its 9,218 objects on exit, and `bench/sweep-run.sh` then found no objects or
open multipart uploads left.

## Local benchmark

### Setup

**Machine:** a container on an Intel Core Ultra 7 270K Plus (24 cores), 55 GiB of memory,
kernel 7.0.0-43-generic. The download directory is on XFS on an NVMe disk shared with the
host's other containers. The host was shared, and its load average moved between 5 and 470
during these runs, which matters a lot (see [Host load](#host-load)).

**The benchmark:** `just bench-download`, which runs `bench_download` in
`tests/bench_download.rs`. An in-process HTTP/1.1 range server serves a 19 GiB tree from one
in-memory random pattern (no disk reads on the server side) to `run_bulk`, the way `sync`,
`manifest` and `pull-stage` download. The test then checks every file's BLAKE3 against the
tree. The tree holds:

- 3 split files of 6, 4 and 3 GiB (plus odd bytes), cut into 2 GiB parts, joined on download
- 6 large files from 100 MiB to 2 GiB, with odd tail lengths
- 9,000 small files (1 byte to 150 KiB, median about 75 KiB)

Settings for every run below:

- 96 connections, 16 range workers per file, 8 large files at once, 16 MiB chunks
- **1100 Mbit/s per connection** (96 x 1100 Mbit/s is 105.6 Gbit/s in all) and 10 ms of
  latency per request
- 64 small streams

User and system CPU are percentages of all 24 cores over the run, and include the server,
which runs in the same process.

`just bench-download` defaults to 400 Mbit/s per connection, so these runs set the cap, and
the rest of each configuration, through `BLOB_BEAM_DL_BENCH_*` variables:

```sh
# the full tree (DIGEST=none or blake3, SIZES=known or unknown, WRITE=direct or buffered)
BLOB_BEAM_DL_BENCH_CONN_MBPS=1100 BLOB_BEAM_DL_BENCH_DIGEST=blake3 \
  BLOB_BEAM_DL_BENCH_SIZES=known just bench-download
# the quarter-scale runs (CONN_MBPS=0 removes the cap)
BLOB_BEAM_DL_BENCH_CONN_MBPS=0 BLOB_BEAM_DL_BENCH_SCALE_DIV=4 \
  BLOB_BEAM_DL_BENCH_SMALL_FILES=0 BLOB_BEAM_DL_BENCH_DIGEST=none just bench-download
```

**Before** is blob-beam 0.2.0 with only the benchmark added. **After** has the changes above.
Each configuration ran before and after back to back, with the order alternating between
rounds so drift hits both builds.

### Quarter-scale tree

On a quiet host (load average 5 to 9), a quarter-scale tree (4.6 GiB) with no small files, no
digest:

| Build and setting | GiB/s | Wall time | System CPU |
| --- | --- | --- | --- |
| before, no rate cap | 0.15 | 30.9 s | 4.2% |
| after, 1100 Mbit/s per connection | **3.69** | 1.2 s | 14.4% |
| after, no rate cap | **4.50** | 1.0 s | 17.5% |
| after, no rate cap, buffered writes to tmpfs (`/dev/shm`) | 6.45 | 0.7 s | 68.9% |

Uncapped, that is **30x** the old download path on the same tree. The tmpfs row writes to
memory, so it shows what the client can move without a disk. It spends four times the system
CPU on the page cache to do it.

### The full tree

Three rounds of each configuration, at load averages from 33 to 165. Ranges are across the
three runs.

| Configuration | Build | GiB/s | Wall time | User CPU | System CPU | Small-file tail | After the last byte | Peak RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| no digest, sizes listed | before | 0.10 to 0.11 | 168 to 190 s | 0.2 to 0.3% | 1.8 to 2.7% | 62 to 76 s | 35 to 79 s | 990 to 1,957 MiB |
| | after | **0.25 to 0.51** | 37 to 77 s | 0.3 to 0.6% | 1.3 to 2.3% | **3 to 7 s** | **0.02 to 0.04 s** | 848 to 932 MiB |
| BLAKE3, sizes listed | before | 0.10 to 0.14 | 135 to 184 s | 0.8 to 1.1% | 4.0 to 6.0% | 59 to 80 s | 36 to 51 s | 5,230 to 8,785 MiB |
| | after | **0.23 to 0.29** | 65 to 82 s | 1.5 to 1.7% | 1.4 to 1.5% | **4 to 14 s** | **0.03 to 0.08 s** | 890 to 900 MiB |
| | after, `WriteMode::Buffered` | 0.22 to 0.54 | 35 to 86 s | 0.7 to 1.4% | 9.9 to 18.8% | 5 to 22 s | 6.6 to 20.9 s | 897 to 908 MiB |
| BLAKE3, sizes probed | before | 0.11 to 0.13 | 151 to 179 s | 0.8 to 0.9% | 4.3 to 6.2% | 49 to 79 s | 26 to 40 s | 5,066 to 8,509 MiB |
| | after | **0.23 to 0.29** | 66 to 83 s | 1.4 to 1.7% | 1.4 to 1.6% | **7 to 8 s** | **0.02 to 0.06 s** | 901 to 916 MiB |

- **The small-file tail** is the time from the last large file finishing to the last small
  file finishing. It fell from about a minute to a few seconds: small files keep
  `min(small_streams, connections / 4)` connections while any remain, and a small file of known
  size takes one `GET` without a `HEAD`.
- **After the last byte** is the time between the server sending its last byte and the
  download returning. Before, that was the BLAKE3 read-back plus the serial part joins, 26 to 79
  seconds. After, nothing is read back and split files are written in place, so it is tens of
  milliseconds.
- **Requests** fell from 19,205 to 10,215 when sizes are listed, since small files take no
  `HEAD`. With probed sizes it is 19,221 against 19,205 before.
- **Minor page faults** fell from 1.0 to 1.7 million to 0.22 to 0.29 million, and **peak
  RSS** from up to 8.8 GiB to under 0.95 GiB. The old BLAKE3 check memory-mapped each finished
  file to read it back, which is most of the old RSS with a digest.
- **Buffered writes** cost 10 to 19% system CPU against 1.4 to 1.5% for direct writes on the
  same runs, and leave 7 to 21 seconds at the end for dirty pages to reach the disk and leave
  the cache. That is the page-cache work `WriteMode::Direct` avoids.

### Host load

The full-tree rates above are well under the 12.3 GiB/s the rate cap allows, and the run used
about one core. The limit is the shared host, not the client. The same quarter-scale run with
no small files and the 1100 Mbit/s cap went:

| Load average | GiB/s |
| --- | --- |
| 9 | 3.69 |
| 165 | 0.25 |

The full tree without small files ran at 0.54 GiB/s at a load of 129, and the full tree with
them at 0.24 GiB/s at a load of 184. Those runs are too noisy to separate the tree's size or
the small files from the load, but the quarter-scale pair alone shows the load costing 15x.
The before build ran at 0.10 to 0.15 GiB/s at every load, which fits a bottleneck inside the
old download path rather than in the host.

### Profile

`perf record -g` of one full-tree run each, BLAKE3 with listed sizes, at a high host load
(the before run took 160.8 s at 0.12 GiB/s, the after run 86.3 s at 0.22 GiB/s):

| | Before | After |
| --- | --- | --- |
| CPU cycles (P-cores + E-cores) | about 1.13 x 10^12 | about 8.4 x 10^10 |
| share of samples in the kernel | 92% | 56% |
| top user symbol | none above 2% | `_blake3_hash_many_avx2`, 26% |

The after run spent **13x fewer cycles** on the same bytes, and about **22x fewer kernel
cycles**. Its largest user cost is the BLAKE3 it was asked to compute, then `memmove` (7%),
copying network buffers into the aligned write buffers. The container hides kernel symbols
(`kptr_restrict` is 1), so the kernel samples are not attributed to functions, and this
profile does not show whether the old path's kernel time is page-cache lock contention, as it
was on uploads.

## Not measured

- Before and after on real S3. The S3 runs measure only the new path, once per
  configuration on one machine, with no profile. The local runs stand in a rate cap for the
  link and a fixed latency for S3's per-request cost.
- A quiet host for the local full tree. The alternating order keeps the before and after
  comparison fair, but the absolute full-tree rates are the host's.
- macOS (`F_NOCACHE`). CI runs the write-path tests on macOS, but it was not benchmarked.

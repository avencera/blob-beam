# Download results: the bulk download path, measured locally

blob-beam's uploads reached 8.84 GiB/s on a 100 Gbps machine once parts were read around the
page cache ([RESULTS-P3D.md](RESULTS-P3D.md), [RESULTS-P4.md](RESULTS-P4.md)). Downloads still
had the problems uploads had before that change, and two of their own:

- every chunk was written through the page cache with a buffered `pwrite`, by up to 16 workers
  per file, and dropped from it with `posix_fadvise(DONTNEED)` chunk by chunk
- a BLAKE3 check read the whole file back after the download
- a split file was downloaded into part files and then copied, one join at a time, into the
  joined file
- small files shared the connection pool with large ones and finished as a tail

This change writes ranged downloads around the page cache (`WriteMode::Direct`), hashes BLAKE3
in memory as each chunk lands (power-of-two chunks, each a subtree of the file's tree, saved in
the resume state), downloads split files straight into the joined file, and gives small files
their own lane with a reserved share of the connections, while large files start largest first.

This file measures it on one local machine against an in-process range server. No cloud
machine was used, so the 100 Gbps ceiling itself is not measured here.

## Setup

**Machine: `code`**, an Incus container on an Intel Core Ultra 7 270K Plus (24 cores), 55 GiB
of memory, kernel 7.0.0-43-generic. The download directory is on XFS on an NVMe disk that the
host shares with its other containers. The host is shared, and its load average moved between
5 and 470 during these runs, which matters a lot (see [Host load](#host-load)).

**The benchmark:** `just bench-download`, which runs `bench_download` in
`tests/bench_download.rs`. An in-process HTTP/1.1 range server serves a 19 GiB tree from one
in-memory random pattern (no disk reads on the server side) to `run_bulk`, the way `sync`,
`manifest` and `pull-stage` download. The harness then checks every file's BLAKE3 against the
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
# the quarter-scale headline runs (CONN_MBPS=0 removes the cap)
BLOB_BEAM_DL_BENCH_CONN_MBPS=0 BLOB_BEAM_DL_BENCH_SCALE_DIV=4 \
  BLOB_BEAM_DL_BENCH_SMALL_FILES=0 BLOB_BEAM_DL_BENCH_DIGEST=none just bench-download
```

**Before** is blob-beam 0.2.0 with only the benchmark added (`883dcbe`). **After** is this
branch. Each configuration ran before and after back to back in one homebased task, with the
order alternating between rounds so drift hits both builds.

## Headline

On a quiet host (load average 5 to 9), a quarter-scale tree (4.6 GiB) with no small files, no
digest:

| Build and setting | GiB/s | Wall time | System CPU |
| --- | --- | --- | --- |
| before, no rate cap | 0.15 | 30.9 s | 4.2% |
| after, 1100 Mbit/s per connection | **3.69** | 1.2 s | 14.4% |
| after, no rate cap | **4.50** | 1.0 s | 17.5% |
| after, no rate cap, buffered writes to tmpfs (`/dev/shm`) | 6.45 | 0.7 s | 68.9% |

Uncapped, that is **30x** the old download path on the same tree. The tmpfs row writes to memory, so it
shows what the client can move without a disk. It spends four times the system CPU on the
page cache to do it.

## The full tree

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

An earlier round of three runs each had the same shape (before 0.10 to 0.15 GiB/s, after 0.20
to 0.39 GiB/s, tail 55 to 80 s before against 22 to 27 s after), but its rate limiter reset its
debt after every sleep, so its absolute rates are not comparable and it is not tabled here.

## Host load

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
The before build ran at 0.10 to 0.15 GiB/s at every load,
which fits a bottleneck inside the old download path rather than in the host.

## Profile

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
(`kptr_restrict` is 1), so the kernel samples are not attributed to functions here, and
whether the old path's kernel time is page-cache lock contention, as on uploads, is not
established by this profile.

## Not measured

- A real 100 Gbps link and real S3. The rate cap stands in for the link and the latency for
  S3's per-request cost.
- A quiet host for the full tree. The interleaving keeps the before and after comparison fair,
  but the absolute full-tree rates are the host's.
- macOS (`F_NOCACHE`). CI runs the write-path tests on macOS, but it was not benchmarked.

# Read-path results: direct reads for uploads, measured locally

Reading multipart parts with `O_DIRECT`, around the page cache, makes uploads **35% faster
with a third less system CPU** on one local machine against a mock S3 sink (2.64 to 2.67
against 1.88 to 1.98 GiB/s). On real S3 the same change took a 100 Gbps machine from 6.50 to
8.52 GiB/s on the whole tree
([RESULTS-UPLOAD.md](RESULTS-UPLOAD.md#after-the-direct-read-change)).

The real-S3 runs before it ([RESULTS-UPLOAD.md](RESULTS-UPLOAD.md#before-the-direct-read-change))
found that uploads read through the page cache. Their 66 to 76% system CPU went mostly to
page-cache insertion and to contention on the file mapping's lock, and small files finished as
a tail behind the large parts. The direct-read change makes three changes:

- multipart parts are read around the page cache (`ReadMode::Direct`)
- the small lane keeps a share of the connections
- part buffers are aligned for direct reads and are not zeroed before a read

## Setup

**Machine:** 24 cores, 55 GiB of memory, kernel 7.0.0-43-generic, with the tree on one NVMe
disk. The host is shared, so absolute numbers move with its load. Every comparison below
interleaves before and after runs on the same tree.

**The benchmark:** `just bench-read-path`, which runs `bench_read_path` in
`tests/bench_upload.rs`. It uploads a 19 GiB tree to an in-process mock S3 sink, then checks
each object's CRC-64/NVME against the tree's manifest. Before each run it drops every file from
the page cache with `posix_fadvise(DONTNEED)` (Linux only). The tree is written and synced
once, so its pages are clean and the drop should take, but nothing checks that the pages are
gone. The tree holds:

- 3 split files of 6, 4 and 3 GiB (plus odd bytes), cut into 2 GiB ranges, with the last range
  taking whatever is under 4 GiB (so the 3 GiB file is one range)
- 6 large files
- 9,000 small files

The sink limits each connection to a rate and adds latency to each request. The default
settings are:

- 96 connections
- 64 MiB parts
- 400 MB/s and 10 ms of latency per connection
- 64 small streams
- a 4 x N x part memory budget

The knobs are `BLOB_BEAM_READ_BENCH_*`: `CONNECTIONS`, `PART_MIB`, `CONN_MBPS`, `LATENCY_MS`,
`SMALL_STREAMS`, `DIGEST` (`metadata` for BLAKE3 hash-ahead), and `READ` (`direct` or
`buffered`).

**Before** is the library without the change, with only the benchmark added. **After** is the
library with it.

## Results

Two runs or more of each, in the order they ran.

| Run | Before GiB/s | After GiB/s | Before sys CPU | After sys CPU | Small files end, before / after |
| --- | --- | --- | --- | --- | --- |
| c96, 64 MiB, direct | 1.98, 1.88, 1.98 | **2.67, 2.64, 2.67** | 13.5 to 14.6% | **8.6 to 10.3%** | 4.0 to 5.0 s / 7.1 to 7.2 s |
| the same, `READ=buffered` | (as above) | 2.07, 1.95 | 13.5 to 14.6% | 11.8 to 12.4% | 4.0 to 5.0 s / 3.5 to 4.2 s |
| c96, 32 MiB, direct | 1.99 | **2.63** | 10.8% | 9.6% | 4.7 s / 7.2 s |
| c96, 64 MiB, BLAKE3 hash-ahead | 2.05, 2.07 | 2.00, 2.09 | 21.2 to 21.7% | 18.3 to 19.4% | 9.2 to 9.3 s / 9.1 to 9.5 s |
| lanes: 30 MB/s and 25 ms per connection | 1.36, 1.35 | 1.37, 1.34 | 7.5% | 4.6 to 4.7% | 13.4 to 13.6 s / **11.5 to 11.6 s** |

- **Direct reads are 35% faster with a third less system CPU.** Most of what remains is
  network copies and first-touch page zeroing (below). The c96 64 MiB runs went from 9.6 s to
  7.1 s.
- **The page cache is gone from the profile.** The profiles are `perf record -g -F 499` over a
  whole c96 64 MiB run.

  | Share of samples under | Before | After |
  | --- | --- | --- |
  | `filemap_read` | 40.9% | 1.9% |
  | `filemap_add_folio` | 4.7% | 0.2% |
  | `copy_page_to_iter` | 16.0% | 0.7% |
  | `generic_fadvise` | 1.5% | 0.3% |
  | spin-lock slow path (flat) | 6.0% | 0.6% |
  | `iomap_dio_rw` | 0% | 23.7% (mostly faulting in fresh buffers) |
  | `tcp_sendmsg` + `tcp_recvmsg` (client and sink in one process) | 23.9% | 43.6% |

- **Buffered mode did not regress.** With `READ=buffered`, which drops each upload's cache once
  at its end instead of once per part, the after code matches before.
- **Hash-ahead did not regress.** Objects hashed ahead for a BLAKE3 metadata digest still read
  through the page cache, so the upload reads the pages the hash just filled. Their tail is the
  hash stage, unchanged at 2.1 to 2.2 s.
- **The small lane keeps its connections.** In the lanes runs the connections are the
  bottleneck. Before the change, a median of 2 small PUTs were on the wire while large parts
  ran; now there are 23 to 24 of the reserved 24, and the small files finish 2 s sooner.
- **The small-file tail at 400 MB/s has a different cause.** Large parts now end 3 s sooner
  (6.5 s against 9.6 s), so the 9,000 small files, latency-bound at 64 streams, end 0.6 to
  0.9 s after them. Connections are not the limit: a median of 6 small PUTs are on the wire
  against 24 reserved. Each small file waits on its own read and the sink's latency.

  | Tail experiment | GiB/s | Small files end | Large parts end |
  | --- | --- | --- | --- |
  | 256 small streams | 2.78, 2.92 | 4.8, 5.7 s | 6.8, 6.5 s (no tail) |
  | 48 connections | 2.84, 2.94 | 6.7, 6.5 s | 5.9, 5.7 s |

  So the tail is a matter of small-lane concurrency, and the default stays at 64 small streams
  unless real S3, where per-request latency is higher, shows otherwise. 48 connections are faster than 96 here because this one disk, not the sink, is the limit for
  direct reads.

## Choosing direct reads

[`readbench.c`](readbench.c) reads one 16 GiB file from a cold page cache with N threads,
each reading 64 MiB parts (32 MiB in the last two rows) into its own 4 KiB-aligned buffer.
Build and run it with `cc -O2 -pthread bench/readbench.c -o readbench`, then
`./readbench FILE THREADS PART_MIB buf|drop|dontcache|direct`. The CPU-seconds come from
`/usr/bin/time`:

| Mode | GB/s | sys CPU-seconds |
| --- | --- | --- |
| buffered `pread` | 3.12 | 23.4 |
| buffered + `fadvise(DONTNEED)` per part (the old default) | 3.52 | 9.2 |
| `preadv2(RWF_DONTCACHE)` | 3.69 | 8.4 |
| `O_DIRECT` | **4.79** | **3.7** |
| 48 threads, 32 MiB, `fadvise(DONTNEED)` per part | 3.75 | 7.1 |
| 48 threads, 32 MiB, `O_DIRECT` | **5.00** | **2.7** |

`RWF_DONTCACHE` still adds every folio to the page cache and removes it, under the same mapping
lock, so it is no better than the per-part drop. `O_DIRECT` skips the cache, which is why it is
the default. It falls back to buffered reads where it cannot work:

- the filesystem refuses it (tmpfs, or a kernel without `STATX_DIOALIGN`)
- a range's offset or the part size is off the filesystem's alignment
- the upload is a single `PutObject`. Each small file is its own mapping, so there is no lock
  to contend; its unaligned tail would be most of the file, and the bytes are few.
- the object was hashed ahead, as above

On macOS the reads use `F_NOCACHE`.

## Buffer faults

- **Before:** a c96 64 MiB run takes 3.20M minor faults. That is 12.2 GiB, which is
  2 x 96 x 64 MiB: the first touch of every part buffer the large lane can hold (two workers
  per connection, one buffer each). The pool does not churn: the budget holds 4 x N parts and
  the large lane never holds more than 2 x N, so no buffer is freed or reallocated during a
  run. The real-S3 runs' 8 x N budget leaves even more room. `kernel_init_pages`, the kernel
  zeroing those fresh pages, is 14% of samples before and after. The after code also stopped
  zeroing each buffer in user space before its first read, so the first touch now happens on
  the reading thread.
- **Transparent huge pages were tried and removed.** This host has THP `enabled=madvise` and
  `defrag=madvise`, the kernel's default. Under that setting every `MADV_HUGEPAGE` fault runs
  direct compaction, and this host's memory is fragmented:
  - `compact_stall` reached 18.2M, 17.8M of them failed
  - 1.9M THP fault fallbacks against 532k huge-page allocations
  - 33% of samples under `compact_zone` and 36% under `do_huge_pmd_anonymous_page`
  - 5.6M to 6.4M TLB shootdowns per run, against thousands without it
  - 26 to 34% system CPU

  Without it, the same runs are faster (2.64 to 2.67 against 2.07 to 2.44 GiB/s), and the
  faults stay at 3.2M. Huge pages could help on a freshly booted machine, but on a fragmented
  one they cost far more than the faults they save.
- **The real-S3 start-up phase and 32 MiB system CPU (not explained).** Those runs used the
  old pool of plain `Vec<u8>` buffers, with no huge pages, and a budget of 8 x N parts against
  at most 2 x N in use, so their buffers did not churn either. hyper writes bodies in 64 KiB
  slices (`WRITE_SLICE` in `src/client.rs`), so there are no large transient allocations. That
  leaves two suspects for their 337k TLB shootdowns/s:
  - NUMA balancing on the two-socket i3en.24xlarge, migrating pages between nodes
  - glibc trimming per-thread arenas with `madvise(MADV_DONTNEED)`

  Neither can be checked here: this machine has one socket and NUMA balancing off, and in its
  container perf tracepoints are unavailable and the TLB count is host-wide. Telling them apart
  needs `numa_*` and `pgmigrate_*` from `/proc/vmstat` on the i3en.24xlarge.

## Not yet measured on real S3

The real-S3 comparison after this change ran direct reads only, at 96, 192 and 256
connections. These runs (labels from [README.md](README.md#upload-runs)) would cover the rest:

```sh
BENCH_RUNS="bb-nob3-c96-p64 bb-nob3-c96-p64-buffered bb-nob3-c96-p32 bb-c96-p64"
```

- `bb-nob3-c96-p64` and `bb-nob3-c96-p64-buffered`: direct reads against buffered reads on
  one machine
- `bb-nob3-c96-p32`: the unexplained 32 MiB slowdown
- `bb-c96-p64`: the BLAKE3 hash-ahead format, which reads hashed-ahead objects buffered but
  gets the lane share and the pool changes

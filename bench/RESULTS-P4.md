# P4 results: blob-beam uploads on a 100 Gbps Spot machine

**Machine: i3en.24xlarge** (Spot, us-east-1b; four machines of the same type between 6:56 and
8:09 PM CT on 2026-12-01): 96 vCPU (Intel Xeon Platinum 8259CL, Cascade Lake), 748 GiB of
memory, **100 Gbps NIC baseline** (ENA), **8 x 7.5 TB NVMe instance-store disks in RAID 0**
(ext4, 54 TiB), Ubuntu 24.04, kernel 7.0.0-1018-aws. It uploaded to the cloudlease staging
bucket in us-east-1 through the VPC's S3 gateway endpoint.

The machines came from cloudlease class `aws-nvme-02` (i3en.24xlarge, i7ie.24xlarge,
m5dn.24xlarge, m6idn.16xlarge), the fastest-NIC class with Spot capacity that evening; every
pool got an i3en.24xlarge. spark-pm's release machine, c6id.24xlarge, had no capacity in any of
our zones, so the numbers here are for this box, not the release machine.

## Headline

**P4b update:** after the read-path change (P3d), the same machine type reached **8.84 GiB/s**
(76% of the NIC over the whole run, 93% in the steady phase). See
[P4b](#p4b-after-the-read-path-change). The rest of this headline is the P4 run.

Without BLAKE3, which is the transfer alone (hashing is a separate step):

| | GiB/s | Share of the 100 Gbps NIC |
| --- | --- | --- |
| the benchmark driver's defaults: 48 connections, 64 MiB parts | **3.79** | 33% |
| best with blob-beam's page-cache drop: 96 connections, 64 or 128 MiB parts | **5.52 to 6.38** | 47 to 55% |
| 192 connections with the page-cache drop | **4.82 to 5.06** | 41 to 44% |
| best with the page cache kept: 96 or 192 connections, 64 MiB parts | **6.48 / 6.50** | 56% |
| steady phase of that best run (1 s windows, 190 requests on the wire) | 10 to 11.5 GB/s | 80 to 92% |

**The ceiling is in blob-beam's read path.** blob-beam reads each part with a buffered `pread`
from up to 2 x N workers, and drops it from the page cache with `posix_fadvise(DONTNEED)` once S3
acknowledges it. Those workers contend for the page-cache lock of the few large files they read.

- Profiled in its slow phase (`bb-nob3-c96-p32`), **60.4% of all CPU time** was
  `posix_fadvise` → `generic_fadvise` → `mapping_try_invalidate` → `__remove_mapping` spinning
  on the file mapping's lock. Meanwhile system CPU ran at 66 to 76% and only 21 to 38 of 96
  parts were on the wire.
- Turning the drop off (`--keep-page-cache`) gave 192 connections **6.50 GiB/s**, against 4.82
  to 5.06 GiB/s with the drop (+29 to +35%).
  - With 96 connections and 64 MiB parts it gave 6.21 to 6.48 GiB/s, against 5.52 to 6.38.
  - It did nothing for 128 MiB parts.
  - The keep runs ran on a different machine (same type) from the drop runs, so this compares
    hosts as well as settings. A same-host A/B is still to do.
- With the drop off, system CPU is still 39 to 67%, and 30% of profile samples land at the end
  of an interrupts-off lock section (`_raw_spin_unlock_irq`), alongside `__filemap_add_folio`.
  That fits the same page-cache lock taken to *insert* the pages being read. The keep profile's
  call graph was not captured, though, so how much of the system CPU is page-cache insertion is
  not established.

**Not the ceiling:**

- **S3 throttling:** no 503s in any of the 26 runs, and 1 retry in all. Per-peer rates are
  mostly within 0.1 to 0.2 of each other (coefficient of variation). One run's slowest peer
  averaged 10 MB/s against a median of 67 (`bb-nob3-c96-p64-keep`). The sampler cannot tell a
  slow S3 front end from a connection the uploader left underfed, so slow front ends are not
  ruled out, only not seen to matter.
- **The NIC:** 56% at most over a whole run, and 80 to 92% in the best steady phase.
- **TLS:** user CPU, which includes rustls, is 3 to 9%. AES-GCM is 0.9 to 2.3% of samples and
  CRC-64 0.9 to 1.9%.
- **Disks:** RAID reads peak at 17.8 GB/s against a 22 GB/s direct-read ceiling.

Without lock contention, a connection carries about 85 to 90 MB/s (median). At 48 connections
the CPU is 88% idle, and the run is simply 48 connections at that rate. So filling the NIC
needs about 140 or more streams running at full rate, which is exactly where the contention
grows.

Context only, not a same-machine comparison: spark-pm staged the 9.39M release at about 1.87
GiB/s on a c6id.24xlarge (37.5 Gbps), with BLAKE3.

## The next code change

In order of payoff; each line gives the evidence.

1. **Read large parts without the page cache.** Use `O_DIRECT` into aligned pool buffers, which
   removes the page-cache insert, the `fadvise` drop and the copy, or `RWF_DONTCACHE` where the
   kernel has it. Without the drop, 192 connections ran 29 to 35% faster (on another host), and
   system CPU stayed at 39 to 67% with page-cache insertion the likely remaining cost. The disks
   give 22 GB/s to direct reads, which is more than the NIC. This is the change to make and then measure; it was not tried here.
   Until then, `drop_page_cache: false` is the cheap win on a dedicated machine with free
   memory.
2. **Give the small lane its own connections.** Both lanes queue on one FIFO semaphore of N
   permits (`src/transport.rs:75`). While large parts run, the small lane has a median of 0 to
   15 of its 64 PUTs on the wire, usually 1 to 4. The 9,185 small files then finish as a tail of
   up to 4.1 s (2 to 18% of wall time), at about 0.13 GB/s with 64 latency-bound PUTs.
   Reserving a few permits for small PUTs, or starting them first, removes the tail.
3. **The start-up phase at high connection counts.** At 192 connections, even with the page
   cache kept, the first 10 s ran at 1 to 9 GB/s with 87 to 97% system CPU before reaching 10
   to 11 GB/s.
   - Faulting in fresh buffers explains only the first 2 s, at 4.5 M page faults/s.
   - From the 4th second, faults are near zero while system CPU stays high. That looks like
     the read-path contention, with the largest files read first, but it was not profiled.
4. **Not memory.** The scheduler caps large-part workers at `min(buffers, 2 x connections,
   parts)` (`src/upload/scheduler.rs:957`), and each worker holds one part buffer. So large-part
   buffers never exceed 2 x N x part size, and peak buffered bytes stayed within 2% of that,
   small PUTs included. The other three quarters of the 8 x N x part size budget went unused.
5. **Not 32 MiB parts.** They run at half the speed of 64 MiB (2.82 to 3.03 GiB/s), with 68
   to 86% system CPU and only 34 to 40 parts on the wire, even with the page cache kept
   (337k TLB shootdowns/s there). The cause is not established. Use 64 to 128 MiB.

Defaults: 96 connections and 64 to 128 MiB parts while the page-cache drop stays. 192
connections pay off only once the read path stops contending.

## No-BLAKE3 runs

Jobs 4 to 6 ran from 7:43 to 8:08 PM CT. Every run used the same tree from a
dropped page cache, `--digests none` (S3's full-object CRC-64/NVME is the only check), 8 x N x
part size of buffer budget, and was verified and deleted before the next.

- Job 4 climbed 48, 96 and 192 connections with 64 MiB parts. It stopped at 192, which gained
  under 5% (it lost 8%). It then ran 32 and 128 MiB parts at 96 connections and one profiled
  repeat.
- Job 5 profiled the two slow settings.
- Job 6 repeated them with the page cache kept.

| Job | Run | Conns | Part MiB | Page cache | Wall s | GiB/s | % of 100 Gbps | Retries | 503s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4 | `bb-nob3-c48-p64` | 48 | 64 | drop | 40.9 | **3.79** | 33% | 0 | 0 |
| 4 | `bb-nob3-c96-p64` | 96 | 64 | drop | 28.1 | **5.52** | 47% | 1 | 0 |
| 4 | `bb-nob3-c192-p64` | 192 | 64 | drop | 30.6 | **5.06** | 44% | 0 | 0 |
| 4 | `bb-nob3-c96-p32` | 96 | 32 | drop | 55.0 | **2.82** | 24% | 0 | 0 |
| 4 | `bb-nob3-c96-p128` | 96 | 128 | drop | 24.5 | **6.31** | 54% | 0 | 0 |
| 4 | `bb-nob3-c96-p64-perf` | 96 | 64 | drop, profiled | 24.3 | **6.38** | 55% | 0 | 0 |
| 5 | `bb-nob3-c96-p32-perf` | 96 | 32 | drop, profiled | 52.9 | **2.93** | 25% | 0 | 0 |
| 5 | `bb-nob3-c192-p64-perf` | 192 | 64 | drop, profiled | 32.1 | **4.82** | 41% | 0 | 0 |
| 6 | `bb-nob3-c96-p32-keep` | 96 | 32 | keep | 51.1 | **3.03** | 26% | 0 | 0 |
| 6 | `bb-nob3-c96-p64-keep` | 96 | 64 | keep | 23.9 | **6.48** | 56% | 0 | 0 |
| 6 | `bb-nob3-c192-p64-keep` | 192 | 64 | keep | 23.8 | **6.50** | 56% | 0 | 0 |
| 6 | `bb-nob3-c96-p128-keep` | 96 | 128 | keep | 24.4 | **6.35** | 55% | 0 | 0 |
| 6 | `bb-nob3-c96-p64-keep-perf` | 96 | 64 | keep, profiled | 24.9 | **6.21** | 53% | 0 | 0 |

The same setting varies by up to 15% between runs: 96 connections with 64 MiB parts and the
drop gave 5.52, 5.86 (job 3) and 6.38 GiB/s. The difference is how long a run spends in the
contended phase: 11 s, then 0 s, in the two job 4 runs. The profiler (12 s of `perf record -a -g
-e cpu-clock` at 99 Hz) costs little; profiled runs are as fast as their unprofiled repeats.

| Run | Requests on the wire p10 / median / max | Per-stream MB/s p10 / median | Peak buffered / budget GiB | CPU user / sys / softirq, mean (sys p90) | Disk read GB/s mean / max | TLB shootdowns/s | TCP retransmits/s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `bb-nob3-c48-p64` (job 4) | 47 / 48 / 48 | 81.6 / 89.8 | 6.2 / 24 | 3% / 8% / 1% (9%) | 4.2 / 5.2 | 11k | 835 |
| `bb-nob3-c96-p64` (job 4) | 52 / 79 / 96 | 58.6 / 85.3 | 12.2 / 48 | 5% / 32% / 3% (66%) | 6.1 / 9.7 | 158k | 1138 |
| `bb-nob3-c192-p64` (job 4) | 64 / 124 / 192 | 37.0 / 57.0 | 24.1 / 96 | 6% / 63% / 4% (91%) | 5.5 / 17.8 | 436k | 367 |
| `bb-nob3-c96-p32` (job 4) | 22 / 34 / 96 | 42.1 / 73.0 | 6.2 / 24 | 3% / 68% / 3% (82%) | 3.0 / 6.2 | 86k | 797 |
| `bb-nob3-c96-p128` (job 4) | 63 / 96 / 96 | 81.6 / 90.6 | 24.2 / 96 | 7% / 18% / 2% (41%) | 7.0 / 17.6 | 69k | 845 |
| `bb-nob3-c96-p64-perf` (job 4) | 64 / 94 / 96 | 53.4 / 86.6 | 12.2 / 48 | 6% / 19% / 3% (30%) | 7.0 / 10.0 | 38k | 936 |
| `bb-nob3-c96-p32-perf` (job 5) | 23 / 37 / 96 | 29.1 / 70.9 | 6.2 / 24 | 3% / 72% / 2% (90%) | 3.2 / 5.8 | 58k | 686 |
| `bb-nob3-c192-p64-perf` (job 5) | 64 / 129 / 192 | 37.9 / 52.9 | 24.2 / 96 | 6% / 66% / 4% (94%) | 5.2 / 13.7 | 392k | 549 |
| `bb-nob3-c96-p32-keep` (job 6) | 18 / 40 / 96 | 29.9 / 62.4 | 6.2 / 24 | 4% / 86% / 3% (96%) | 3.3 / 8.5 | 337k | 587 |
| `bb-nob3-c96-p64-keep` (job 6) | 64 / 96 / 96 | 57.5 / 81.7 | 12.2 / 48 | 6% / 39% / 3% (89%) | 7.2 / 11.8 | 134k | 860 |
| `bb-nob3-c192-p64-keep` (job 6) | 54 / 163 / 192 | 32.5 / 52.4 | 24.2 / 96 | 9% / 67% / 7% (93%) | 7.2 / 16.2 | 74k | 960 |
| `bb-nob3-c96-p128-keep` (job 6) | 64 / 96 / 96 | 67.3 / 90.1 | 24.2 / 96 | 6% / 19% / 3% (68%) | 7.0 / 14.9 | 70k | 945 |
| `bb-nob3-c96-p64-keep-perf` (job 6) | 60 / 96 / 96 | 47.9 / 79.4 | 12.1 / 48 | 7% / 53% / 4% (89%) | 6.9 / 11.9 | 106k | 1000 |

- "Requests on the wire" is `Uploader::counters()` (`UploadPart` plus `PutObject` in flight)
  every 250 ms.
- "Per-stream" is each TCP connection's acknowledged bytes over the measured time it was
  sending, sampled with `ss`.
- CPU is host-wide `/proc/stat`. Disk is the RAID device. TLB shootdowns are the `TLB` line of
  `/proc/interrupts`, summed over CPUs. All are once a second over each run's window.

### Small-file tail

| Run | Large parts end at s | Tail s (share of wall) | Small PUTs on the wire while large parts run (median) |
| --- | --- | --- | --- |
| `bb-nob3-c48-p64` | 36.8 | 3.5 (9%) | 3 |
| `bb-nob3-c96-p64` | 24.3 | 2.6 (10%) | 3 |
| `bb-nob3-c96-p64-perf` | 19.8 | 3.3 (14%) | 4 |
| `bb-nob3-c96-p128` | 18.5 | 4.1 (18%) | 1 |
| `bb-nob3-c192-p64` | 25.0 | 3.7 (13%) | 2 |
| `bb-nob3-c96-p64-keep` | 21.5 | 1.4 (6%) | 4 |
| `bb-nob3-c192-p64-keep` | 21.8 | 0.3 (2%) | 15 |

### Timelines

Each cell: second of the run, requests on the wire, GB/s of parts and objects S3 acknowledged
over that second (whole parts are counted when accepted, so single seconds are lumpy), and
system CPU.

`bb-nob3-c96-p64` (job 4, drop): a contended phase, then a clean one.

```
  1s  74  0.1  50%     2s  64  1.6  94%     3s  37  5.0  74%     4s  87  4.6  65%
  5s  19  7.3  66%     6s  68  3.7  66%     7s  58  6.7  46%     8s  52  5.7  54%
  9s  52  5.6  53%    10s  53  5.0  54%    11s  58  5.5  51%    12s  93  6.1  46%
 13s  96  9.1  16%    14s  96  9.4  13%    15s  79  9.2  18%    16s  96  7.9  30%
 18s  96  9.1  16%    19s  96  9.3  16%    20s  95  9.2  13%    21s  96  9.4  12%
 22s  95  9.1  14%    23s  96  9.4  14%    24s  94  9.1   9%    25s  64  4.1   2%
 26s  63  0.1   1%    27s  64  0.1   1%
```

`bb-nob3-c192-p64-keep` (job 6, keep): a 10 s start-up, then 10 to 11.5 GB/s.

```
  4s  51  0.9  97%     5s 124  2.4  92%     6s 145  5.0  87%     7s 136  5.7  88%
  8s 113  7.6  87%     9s 108  3.5  92%    10s 179  7.8  78%    11s 191 10.5  66%
 13s 125 11.4  81%    14s 191 10.1  72%    15s 190 10.9  66%    16s 190 11.5  74%
 17s 192 10.2  83%    18s 191 10.3  63%    19s 186 11.2  67%    20s 192 11.2  31%
 21s 192 12.2   6%
```

`bb-nob3-c96-p32` (job 4, drop): contended throughout, about 30 of 96 on the wire.

```
  1s  82  0.9  61%     2s  82  3.9  79%     3s  22  4.1  87%     4s  56  0.8  88%
  5s  29  3.7  65%     6s  32  2.7  78%     7s  33  2.6  78%     8s  33  2.8  74%
 ...  (10 to 81 on the wire, 1.9 to 5.3 GB/s, 59 to 82% system CPU, through 48 s)
 49s  78  0.9  90%    50s  60  6.8  73%    51s  94  4.4  66%    52s  63  8.2  31%
 53s  63  0.1   1%    54s  63  0.1   0%
```

### Profiles

`perf record -e cpu-clock -a -g -F 99` for 12 s from the 4th second of the run; share of all
samples on all 96 CPUs.

| Run | Idle | Top kernel symbols | User space |
| --- | --- | --- | --- |
| `bb-nob3-c96-p64-perf` (fast phase) | 78% | copy (`rep_movs_alternative`) 3.4%, page zeroing (`kernel_init_pages`) 3.0%, spin lock 2.0% | AES-GCM 2.3%, CRC-64 1.4% |
| `bb-nob3-c96-p32-perf` | 24% | spin lock 60.7%, of it 60.4% under `posix_fadvise` → `__remove_mapping` | AES-GCM 0.9%, CRC-64 0.9% |
| `bb-nob3-c192-p64-perf` | 2% | irqs-off lock time (`_raw_spin_unlock_irq`) 37.6%, spin lock 35.2%, IPIs (`smp_call_function_many_cond`) 3.1% | AES-GCM 1.7%, CRC-64 1.2% |
| `bb-nob3-c96-p64-keep-perf` | 43% | irqs-off lock time 30.4%, copy 4.2%, page zeroing 3.5%, `__filemap_add_folio` 0.7% | AES-GCM 2.3%, CRC-64 1.9% |

The call graphs of the c192 and keep profiles came out empty (only `perf report`'s header);
their flat profiles are complete. With `cpu-clock` sampling, time inside an interrupts-off
section is charged to the symbol that re-enables interrupts. `__remove_mapping` and page-cache
inserts take the mapping's lock that way.

## BLAKE3 runs (jobs 1 to 3)

Hashing is the next step after the transfer. These runs show where it stands today.

| Run | Settings | Wall s | GiB/s | % of 100 Gbps |
| --- | --- | --- | --- | --- |
| `bb-c48-p64` | BLAKE3, 48 conns, 64 MiB parts, 6 GiB | 123.6 | **1.25** | 11% |
| `bb-c96-p64` | BLAKE3, 96, 64 MiB, 12 GiB | 109.0 | **1.42** | 12% |
| `bb-c128-p64` | BLAKE3, 128, 64 MiB, 16 GiB | 108.0 | **1.44** | 12% |
| `bb-c96-p128` | BLAKE3, 96, 128 MiB, 24 GiB | 112.4 | **1.38** | 12% |
| `bb-c96-p64-h96` | BLAKE3, 96, 64 MiB, 12 GiB, 96 GiB hash-ahead | 96.0 | **1.61** | 14% |
| `bb-nob3-c48-p64` | no BLAKE3, 48, 64 MiB, 6 GiB | 40.6 | **3.81** | 33% |
| `bb-nob3-c96-p64` | no BLAKE3, 96, 64 MiB, 12 GiB | 26.5 | **5.86** | 50% |
| `bb-nob3-c192-p64` | no BLAKE3, 192, 64 MiB, 24 GiB | 31.1 | **4.98** | 43% |

Job 2 for the first four rows and `bb-nob3-c48-p64` (job 1 repeated them within 1%); job 3 for
the rest. These jobs used 2 x N x part size of buffers.

- **Hashing limits every BLAKE3 run.** blob-beam hashes a file with one thread issuing
  sequential 16 MiB buffered `pread`s from a cold page cache, with rayon spreading each chunk's
  BLAKE3 over the cores (`src/upload/file.rs:296`). For a split file one hash unit covers the
  whole original file (up to 55.8 GiB), giving the whole-file and per-object digests in one pass
  (`src/upload/scheduler.rs:1008`). That runs at about 2 GB/s on about 12 cores, while the disks
  give 22 GB/s to parallel direct reads. (The doc comments in `src/upload/digest.rs:37` and
  `src/upload/plan.rs:46` still say mmap.)
- **Hashing and upload take turns.** Every split file is larger than the 4 GiB hash-ahead
  budget, so its unit is admitted only when nothing hashed waits to upload
  (`src/upload/scheduler.rs:219`). In `bb-c48-p64` nothing is on the wire for 79 of its 124 s;
  during those seconds user CPU was 12.5%, system CPU 3.1% and disk reads 1.93 GB/s.
- **A 96 GiB budget barely helps.** It overlaps the two, but adds only 14%, because one hash
  stream is still slower than the upload.

Requests on the wire had a median of 0 in every BLAKE3 run, and their per-connection rates
while sending were 90 to 103 MB/s. Jobs 1 to 3 had no retries and no 503s.

## P5 recommendation

**Skip P5 as scoped.** There was no `503 SlowDown` and no slow S3 front end in 26 runs, so an
IP-rotating resolver and hedging have nothing to fix. Adaptive concurrency would only steer
around the read-path contention, which grows with connections. Fix the read path instead.

**Do instead, in this order:**

1. **The read path** (the next code change, above): read large parts without the page cache,
   then give the small lane its own connections.
2. **Re-run this sweep** on the same class, climbing past 192 connections, to find where the
   transfer stops, and set the default connection count from it.
3. **Hashing**, as a separate step, changing the existing `pread` + rayon path:
   - keep several reads in flight per file (or read with `O_DIRECT`) instead of one sequential
     buffered reader
   - hash several units at once
   - overlap hashing with upload for units over the budget

The measure for each step is the same tree on the same class of machine, with each run verified
and each step shown faster.

## What was run

- **Tree** (`s3-bench gen`, seed 1): 9,213 files, 166,316,719,379 bytes (154.9 GiB), shaped like
  the 9.39M PMC release.
  - 3 files split into 7 objects of up to 24 GiB
  - 13 more files from 79 MiB to 16.8 GiB
  - 9,197 small files (median 74 KiB)

  That is 9,217 objects. Each job regenerated it, in 64 to 77 s.
- **Jobs:**

  | Job | Pool | Ran |
  | --- | --- | --- |
  | 1, 2 | 3 | the five BLAKE3-era settings |
  | 3 | 3 | `bb-nob3-c96-p64`, `bb-nob3-c192-p64`, `bb-c96-p64-h96` |
  | 4 | 4 | the sweep |
  | 5 | 5 | the slow-phase profiles |
  | 6 | 6 | the page-cache A/B |

  A first run of job 5 on pool 4 finished, but its log, and with it the results, went with the
  machine when the pool was released; job 5 is its rerun.
- **Verification:** after every run, a complete `ListObjectsV2` listing of the run's prefix
  (paginated) held exactly the manifest's 9,217 keys and sizes.
  - `HeadObject` checked every object from job 3 on, and 251 sampled objects, including every
    split part, in jobs 1 and 2.
  - The CRC-64/NVME that S3 stored matched the CRC of the bytes written on every HEAD, and BLAKE3
    runs also matched `blake3` and `whole-blake3`.
  - Every run passed.
- **Versions:**

  | Jobs | s3-bench built from | sha256 | Job scripts |
  | --- | --- | --- | --- |
  | 1 to 3 | `06ebc30` | `609a62e2039dbc17cd6ac449ca8c5ca2101d634a6efbf0fbfd3650a875e047cb` | `87a8d6d`, `92525aa`, `48ff1e8` |
  | 4, 5 | `bdaa459` | `a73efce50a0128dbee5afb67c5133ca48654e14bf8fed76729635035d7da3a05` | `036ce80`, `80f1abf` |
  | 6 | `267e852` | `5c7942719a3f508b874a1eb4bb35cbcfcce98f190838c199c37ed8778db20e7a` | `267e852` |

  All were built with rustc 1.100.0 against ubuntu:24.04 glibc.
- **Disk ceiling:** a cold direct read of the 8 largest files at once (4 GiB of each) ran at
  22 GB/s in job 4 and 15 GB/s in job 6.

## Caveats

- **Run-to-run spread:** the same setting varied by up to 15% (5.52 to 6.38 GiB/s), so the
  A/B's +29 to +35% at 192 connections is well outside it, while 96 connections with 64 MiB
  parts (+2 to +17%) is not clearly.
- **Order:** each job ran its settings in a fixed order on one machine. Jobs 1 and 2 repeated
  the same order within 1%.
- **Profiles:**
  - Each covers 12 s of one run.
  - The insert-side lock in the keep profile is inferred from the flat profile, not from a call
    graph.
  - The 32 MiB slowdown and the start-up phase are not explained.
- **Sampling:**
  - CPU is host-wide; one saturated thread would not show.
  - `ss` sampling can miss connections that open and close within 250 ms.
  - Jobs 1 to 3 computed per-connection rates over nominal 250 ms periods. Jobs 4 to 6 used the
    measured time between samples.
- **Budget:** blob-beam's large-part workers are capped at 2 x N, each holding one buffer,
  whatever the budget, so the larger budgets of jobs 4 to 6 changed nothing.
- **Hosts:** jobs 4, 5 and 6 each ran on a fresh machine of the same type, so comparisons across
  jobs include host-to-host variation; the disk probe gave 22 GB/s on job 4's machine and
  15 GB/s on job 6's.

## Cost

| Item | Basis | Cost |
| --- | --- | --- |
| i3en.24xlarge Spot, pool 3 | 6:56:33 to 7:29:01 PM CT, 32.5 min (jobs 1 to 3) | $1.51 |
| i3en.24xlarge Spot, pool 4 | 7:41:03 to 7:54:01 PM CT, 13.0 min (job 4 and the lost profiling job) | $0.60 |
| i3en.24xlarge Spot, pool 5 | 7:55:33 to 8:00:16 PM CT, 4.7 min (job 5) | $0.22 |
| i3en.24xlarge Spot, pool 6 | 8:02:17 to 8:09:01 PM CT, 6.7 min (job 6) | $0.31 |
| **Machines** | 56.9 min at $2.776/h until 7:00 PM CT, then $2.7877/h | **$2.65** |
| Root volume and IPv4 | 40 GiB gp3 and one address, about $0.01/h | about $0.01 |
| S3 PUT-class requests | about 11,700 per run with 64 MiB parts, 14,100 with 32 MiB and 10,500 with 128 MiB; about 307k in 26 runs, at $0.005 per 1,000 | $1.53 |
| S3 HEAD and LIST | 150k HEADs at $0.0004 per 1,000; about 1,000 LIST pages | $0.07 |
| S3 storage and transfer | 155 GiB for minutes per run; gateway endpoint | under $0.01 |
| Earlier pools | `aws-c6id-24xl` and `aws-nvme-96`: every create refused for capacity | $0 |
| **Total** | | **about $4.28** |

S3 request counts are estimated from the tree, not billed figures; the bill was not checked.
Each run's objects were deleted after the run and again by the job. Both run prefixes were swept
from `main` afterwards: 0 objects and 0 open multipart uploads under `staging/`, and no
`clm-managed` instance left running.

## P4b: after the read-path change

**Machine:** one i3en.24xlarge (Spot, us-east-1b, cloudlease class `aws-96c-nvme-100g-x86`),
the same type as P4: 96 vCPU, 748 GiB, 100 Gbps ENA baseline, 8 NVMe instance-store disks in
RAID 0. Its disk probe read 14.7 GB/s with direct reads, more than the NIC's 12.5 GB/s. The job
(`BENCH_PLAN=p4b`, s3-bench built from 1b5e5b9, P3d's `O_DIRECT` reads and small-lane share
included) ran from 10:32 to 10:37 PM CT on 2026-12-01. The tree was generated once (75 s),
and the page cache was dropped before every run.

### Headline

| | GiB/s | % of the 100 Gbps NIC, whole run | Steady phase |
| --- | --- | --- | --- |
| **blob-beam, best: 192 connections, 64 MiB parts**, the 16 large files | **8.84** | 76% | 92.6 Gbps (93%), 192 of 192 streams busy at p10 |
| blob-beam, the whole tree at that setting, no BLAKE3 | 8.52 | 73% | 87.4 Gbps (87%) |
| blob-beam, the whole tree with BLAKE3 reported in the same pass | 8.51 | 73% | 91.5 Gbps (92%) |
| s5cmd 2.3.0, the large files | 7.37 | 63% | not sampled |
| AWS CLI 2.40.4 with CRT, the large files | 6.27 | 54% | not sampled |
| P4's best (192 connections, page cache kept), the whole tree | 6.50 | 56% | 80 to 92% |

- **The read path was the ceiling.** With parts read around the page cache, the whole tree at
  192 connections ran 31% faster than P4's best (8.52 against 6.50 GiB/s), and system CPU fell
  from 63 to 67% to 6%. The P4 runs were on other hosts of this type, so this compares hosts as
  well as code.
- **192 connections is now the right default on this machine.** 96 connections gave 8.33
  GiB/s, 192 gave 8.84 and 256 gave 8.75, so the sweep stopped at 256. 128 MiB parts were
  slower (7.60), all at 0 retries and 0 503s.
- **The small-file tail is gone.** On the whole tree, the small files' PUTs ran from 0.3 to 8.0 s
  inside the 0.6 to 16.0 s large-part phase. The run ended 0.3 s (2%) after the last part,
  against 3.7 s (13%) for the same setting in P4.
- **BLAKE3 costs nothing in wall time** when reported from the upload's own reads
  (`--digests report`): 8.51 against 8.52 GiB/s. It costs about 4 points of user CPU (11.1%
  against 6.9% of 96 vCPUs). Every one of the 9,217 objects' BLAKE3 and all 3 split files'
  whole-file BLAKE3 matched the manifest.
- **blob-beam beat both tools** on the same box and files: 20% over s5cmd and 41% over the CRT
  client, with less CPU than either.

What is left between 76% over the whole run and 93% in the steady phase:

- 1.0 to 1.5 s before the first part is acknowledged.
- A ramp: the first 10% of the bytes take 2.6 to 3.7 s.
- 0.9 to 2.9 s per run that are outside the upload's own clock (process start, planning and
  exit). For the best run, the process took 17.4 s and the upload 15.8 s.

The cause of that overhead was not measured.

### Runs

Every blob-beam run used `--digests none` (S3's full-object CRC-64/NVME is the check) unless
noted, the default `O_DIRECT` reads, and 8 x N x part size of buffer budget.

| Run | Files | Conns | Part MiB | Wall s | GiB/s | % of NIC | Steady Gbps (% of NIC) | Streams busy p10 / median | CPU user / sys / softirq, mean (sys p90) | Disk read GB/s mean / max |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `bb-nob3-c96-p64-large` | large | 96 | 64 | 18.5 | **8.33** | 72% | 80.9 (81%) | 96 / 96 | 6% / 5% / 2% (6%) | 8.8 / 10.7 |
| `bb-nob3-c192-p64-large` | large | 192 | 64 | 17.4 | **8.84** | 76% | 92.6 (93%) | 192 / 192 | 7% / 6% / 3% (9%) | 9.9 / 16.2 |
| `bb-nob3-c256-p64-large` | large | 256 | 64 | 17.6 | **8.75** | 75% | 90.7 (91%) | 256 / 256 | 7% / 6% / 2% (9%) | 9.4 / 16.4 |
| `bb-nob3-c192-p128-large` | large | 192 | 128 | 20.3 | **7.60** | 65% | 91.4 (91%) | 192 / 192 | 6% / 6% / 2% (12%) | 8.2 / 16.5 |
| `bb-nob3-c192-p64` | all | 192 | 64 | 18.2 | **8.52** | 73% | 87.4 (87%) | 191 / 192 | 7% / 6% / 3% (9%) | 9.4 / 16.6 |
| `bb-rb3-c192-p64` (BLAKE3 reported) | all | 192 | 64 | 18.2 | **8.51** | 73% | 91.5 (92%) | 191 / 192 | 11% / 6% / 4% (8%) | 9.5 / 16.3 |
| `aws-crt` | large | CRT auto | auto | 24.6 | **6.27** | 54% | | 0 / 152 TCP | 8% / 14% / 5% (19%) | |
| `s5cmd` | large | 16 x 192 | 64 | 20.9 | **7.37** | 63% | | 8 / 178 TCP | 62% / 11% / 7% (13%) | |

- "Large" is the release's 16 large files (165,403,177,371 bytes, 154.0 GiB), hard-linked so
  every tool read the same inodes. "All" is the whole 9,213-file tree (154.9 GiB).
- Wall time is the whole process, start to exit, for blob-beam and the tools alike. GiB/s and
  "% of NIC" are over that time.
- The steady phase runs from 10% to 90% of the bytes S3 acknowledged (80% of the bytes), from
  blob-beam's own 250 ms counters. The tools have no such counters.
- Streams are requests on the wire for blob-beam, and TCP connections from `ss` for the tools.
- CPU is host-wide `/proc/stat` over each run's window.
- Large runs had no small files, so their small PUTs are 0 by design.
- iowait at 192 connections and above averaged 9 to 14% with p90 45 to 71%. The parts now wait
  on the disks rather than on page-cache locks. Disk reads peaked at 16.6 GB/s.

**The gate** for the tool comparison opened: the best run moved 93% of the NIC in its steady
phase (it needed 85%), with 100% of its connections busy at p10 (it needed 90%).

**Verification:** one listing per run, plus a `HeadObject` on every split part, every object
over 64 MiB, and every 40th other object.

- The large-file runs and both tools listed all 20 (or 16) objects with exact sizes.
- The whole-tree runs listed all 9,217 objects (9,213 files, 3 of them split into 7 parts).
  Each HEADed 251 objects, all 7 split parts included, and every CRC-64/NVME matched.
- S3 reported a full-object checksum type on every HEADed object, the tools' included.

### Comparison tools

Both used the same box, the same 16 hard-linked large files from a dropped page cache, their own
prefix, and the same verification.

- **AWS CLI 2.40.4** (`aws-cli/2.40.4 Python/3.14.8`, sha256-pinned installer).
  - Config: `preferred_transfer_client = crt`, `target_bandwidth = 12500000000` (100 Gbps in
    bytes per second; the CLI reads `100Gb/s` with a binary multiplier).
  - Command: `aws s3 cp --recursive --only-show-errors <large>/ s3://<bucket>/<run>/aws-crt/`.
  - It added a CRC-64/NVME trailer by default, and S3 kept a full-object checksum on all 16.
  - TCP connections: median 152, p90 214. CPU: 14% system, the most of any run.
- **s5cmd v2.3.0-991c9fb** (sha256-pinned release).
  - Command: `s5cmd --log error --numworkers 16 cp --concurrency 192 --part-size 64 <large>/* s3://<bucket>/<run>/s5cmd/`.
    This is 16 files at once, 192 parts per file, and blob-beam's best part size.
  - TCP connections: median 178, peaking at 694.
  - CPU: 62% user, against blob-beam's 7%. That is 60 of 96 vCPUs busy, so s5cmd is
    CPU-heavy at this rate.

### Cost

| Item | Basis | Cost |
| --- | --- | --- |
| i3en.24xlarge Spot, first machine | 10:17:31 to 10:27:16 PM CT, 9.8 min; its job's results were lost (below) | $0.45 |
| i3en.24xlarge Spot, second machine | 10:31:31 to 10:38:37 PM CT, 7.1 min | $0.33 |
| Root volume and IPv4 | about $0.01/h | under $0.01 |
| S3 PUT-class requests | about 54,600 per job, 109,000 for both. Each job: 3 x 2,520 for the 64 MiB large runs, 1,290 at 128 MiB, 2 x 11,700 for the whole tree, about 19,800 for the CRT client (assumed 8 MiB parts) and 2,520 for s5cmd. At $0.005 per 1,000 | $0.55 |
| S3 HEAD, LIST and GET | about 650 HEADs and a few hundred LIST pages per job | under $0.01 |
| **Total** | | **about $1.35** |

- Both machines are priced at us-east-1b's $2.7877/h. The second machine was in us-east-1b;
  the first machine's zone was not recorded.
- S3 request counts are estimates from the tree, not billed figures. The bill was not checked.
- The first job's requests are assumed equal to the second's, since it exited 0 after a
  similar time.
- The comparison tools' share was about $0.14 per job for the CRT client and $0.04 for s5cmd,
  each well under its $1 budget.

**The lost first job.** The first job ran the whole plan and exited 0. Its results existed
only in its printed log, though, and the machine served no log once the job ended. The pool's
2-minute idle limit then released it. The job now also leaves its results tar and its log under
the run's `results/` after the final delete (`bench/p4-job.sh`). The second job's results came
from there.

**Cleanup:** after each job, the run prefix was swept from `main`: 0 objects and 0 open
multipart uploads. No `clm-managed` instance was left in us-east-1, and the run's env file
was deleted.

### Next

- Make **192 connections and 64 MiB parts** the default for 100 Gbps machines. Keep 96 where
  the NIC is slower.
- Make **`--digests report`** the default for staged uploads that need BLAKE3. It replaces
  the separate hashing step at no wall-time cost on this machine.
- The remaining gap is start-up: time to the first acknowledged part, the ramp, and the 1 to
  3 s outside the upload's clock. Profile that before changing anything.

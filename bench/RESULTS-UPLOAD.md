# Upload results: blob-beam on a 100 Gbps machine

blob-beam uploads the benchmark's 16 large files (154.0 GiB) to S3 at **8.84 GiB/s** from an
AWS i3en.24xlarge, 76% of its 100 Gbps NIC over the whole run and 93% in the steady phase, and
the whole 155 GiB tree at 8.52 GiB/s. That is 20% faster than s5cmd and
41% faster than the AWS CLI's CRT client on the same machine and files. Most of the gain over
the first runs came from reading multipart parts with `O_DIRECT`, around the page cache (the
direct-read change, measured locally in [RESULTS-READ-PATH.md](RESULTS-READ-PATH.md)).

## After the direct-read change

| | GiB/s | % of the 100 Gbps NIC, whole run | Steady phase |
| --- | --- | --- | --- |
| **blob-beam, best: 192 connections, 64 MiB parts**, the 16 large files | **8.84** | 76% | 92.6 Gbps (93%), 192 of 192 streams busy at p10 |
| blob-beam, the whole tree at that setting, no BLAKE3 | 8.52 | 73% | 87.4 Gbps (87%) |
| blob-beam, the whole tree with BLAKE3 reported in the same pass | 8.51 | 73% | 91.5 Gbps (92%) |
| s5cmd 2.3.0, the large files | 7.37 | 63% | not sampled |
| AWS CLI 2.40.4 with CRT, the large files | 6.27 | 54% | not sampled |
| before the direct-read change, best (192 connections, page cache kept), the whole tree | 6.50 | 56% | 80 to 92% |

- **The read path was the ceiling.** With parts read around the page cache, the whole tree at
  192 connections ran 31% faster than the best run before the change (8.52 against 6.50
  GiB/s), and system CPU fell from 63 to 67% to 6%. The earlier runs were on other machines of
  this type, so this compares hosts as well as code.
- **192 connections is the right setting on this machine.** 96 connections gave 8.33 GiB/s,
  192 gave 8.84 and 256 gave 8.75, so the sweep stopped at 256. 128 MiB parts were slower
  (7.60). Every run had 0 retries and 0 503s.
- **The small-file tail is gone.** On the whole tree, the small files' PUTs ran from 0.3 to
  8.0 s inside the 0.6 to 16.0 s large-part phase. The run ended 0.3 s (2%) after the last
  part, against 3.7 s (13%) for the same setting before the change.
- **BLAKE3 costs nothing in wall time** when reported from the upload's own reads
  (`--digests report`): 8.51 against 8.52 GiB/s. It costs about 4 points of user CPU (11.1%
  against 6.9% of 96 vCPUs). Every one of the 9,217 objects' BLAKE3 and all 3 split files'
  whole-file BLAKE3 matched the manifest.
- **blob-beam beat both tools** on the same machine and files, with less CPU than either.

What is left between 76% over the whole run and 93% in the steady phase:

- 1.0 to 1.5 s before the first part is acknowledged.
- A ramp: the first 10% of the bytes take 2.6 to 3.7 s.
- 0.9 to 2.9 s per run outside the upload's own clock (process start, planning and exit). For
  the best run, the process took 17.4 s and the upload 15.8 s.

The cause of that overhead was not measured.

### Runs

Every blob-beam run used `--digests none` (S3's full-object CRC-64/NVME is the check) unless
noted, the default `O_DIRECT` reads, and 8 x N x part size of buffer budget. The plan is
`BENCH_PLAN=upload-compare` ([README.md](README.md#upload-comparison-plan)). This machine's disks
read 14.7 GB/s with direct reads, more than the NIC's 12.5 GB/s.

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

- "Large" is the tree's 16 large files (165,403,177,371 bytes, 154.0 GiB), hard-linked so
  every tool read the same inodes. "All" is the whole 9,213-file tree (154.9 GiB).
- Wall time is the whole process, start to exit, for blob-beam and the tools alike. GiB/s and
  "% of NIC" are over that time.
- The steady phase runs from 10% to 90% of the bytes S3 acknowledged, from blob-beam's own
  250 ms counters. The tools have no such counters.
- Streams are requests on the wire for blob-beam, and TCP connections from `ss` for the tools.
- Large runs had no small files, so their small PUTs are 0 by design.
- iowait at 192 connections and above averaged 9 to 14% with p90 45 to 71%. The parts now wait
  on the disks rather than on page-cache locks. Disk reads peaked at 16.6 GB/s.

### Comparison tools

Both read the same 16 hard-linked large files from a dropped page cache, each to its own
prefix, with the same verification. Both were installed from their publishers, pinned by
sha256.

- **AWS CLI 2.40.4** (`aws-cli/2.40.4 Python/3.14.8`).
  - Config: `preferred_transfer_client = crt`, `target_bandwidth = 12500000000` (100 Gbps in
    bytes per second; the CLI reads `100Gb/s` with a binary multiplier).
  - Command: `aws s3 cp --recursive --only-show-errors <large>/ s3://<bucket>/<run>/aws-crt/`.
  - It added a CRC-64/NVME trailer by default, and S3 kept a full-object checksum on all 16.
  - TCP connections: median 152, p90 214. CPU: 14% system, the most of any run.
- **s5cmd 2.3.0**.
  - Command: `s5cmd --log error --numworkers 16 cp --concurrency 192 --part-size 64 <large>/* s3://<bucket>/<run>/s5cmd/`.
    This is 16 files at once, 192 parts per file, and blob-beam's best part size.
  - TCP connections: median 178, peaking at 694.
  - CPU: 62% user, against blob-beam's 7%. That is 60 of 96 vCPUs busy, so s5cmd is
    CPU-heavy at this rate.

### Recommended settings

- **192 connections and 64 MiB parts** on 100 Gbps machines. Keep 96 where the NIC is slower.
- **`--digests report`** (`ContentDigest::Report`) when staged uploads need BLAKE3. It hashes
  the part buffers as they are sent, which replaces a separate hashing pass at no wall-time
  cost on this machine.
- The remaining gap is start-up: time to the first acknowledged part, the ramp, and the 1 to
  3 s outside the upload's clock. Profile that before changing anything.

## Method

- **Machine:** i3en.24xlarge (Spot, us-east-1): 96 vCPU (Intel Xeon Platinum 8259CL, Cascade
  Lake, two sockets), 748 GiB of memory, 100 Gbps ENA baseline, 8 x 7.5 TB NVMe instance-store
  disks in RAID 0 (ext4, 54 TiB), Ubuntu 24.04, kernel 7.0.0-1018-aws. Uploads went to a bucket
  in the same region through the VPC's S3 gateway endpoint. Each group of runs used a fresh
  machine of this type, so comparisons across groups include host-to-host variation.
- **Tree** (`s3-bench gen`, seed 1): 9,213 files, 166,316,719,379 bytes (154.9 GiB).
  - 3 files split into 7 objects of up to 24 GiB
  - 13 more files from 79 MiB to 16.8 GiB
  - 9,197 small files (median 74 KiB)

  That is 9,217 objects. Generating it takes 64 to 77 s.
- **Runs:** each run starts from a dropped page cache and uploads to its own prefix, which is
  verified and deleted before the next run. `bench/s3-job.sh` runs the plan and leaves its
  results tar and log under the run's `results/` prefix. [README.md](README.md#running-on-aws)
  covers building `s3-bench` (rustc 1.100.0, against ubuntu:24.04's glibc) and running it.
- **Verification:** after every run, a complete `ListObjectsV2` listing of the run's prefix
  held exactly the manifest's keys and sizes (9,217 for the whole tree, 20 for blob-beam's
  large-file runs, 16 for the tools). `HeadObject` then checked every split part, every object
  over 64 MiB and every 40th other object (251 objects per whole-tree run). Before the
  direct-read change it checked every object, except in host 1's first two passes, which
  checked 251 sampled objects including every split part. Every stored CRC-64/NVME matched the
  bytes written, S3 reported a full-object checksum type on every HEADed object after the
  change, the tools' included, and BLAKE3 runs also matched `blake3` and `whole-blake3`. Every
  run passed.
- **Sampling,** once a second over each run's window unless noted:
  - "Requests on the wire" is `Uploader::counters()` (`UploadPart` plus `PutObject` in flight)
    every 250 ms.
  - "Per-stream" is each TCP connection's acknowledged bytes over the measured time it was
    sending, sampled with `ss`.
  - CPU is host-wide `/proc/stat`. Disk is the RAID device. TLB shootdowns are the `TLB` line
    of `/proc/interrupts`, summed over CPUs.
- **Disk ceiling:** a cold direct read of the 8 largest files at once (4 GiB of each) ran at
  22 GB/s, 15 GB/s and 14.7 GB/s on three of the machines.

## Before the direct-read change

The first runs read each part with a buffered `pread` from up to 2 x N workers and dropped it
from the page cache with `posix_fadvise(DONTNEED)` once S3 acknowledged it. They ran on four
machines: host 1 ran the BLAKE3 runs and three no-BLAKE3 runs, host 2 the connection sweep,
host 3 the slow-phase profiles and host 4 the page-cache A/B.

Without BLAKE3, which is the transfer alone (hashing is a separate step):

| | GiB/s | Share of the 100 Gbps NIC |
| --- | --- | --- |
| the benchmark driver's defaults: 48 connections, 64 MiB parts | **3.79** | 33% |
| best with blob-beam's page-cache drop: 96 connections, 64 or 128 MiB parts | **5.52 to 6.38** | 47 to 55% |
| 192 connections with the page-cache drop | **4.82 to 5.06** | 41 to 44% |
| best with the page cache kept: 96 or 192 connections, 64 MiB parts | **6.48 / 6.50** | 56% |
| steady phase of that best run (1 s windows, 190 requests on the wire) | 10 to 11.5 GB/s | 80 to 92% |

**The ceiling was the read path.** The read workers contended for the page-cache lock of the
few large files they read.

- Profiled in its slow phase (`bb-nob3-c96-p32`), **60.4% of all CPU time** was
  `posix_fadvise` → `generic_fadvise` → `mapping_try_invalidate` → `__remove_mapping` spinning
  on the file mapping's lock. Meanwhile system CPU ran at 66 to 76% and only 21 to 38 of 96
  parts were on the wire.
- Turning the drop off (`--keep-page-cache`) gave 192 connections **6.50 GiB/s**, against 4.82
  to 5.06 GiB/s with the drop (+29 to +35%).
  - With 96 connections and 64 MiB parts it gave 6.21 to 6.48 GiB/s, against 5.52 to 6.38.
  - It did nothing for 128 MiB parts.
  - The keep runs ran on a different machine (same type) from the drop runs, so this compares
    hosts as well as settings. No same-host A/B was run.
- With the drop off, system CPU was still 39 to 67%, and 30% of profile samples landed at the
  end of an interrupts-off lock section (`_raw_spin_unlock_irq`), alongside
  `__filemap_add_folio`. That fits the same page-cache lock taken to *insert* the pages being
  read. The keep profile's call graph was not captured, though, so how much of the system CPU
  was page-cache insertion is not established.

**Not the ceiling:**

- **S3 throttling:** no 503s in any of the 26 runs, and 1 retry in all. Per-peer rates are
  mostly within 0.1 to 0.2 of each other (coefficient of variation). One run's slowest peer
  averaged 10 MB/s against a median of 67 (`bb-nob3-c96-p64-keep`). The sampler cannot tell a
  slow S3 front end from a connection the uploader left underfed, so slow front ends are not
  ruled out, only not seen to matter. An IP-rotating resolver or request hedging would have had
  nothing to fix, and adaptive concurrency would only have steered around the read-path
  contention, which grows with connections.
- **The NIC:** 56% at most over a whole run, and 80 to 92% in the best steady phase.
- **TLS:** user CPU, which includes rustls, is 3 to 9%. AES-GCM is 0.9 to 2.3% of samples and
  CRC-64 0.9 to 1.9%.
- **Disks:** RAID reads peak at 17.8 GB/s against a 22 GB/s direct-read ceiling.

Without lock contention, a connection carries about 85 to 90 MB/s (median). At 48 connections
the CPU is 88% idle, and the run is simply 48 connections at that rate. So filling the NIC
needs about 140 or more streams running at full rate, which is exactly where the contention
grew.

### What these runs pointed to

1. **Read large parts without the page cache.** Without the drop, 192 connections ran 29 to
   35% faster (on another host), and system CPU stayed at 39 to 67% with page-cache insertion
   the likely remaining cost. The disks give 22 GB/s to direct reads, more than the NIC.
   `O_DIRECT` into aligned pool buffers removes the page-cache insert, the `fadvise` drop and
   the copy; this is the direct-read change measured above. On the buffered path,
   `drop_page_cache: false` is the cheap win on a dedicated machine with free memory.
2. **Give the small lane its own connections.** Both lanes queued on one FIFO semaphore of N
   permits. While large parts ran, the small lane had a median of 0 to 15 of its 64 PUTs on the
   wire, usually 1 to 4. The 9,185 small files then finished as a tail of up to 4.1 s (2 to 18%
   of wall time), at about 0.13 GB/s with 64 latency-bound PUTs. The direct-read change also
   reserves a share of the connections for small PUTs, which removed the tail.
3. **The start-up phase at high connection counts.** At 192 connections, even with the page
   cache kept, the first 10 s ran at 1 to 9 GB/s with 87 to 97% system CPU before reaching 10
   to 11 GB/s.
   - Faulting in fresh buffers explains only the first 2 s, at 4.5 M page faults/s.
   - From the 4th second, faults are near zero while system CPU stays high. That looks like
     the read-path contention, with the largest files read first, but it was not profiled.
4. **Not memory.** The scheduler caps large-part workers at `min(buffers, 2 x connections,
   parts)`, and each worker holds one part buffer. So large-part buffers never exceed
   2 x N x part size, and peak buffered bytes stayed within 2% of that, small PUTs included.
   The other three quarters of the 8 x N x part size budget went unused.
5. **Not 32 MiB parts.** They run at half the speed of 64 MiB (2.82 to 3.03 GiB/s), with 68
   to 86% system CPU and only 34 to 40 parts on the wire, even with the page cache kept
   (337k TLB shootdowns/s there). The cause is not established. Use 64 to 128 MiB.

### No-BLAKE3 runs

Every run used `--digests none` (S3's full-object CRC-64/NVME is the only check) and 8 x N x
part size of buffer budget. Host 2 climbed 48, 96 and 192 connections with 64 MiB parts and
stopped at 192, which lost 8% (the sweep stops at under 5% gain). It then ran 32 and 128 MiB
parts at 96 connections and one profiled repeat. Host 3 profiled the two slow settings, and
host 4 repeated them with the page cache kept.

| Host | Run | Conns | Part MiB | Page cache | Wall s | GiB/s | % of 100 Gbps | Retries | 503s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2 | `bb-nob3-c48-p64` | 48 | 64 | drop | 40.9 | **3.79** | 33% | 0 | 0 |
| 2 | `bb-nob3-c96-p64` | 96 | 64 | drop | 28.1 | **5.52** | 47% | 1 | 0 |
| 2 | `bb-nob3-c192-p64` | 192 | 64 | drop | 30.6 | **5.06** | 44% | 0 | 0 |
| 2 | `bb-nob3-c96-p32` | 96 | 32 | drop | 55.0 | **2.82** | 24% | 0 | 0 |
| 2 | `bb-nob3-c96-p128` | 96 | 128 | drop | 24.5 | **6.31** | 54% | 0 | 0 |
| 2 | `bb-nob3-c96-p64-perf` | 96 | 64 | drop, profiled | 24.3 | **6.38** | 55% | 0 | 0 |
| 3 | `bb-nob3-c96-p32-perf` | 96 | 32 | drop, profiled | 52.9 | **2.93** | 25% | 0 | 0 |
| 3 | `bb-nob3-c192-p64-perf` | 192 | 64 | drop, profiled | 32.1 | **4.82** | 41% | 0 | 0 |
| 4 | `bb-nob3-c96-p32-keep` | 96 | 32 | keep | 51.1 | **3.03** | 26% | 0 | 0 |
| 4 | `bb-nob3-c96-p64-keep` | 96 | 64 | keep | 23.9 | **6.48** | 56% | 0 | 0 |
| 4 | `bb-nob3-c192-p64-keep` | 192 | 64 | keep | 23.8 | **6.50** | 56% | 0 | 0 |
| 4 | `bb-nob3-c96-p128-keep` | 96 | 128 | keep | 24.4 | **6.35** | 55% | 0 | 0 |
| 4 | `bb-nob3-c96-p64-keep-perf` | 96 | 64 | keep, profiled | 24.9 | **6.21** | 53% | 0 | 0 |

The same setting varies by up to 15% between runs: 96 connections with 64 MiB parts and the
drop gave 5.52, 5.86 (host 1) and 6.38 GiB/s. The difference is how long a run spends in the
contended phase: 11 s, then 0 s, in the two host 2 runs. The profiler (12 s of `perf record -a
-g -e cpu-clock` at 99 Hz) costs little; profiled runs are as fast as their unprofiled repeats.

| Run | Requests on the wire p10 / median / max | Per-stream MB/s p10 / median | Peak buffered / budget GiB | CPU user / sys / softirq, mean (sys p90) | Disk read GB/s mean / max | TLB shootdowns/s | TCP retransmits/s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `bb-nob3-c48-p64` (host 2) | 47 / 48 / 48 | 81.6 / 89.8 | 6.2 / 24 | 3% / 8% / 1% (9%) | 4.2 / 5.2 | 11k | 835 |
| `bb-nob3-c96-p64` (host 2) | 52 / 79 / 96 | 58.6 / 85.3 | 12.2 / 48 | 5% / 32% / 3% (66%) | 6.1 / 9.7 | 158k | 1138 |
| `bb-nob3-c192-p64` (host 2) | 64 / 124 / 192 | 37.0 / 57.0 | 24.1 / 96 | 6% / 63% / 4% (91%) | 5.5 / 17.8 | 436k | 367 |
| `bb-nob3-c96-p32` (host 2) | 22 / 34 / 96 | 42.1 / 73.0 | 6.2 / 24 | 3% / 68% / 3% (82%) | 3.0 / 6.2 | 86k | 797 |
| `bb-nob3-c96-p128` (host 2) | 63 / 96 / 96 | 81.6 / 90.6 | 24.2 / 96 | 7% / 18% / 2% (41%) | 7.0 / 17.6 | 69k | 845 |
| `bb-nob3-c96-p64-perf` (host 2) | 64 / 94 / 96 | 53.4 / 86.6 | 12.2 / 48 | 6% / 19% / 3% (30%) | 7.0 / 10.0 | 38k | 936 |
| `bb-nob3-c96-p32-perf` (host 3) | 23 / 37 / 96 | 29.1 / 70.9 | 6.2 / 24 | 3% / 72% / 2% (90%) | 3.2 / 5.8 | 58k | 686 |
| `bb-nob3-c192-p64-perf` (host 3) | 64 / 129 / 192 | 37.9 / 52.9 | 24.2 / 96 | 6% / 66% / 4% (94%) | 5.2 / 13.7 | 392k | 549 |
| `bb-nob3-c96-p32-keep` (host 4) | 18 / 40 / 96 | 29.9 / 62.4 | 6.2 / 24 | 4% / 86% / 3% (96%) | 3.3 / 8.5 | 337k | 587 |
| `bb-nob3-c96-p64-keep` (host 4) | 64 / 96 / 96 | 57.5 / 81.7 | 12.2 / 48 | 6% / 39% / 3% (89%) | 7.2 / 11.8 | 134k | 860 |
| `bb-nob3-c192-p64-keep` (host 4) | 54 / 163 / 192 | 32.5 / 52.4 | 24.2 / 96 | 9% / 67% / 7% (93%) | 7.2 / 16.2 | 74k | 960 |
| `bb-nob3-c96-p128-keep` (host 4) | 64 / 96 / 96 | 67.3 / 90.1 | 24.2 / 96 | 6% / 19% / 3% (68%) | 7.0 / 14.9 | 70k | 945 |
| `bb-nob3-c96-p64-keep-perf` (host 4) | 60 / 96 / 96 | 47.9 / 79.4 | 12.1 / 48 | 7% / 53% / 4% (89%) | 6.9 / 11.9 | 106k | 1000 |

#### Small-file tail

| Run | Large parts end at s | Tail s (share of wall) | Small PUTs on the wire while large parts run (median) |
| --- | --- | --- | --- |
| `bb-nob3-c48-p64` | 36.8 | 3.5 (9%) | 3 |
| `bb-nob3-c96-p64` | 24.3 | 2.6 (10%) | 3 |
| `bb-nob3-c96-p64-perf` | 19.8 | 3.3 (14%) | 4 |
| `bb-nob3-c96-p128` | 18.5 | 4.1 (18%) | 1 |
| `bb-nob3-c192-p64` | 25.0 | 3.7 (13%) | 2 |
| `bb-nob3-c96-p64-keep` | 21.5 | 1.4 (6%) | 4 |
| `bb-nob3-c192-p64-keep` | 21.8 | 0.3 (2%) | 15 |

#### Timelines

Each cell: second of the run, requests on the wire, GB/s of parts and objects S3 acknowledged
over that second (whole parts are counted when accepted, so single seconds are lumpy), and
system CPU.

`bb-nob3-c96-p64` (host 2, drop): a contended phase, then a clean one.

```
  1s  74  0.1  50%     2s  64  1.6  94%     3s  37  5.0  74%     4s  87  4.6  65%
  5s  19  7.3  66%     6s  68  3.7  66%     7s  58  6.7  46%     8s  52  5.7  54%
  9s  52  5.6  53%    10s  53  5.0  54%    11s  58  5.5  51%    12s  93  6.1  46%
 13s  96  9.1  16%    14s  96  9.4  13%    15s  79  9.2  18%    16s  96  7.9  30%
 18s  96  9.1  16%    19s  96  9.3  16%    20s  95  9.2  13%    21s  96  9.4  12%
 22s  95  9.1  14%    23s  96  9.4  14%    24s  94  9.1   9%    25s  64  4.1   2%
 26s  63  0.1   1%    27s  64  0.1   1%
```

`bb-nob3-c192-p64-keep` (host 4, keep): a 10 s start-up, then 10 to 11.5 GB/s.

```
  4s  51  0.9  97%     5s 124  2.4  92%     6s 145  5.0  87%     7s 136  5.7  88%
  8s 113  7.6  87%     9s 108  3.5  92%    10s 179  7.8  78%    11s 191 10.5  66%
 13s 125 11.4  81%    14s 191 10.1  72%    15s 190 10.9  66%    16s 190 11.5  74%
 17s 192 10.2  83%    18s 191 10.3  63%    19s 186 11.2  67%    20s 192 11.2  31%
 21s 192 12.2   6%
```

`bb-nob3-c96-p32` (host 2, drop): contended throughout, about 30 of 96 on the wire.

```
  1s  82  0.9  61%     2s  82  3.9  79%     3s  22  4.1  87%     4s  56  0.8  88%
  5s  29  3.7  65%     6s  32  2.7  78%     7s  33  2.6  78%     8s  33  2.8  74%
 ...  (10 to 81 on the wire, 1.9 to 5.3 GB/s, 59 to 82% system CPU, through 48 s)
 49s  78  0.9  90%    50s  60  6.8  73%    51s  94  4.4  66%    52s  63  8.2  31%
 53s  63  0.1   1%    54s  63  0.1   0%
```

#### Profiles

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

### BLAKE3 runs

These ran on host 1 with BLAKE3 hashed ahead of the upload and stored as object metadata, and
2 x N x part size of buffers. The first four rows and `bb-nob3-c48-p64` ran twice, within
1%; the rest ran once.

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

- **Hashing limits every BLAKE3 run.** blob-beam hashed a file with one thread issuing
  sequential 16 MiB buffered `pread`s from a cold page cache, with rayon spreading each chunk's
  BLAKE3 over the cores. For a split file one hash unit covers the whole original file (up to
  55.8 GiB), giving the whole-file and per-object digests in one pass. That runs at about
  2 GB/s on about 12 cores, while the disks give 22 GB/s to parallel direct reads.
- **Hashing and upload take turns.** Every split file is larger than the 4 GiB hash-ahead
  budget, so its unit is admitted only when nothing hashed waits to upload. In `bb-c48-p64`
  nothing is on the wire for 79 of its 124 s; during those seconds user CPU was 12.5%, system
  CPU 3.1% and disk reads 1.93 GB/s.
- **A 96 GiB budget barely helps.** It overlaps the two, but adds only 14%, because one hash
  stream is still slower than the upload.

Requests on the wire had a median of 0 in every BLAKE3 run, and their per-connection rates
while sending were 90 to 103 MB/s. There were no retries and no 503s. Report mode
(`--digests report`), used after the direct-read change, hashes the part buffers as they are
sent instead, with no hash-ahead and no second read.

### Caveats

- **Run-to-run spread:** the same setting varied by up to 15% (5.52 to 6.38 GiB/s), so the
  A/B's +29 to +35% at 192 connections is well outside it, while 96 connections with 64 MiB
  parts (+2 to +17%) is not clearly.
- **Order:** each host ran its settings in a fixed order.
- **Profiles:**
  - Each covers 12 s of one run.
  - The insert-side lock in the keep profile is inferred from the flat profile, not from a call
    graph.
  - The 32 MiB slowdown and the start-up phase are not explained.
- **Sampling:**
  - CPU is host-wide; one saturated thread would not show.
  - `ss` sampling can miss connections that open and close within 250 ms.
  - Host 1's runs computed per-connection rates over nominal 250 ms periods; the later runs
    used the measured time between samples.
- **Budget:** blob-beam's large-part workers are capped at 2 x N, each holding one buffer,
  whatever the budget, so the 8 x N budgets of hosts 2 to 4 changed nothing.
- **Hosts:** comparisons across hosts include host-to-host variation; the disk probe gave
  22 GB/s on host 2 and 15 GB/s on host 4.

## Cost

S3 request counts are estimated from the tree, not billed figures. Each run's objects were
deleted after the run. Spot price was $2.776 to $2.7877/h.

| Item | Before the direct-read change (26 runs) | After (one plan, run twice) |
| --- | --- | --- |
| i3en.24xlarge Spot | four machines, 56.9 min: **$2.65** | two machines, 9.8 and 7.1 min: **$0.78** |
| Root volume and IPv4 | about $0.01 | under $0.01 |
| S3 PUT-class requests, at $0.005 per 1,000 | about 307k: **$1.53** | about 109k: **$0.55** |
| S3 HEAD, LIST and GET | 150k HEADs and about 1,000 LIST pages: $0.07 | under $0.01 |
| S3 storage and transfer | under $0.01 (gateway endpoint) | under $0.01 |
| **Total** | **about $4.28** | **about $1.35** |

- A run with 64 MiB parts makes about 11,700 PUT-class requests on the whole tree, 14,100 with
  32 MiB and 10,500 with 128 MiB, and 2,520 on the large files alone (1,290 at 128 MiB).
- One pass of the comparison plan makes about 54,600: 3 x 2,520 for the 64 MiB large runs,
  1,290 at 128 MiB, 2 x 11,700 for the whole tree, about 19,800 for the CRT client (assuming
  8 MiB parts) and 2,520 for s5cmd. The tools' share was about $0.14 for the CRT client and
  $0.04 for s5cmd.
- The plan ran twice because the first pass's results existed only in its log, which was lost
  with the machine. That pass is assumed to have made the same requests, since it exited 0
  after a similar time. The job script now keeps its results under `results/`.

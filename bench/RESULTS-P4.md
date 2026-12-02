# P4 results: blob-beam uploads on a 100 Gbps Spot machine

**Machine: i3en.24xlarge** (Spot, us-east-1b, 2026-12-01 6:56 to 7:29 PM CT): 96 vCPU (Intel
Xeon Platinum 8259CL, Cascade Lake), 748 GiB of memory, **100 Gbps NIC baseline** (ENA),
**8 x 7.5 TB NVMe instance-store disks in RAID 0** (ext4, 54 TiB), Ubuntu 24.04, kernel
7.0.0-1018-aws. It uploaded to the cloudlease staging bucket in us-east-1 through the VPC's S3
gateway endpoint.

The machine came from cloudlease class `aws-nvme-02` (i3en.24xlarge, i7ie.24xlarge,
m5dn.24xlarge, m6idn.16xlarge), the fastest-NIC class with Spot capacity that evening.
spark-pm's release machine, c6id.24xlarge, had none in any of our zones, alone or in a
four-type c6id/m6id/i4i fleet. So the numbers here are for this box, not the release
machine.

## Headline

| | GiB/s | Share of the 100 Gbps NIC |
| --- | --- | --- |
| blob-beam defaults, spark-pm's staged format (BLAKE3 metadata), `bb-c48-p64` | **1.25** | 11% |
| blob-beam defaults without BLAKE3, `bb-nob3-c48-p64` | **3.81** | 33% |
| best run without BLAKE3, 96 connections, `bb-nob3-c96-p64` | **5.86** | 50% (peaks of 9.4 GB/s, 75 Gbps, over 5 s) |
| best run with BLAKE3, 96 connections and a 96 GiB hash-ahead, `bb-c96-p64-h96` | **1.61** | 14% |

- **What limits the BLAKE3 runs is reading for the hash, not S3, the NIC or the CPU.**
  blob-beam hashes each split unit (24 GiB) through mmap from a cold page cache at about
  2 GB/s using about 12 cores. That is 160 MB/s per core, so the cores are waiting on page
  faults, while the disks give 22 GB/s to parallel direct reads. Every split unit is larger
  than the 4 GiB hash-ahead budget, so hashing and uploading also take turns. In
  `bb-c48-p64`, nothing is on the wire for 79 of its 124 seconds. A 96 GiB budget lets them
  overlap, but adds only 14%, because one hash stream at about 2 GB/s is still slower than
  the upload.
- **Without BLAKE3, the limit is the number of connections**, at 85 to 100 MB/s per
  connection, up to about 96. At 192 connections the run is *slower* (4.98 GiB/s): kernel
  CPU time rises from 8% (48 connections) to 29% (96) to 61% (192) of 96 vCPUs, while user
  time stays at 3 to 6%. The cause is not known; profiling would find it.
- There were **no retries and no 503s** in any of the 13 runs. Per-peer rates are uniform
  (coefficient of variation 0.0 to 0.2).
- Context only, not a same-machine comparison: spark-pm staged the 9.39M release at about
  **1.87 GiB/s** on a c6id.24xlarge (37.5 Gbps, Ice Lake). That figure is for its large files
  over a 73 s window; whether that window includes its BLAKE3 pass is unconfirmed (from the
  9.39M run notes, not re-measured here). This box's NIC is faster, but its cores are older
  and its disk layout differs. blob-beam's BLAKE3 path at 1.25 to 1.61 GiB/s is not faster
  than that figure, for the reason above. spark-pm hashes up to 32 files at once, while
  blob-beam hashes one large unit at a time.

## What was run

- **Tree** (`s3-bench gen`, seed 1): 9,213 files, 166,316,719,379 bytes (154.9 GiB), shaped like
  the 9.39M PMC release: 3 files split into 7 objects of up to 24 GiB, 13 more files from
  79 MiB to 16.8 GiB, and 9,197 small files (median 74 KiB). That is 9,217 objects. Generated
  in 64 s (2.58 GB/s on 96 threads).
- **Order:** job 1 and job 2 each ran `bb-c48-p64`, `bb-nob3-c48-p64`, `bb-c96-p64`,
  `bb-c128-p64` and `bb-c96-p128`; job 3 ran `bb-nob3-c96-p64`, `bb-nob3-c192-p64` and
  `bb-c96-p64-h96`. Each job regenerated the tree, and each run started from a dropped page
  cache and an emptied prefix of its own.
  - `bb-cN-pM` is N connections (the transport's cap on requests in flight), M MiB parts and
    2 x N x M MiB of part buffers, with `x-amz-meta-blake3` on every object and `whole-blake3`
    and `whole-parts` on split parts.
  - `nob3` runs have no BLAKE3 (`ContentDigest::None`, no hash-ahead); S3's full-object
    CRC-64/NVME is the only check.
  - `-h96` sets a 96 GiB hash-ahead budget instead of 4 GiB.
- **Verification:** after every run, one `ListObjectsV2` held exactly the manifest's 9,217
  keys and sizes. `HeadObject` checked `whole-parts` and, on BLAKE3 runs, `blake3` and
  `whole-blake3` on every split part plus a sample (251 objects in jobs 1 and 2) or on every
  object (9,217 in job 3). The CRC-64/NVME that S3 stored matched the CRC of the bytes written
  on every HEAD. Every run passed.
- **Versions:**
  - s3-bench built from blob-beam `06ebc30` (sha256 `609a62e2039dbc17cd6ac449ca8c5ca2101d634a6efbf0fbfd3650a875e047cb`),
    rustc 1.100.0, ubuntu:24.04 glibc
  - job scripts from `87a8d6d` (job 1), `92525aa` (job 2, which adds the CPU and disk sampler)
    and `48ff1e8` (job 3, which adds full verification and `-hG`)
- **Disk ceiling:** a cold direct read of the 8 largest files at once (4 GiB of each) ran at
  22 GB/s.

## Per run

Job 2 for the first five runs (job 1 repeated them within 1%), job 3 for the rest. Throughput
is the tree's bytes over the uploader's wall time, start to exit.

| Run | Settings | Wall s | GiB/s | GB/s | % of 100 Gbps | Objects/s | Repeat (job 1) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `bb-c48-p64` | BLAKE3, 48 conns, 64 MiB parts, 6 GiB | 123.6 | **1.25** | 1.35 | 11% | 75 | 123.6 s, 1.25 GiB/s |
| `bb-nob3-c48-p64` | no BLAKE3, 48 conns, 64 MiB, 6 GiB | 40.6 | **3.81** | 4.10 | 33% | 227 | 40.8 s, 3.79 GiB/s |
| `bb-c96-p64` | BLAKE3, 96, 64 MiB, 12 GiB | 109.0 | **1.42** | 1.53 | 12% | 85 | 109.0 s, 1.42 GiB/s |
| `bb-c128-p64` | BLAKE3, 128, 64 MiB, 16 GiB | 108.0 | **1.44** | 1.54 | 12% | 85 | 108.0 s, 1.43 GiB/s |
| `bb-c96-p128` | BLAKE3, 96, 128 MiB, 24 GiB | 112.4 | **1.38** | 1.48 | 12% | 82 | 111.8 s, 1.39 GiB/s |
| `bb-nob3-c96-p64` | no BLAKE3, 96, 64 MiB, 12 GiB | 26.5 | **5.86** | 6.29 | 50% | 348 | — |
| `bb-nob3-c192-p64` | no BLAKE3, 192, 64 MiB, 24 GiB | 31.1 | **4.98** | 5.35 | 43% | 296 | — |
| `bb-c96-p64-h96` | BLAKE3, 96, 64 MiB, 12 GiB, 96 GiB hash-ahead | 96.0 | **1.61** | 1.73 | 14% | 96 | — |

### Streams

"Requests on the wire" is `Uploader::counters()` (`UploadPart` plus `PutObject` in flight),
sampled every 250 ms. "TCP active" is the uploader's connections whose `bytes_acked` grew in a
250 ms period, sampled with `ss`.

| Run | Requests on the wire: min / p10 / median / p90 / max | mean | tail-decile mean | TCP active median / p90 | Connections opened | S3 peers |
| --- | --- | --- | --- | --- | --- | --- |
| `bb-c48-p64` | 0 / 0 / 0 / 48 / 48 | 15.4 | 16.2 | 0 / 48 | 285 | 43 |
| `bb-nob3-c48-p64` | 0 / 47 / 48 / 48 / 48 | 46.9 | 42.2 | 48 / 48 | 147 | 45 |
| `bb-c96-p64` | 0 / 0 / 0 / 96 / 96 | 18.6 | 16.6 | 0 / 95 | 419 | 39 |
| `bb-c128-p64` | 0 / 0 / 0 / 128 / 128 | 21.2 | 14.5 | 0 / 128 | 519 | 34 |
| `bb-c96-p128` | 0 / 0 / 0 / 96 / 96 | 17.5 | 11.9 | 0 / 95 | 425 | 46 |
| `bb-nob3-c96-p64` | 0 / 59 / 75 / 96 / 96 | 76.7 | 57.2 | 75 / 96 | 211 | 15 |
| `bb-nob3-c192-p64` | 0 / 64 / 121 / 189 / 192 | 122.1 | 53.0 | 74 / 191 | 264 | 25 |
| `bb-c96-p64-h96` | 0 / 0 / 0 / 96 / 96 | 20.8 | 44.1 | 0 / 96 | 456 | 45 |

| Run | Per-connection MB/s while active: p10 / median / p90 (CV) | Per-peer MB/s: min / median / max (CV) | Peak buffered / budget GiB | Retries | 503s |
| --- | --- | --- | --- | --- | --- |
| `bb-c48-p64` | 85.2 / 103.4 / 107.5 (0.1) | 2.1 / 103.2 / 106.9 (0.2) | 5.77 / 6.0 | 0 | 0 |
| `bb-nob3-c48-p64` | 80.1 / 91.2 / 97.1 (0.1) | 55.6 / 90.9 / 97.6 (0.1) | 5.98 / 6.0 | 0 | 0 |
| `bb-c96-p64` | 67.2 / 97.7 / 107.5 (0.2) | 59.0 / 98.4 / 106.2 (0.2) | 11.77 / 12.0 | 0 | 0 |
| `bb-c128-p64` | 48.9 / 89.6 / 107.5 (0.3) | 49.4 / 81.5 / 99.8 (0.2) | 15.77 / 16.0 | 0 | 0 |
| `bb-c96-p128` | 69.7 / 99.3 / 107.5 (0.2) | 38.7 / 94.2 / 108.6 (0.2) | 23.75 / 24.0 | 0 | 0 |
| `bb-nob3-c96-p64` | 53.9 / 86.9 / 91.7 (0.2) | 81.7 / 86.0 / 87.5 (0.0) | 11.92 / 12.0 | 0 | 0 |
| `bb-nob3-c192-p64` | 38.5 / 57.4 / 74.5 (0.3) | 47.0 / 54.2 / 69.2 (0.1) | 23.95 / 24.0 | 0 | 0 |
| `bb-c96-p64-h96` | 59.7 / 100.8 / 107.5 (0.2) | 57.9 / 98.6 / 106.6 (0.2) | 11.77 / 12.0 | 0 | 0 |

### CPU and disk

Host-wide `/proc/stat` and the RAID device's reads from `/proc/diskstats`, once a second over
each run's window (jobs 2 and 3).

| Run | CPU busy mean / p90 | Disk read GB/s mean / p90 / max | Verified (HEADs, CRC matched) |
| --- | --- | --- | --- |
| `bb-c48-p64` | 14% / 17% | 1.35 / 2.14 / 2.27 | 9217 listed, 251 HEADs, 251 CRC |
| `bb-nob3-c48-p64` | 11% / 12% | 4.12 / 5.02 / 7.16 | 9217 listed, 251 HEADs, 251 CRC |
| `bb-c96-p64` | 17% / 19% | 1.53 / 2.16 / 2.27 | 9217 listed, 251 HEADs, 251 CRC |
| `bb-c128-p64` | 18% / 21% | 1.54 / 2.17 / 2.30 | 9217 listed, 251 HEADs, 251 CRC |
| `bb-c96-p128` | 18% / 29% | 1.49 / 2.15 / 2.26 | 9217 listed, 251 HEADs, 251 CRC |
| `bb-nob3-c96-p64` | 36% / 86% | 6.51 / 9.96 / 10.10 | 9217 listed, 9217 HEADs, 9217 CRC |
| `bb-nob3-c192-p64` | 72% / 99% | 5.53 / 11.21 / 16.09 | 9217 listed, 9217 HEADs, 9217 CRC |
| `bb-c96-p64-h96` | 21% / 38% | 1.74 / 2.11 / 2.18 | 9217 listed, 9217 HEADs, 9217 CRC |

`bb-c48-p64`, split by phase: during the 79 s with nothing on the wire (hashing), user CPU was
12.5%, system CPU 3.1% and disk reads 1.93 GB/s. During the 43 s uploading, user CPU was 4.2%,
system CPU 6.1% and disk reads 0.27 GB/s, because the upload re-reads what was just hashed from
page cache.

| Run | User | System | Softirq |
| --- | --- | --- | --- |
| `bb-nob3-c48-p64` | 3% | 8% | 1% |
| `bb-nob3-c96-p64` | 5% | 29% | 2% |
| `bb-nob3-c192-p64` | 6% | 61% | 6% |
| `bb-c96-p64-h96` | 13% | 7% | 1% |

### Timelines

`bb-c48-p64`, every 5 s: requests on the wire, then GB/s confirmed over the previous 5 s

```
   5s   0  0.0    10s   0  0.0    15s   0  0.0    20s   0  0.0    25s   0  0.0
  30s  48  0.4    35s  48  4.9    40s  48  5.1    45s  48  1.7    50s   0  0.1
  55s   0  0.0    60s   0  0.0    65s   0  0.0    70s  48  1.3    75s  48  5.1
  80s   0  1.5    85s   0  0.0    90s   0  0.0    95s  48  1.6   100s   1  5.1
 105s   0  0.0   110s  48  1.3   115s  23  2.9   120s   0  1.5
```

`bb-nob3-c48-p64`, every 5 s: requests on the wire, then GB/s confirmed over the previous 5 s

```
   5s  48  3.3    10s  48  4.7    15s  48  4.7    20s  48  4.7    25s  48  4.7
  30s  48  4.8    35s  48  4.7    40s   0  1.7
```

`bb-nob3-c96-p64`, every 5 s: requests on the wire, then GB/s confirmed over the previous 5 s

```
   5s  57  4.3    10s  96  7.4    15s  96  8.0    20s  96  9.4    25s  62  4.1
```

`bb-c96-p64-h96`, every 5 s: requests on the wire, then GB/s confirmed over the previous 5 s

```
   5s   0  0.0    10s   0  0.0    15s   0  0.0    20s   0  0.0    25s   0  0.0
  30s  96  0.1    35s  96 10.1    40s   0  1.8    45s   0  0.0    50s   0  0.0
  55s  96  3.0    60s   0  4.8    65s   0  0.0    70s   0  0.0    75s  29  6.3
  80s   0  0.4    85s   0  4.5    90s  67  2.0    95s   0  0.2
```

## What limited each run

| Runs | Limit | Evidence |
| --- | --- | --- |
| BLAKE3 runs, 4 GiB hash-ahead | hashing, one unit at a time from a cold mmap at about 2 GB/s, alternating with upload | median 0 requests on the wire; 2 GB/s disk reads and about 12 busy cores while hashing; more connections add 14% at most |
| `bb-c96-p64-h96` | the same single hash stream, now overlapping the upload | 1.61 GiB/s; the wire is still idle between units; the total hash time (166 GB at about 2 GB/s, about 83 s) is most of the 96 s |
| `bb-nob3-c48-p64` | connection count | a flat 48 requests; 91 MB/s per connection; CPU 11%; the NIC at 33% |
| `bb-nob3-c96-p64` | connection count, plus a ramp-up and a small-file tail that are large in a 26 s run | 9.4 GB/s in the best 5 s; 87 MB/s per connection; CPU p90 86% (system time) |
| `bb-nob3-c192-p64` | kernel CPU | system CPU 61% mean, 99% at p90; per-connection rate down to 57 MB/s |

Not limits here: the NIC (50% at most), the disks (16 GB/s at most, against 22 GB/s), S3 request
rates (no 503s at up to 348 objects/s and 6.3 GB/s on one prefix), and slow S3 front ends.

## P5 recommendation

**Skip P5 as scoped.** There was no `503 SlowDown` and no slow S3 front end, so an IP-rotating
resolver and hedging have nothing to fix here. Adaptive concurrency is premature: 96 connections
beat 192, and the reason is kernel CPU cost, which a controller would only work around. Raising
the default to about 96 connections captures most of it.

**Do instead, in this order:**

1. **The BLAKE3 read path.** Hash large units with parallel large `pread`s (or `O_DIRECT`)
   rather than mmap page faults on a cold file. The disks give 22 GB/s and BLAKE3 has cores to
   spare, so this is the 2 GB/s cap on every BLAKE3 run. Hash more than one large unit at a
   time, as spark-pm hashes up to 32 files.
2. **Overlap hashing with upload** for units larger than the hash-ahead budget. Today a unit
   over budget is admitted only when nothing hashed is still waiting to upload
   (`src/upload/scheduler.rs:219`). Together with step 1, the BLAKE3 runs should approach the
   no-BLAKE3 numbers.
3. **Profile the kernel time** of 96 to 192 connections (`perf` on `bb-nob3-c192-p64`). It
   could be page faults and zeroing of fresh part buffers, page cache contention, or the TCP
   send path. Then set the default connection count.

The measure for each step is the same tree on the same class of machine, with each run verified
and each step shown faster.

## Caveats

- **Order:** runs went in a fixed order, though job 1 and job 2 repeated the same order within
  1%. i3en.24xlarge has a fixed 100 Gbps baseline, not a burst allowance; ENA allowance counters
  were not recorded.
- **Memory:** the scaling runs change buffer memory along with connections or part size
  (2 x N x M), so they do not isolate one variable.
- **CPU sampling:** CPU is host-wide; one saturated thread would not show. The disk rate is the
  RAID device alone. The sampler's windows include `netsample` setup and the uploader's result
  writing (well under a second).
- **TCP sampling:** `ss` sampling can miss connections that open and close within 250 ms, and
  counts any new connection to port 443 on the host. The request counts come from the uploader
  itself.
- **Integrity coverage:** jobs 1 and 2 checked S3's CRC on 251 sampled objects per run,
  including every split part. Job 3 checked all 9,217. The no-BLAKE3 run's integrity rests on
  those CRCs and the listing.

## Cost

| Item | Basis | Cost |
| --- | --- | --- |
| i3en.24xlarge Spot | 6:56:33 to 7:29:01 PM CT (32.5 min) at $2.776/h until 7:00, then $2.788/h | **$1.51** |
| Root volume and IPv4 | 40 GiB gp3 and one address, about $0.01/h | under $0.01 |
| S3 PUT-class requests | about 11,700 per run with 64 MiB parts and 10,500 with 128 MiB; about 150k in all, at $0.005 per 1,000 | **$0.75** |
| S3 HEAD and LIST | 30,161 HEADs at $0.0004 per 1,000; about 520 LIST pages at $0.005 per 1,000 | $0.02 |
| S3 storage | 155 GiB for about 3 minutes per run | under $0.01 |
| Data transfer | through the S3 gateway endpoint | $0 |
| Earlier pools | `aws-c6id-24xl` and `aws-nvme-96`: every create refused for capacity | $0 |
| **Total** | | **about $2.28** |

S3 request counts are estimated from the tree, not billed figures; the bill was not checked.
Every object was deleted by each run and again by the job, and the run's prefix was swept from
`main` afterwards: 0 objects and 0 open multipart uploads under `staging/`.

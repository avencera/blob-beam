# Google Cloud Storage throughput

On a 100 Gbps Compute Engine VM with eight local NVMe SSDs (Host D), blob-beam
uploaded the 154 GiB large set at **4.81 GiB/s** (median of two runs: 4.754 and
4.875 GiB/s, at **15.85 GiB** peak RSS) and downloaded it at **2.58 GiB/s**
(2.581 and 2.582 GiB/s with `c96 / 32 MiB chunk / 4 MiB write-buffer / direct`),
beating stock `gcloud storage` on the same VM (**2.28 GiB/s** down) by **13.3%**
with 3.3× less CPU and 46% fewer GET requests. The 9,213-file full tree passed
100% in `auto` mode at **4.77 GiB/s up** and **2.55 GiB/s down** (0 unsettled,
0 retries).

In RAM (`tmpfs`, removing the local SSD ceiling), optimized HTTP upload hit
**8.19–8.31 GiB/s** (**70.3–71.4 Gbps** end-to-end, **97.4–100.0 Gbps** 10–90%
steady) at 16.0 GiB RSS, **+12.7%** over `v0.6.0` (7.26 GiB/s at 24.7 GiB RSS)
and **4.41×** faster than stock `gcloud storage` (1.86 GiB/s). On `tmpfs`
downloads (53.92 GiB, 16 objects), the per-file buffered writer (Host E) lifted
buffered `tmpfs` throughput from **3.49 GiB/s** to **5.45 GiB/s** on DirectPath
ALTS (**5.12–5.32 GiB/s** HTTP), and opt-in `WriteMode::Mmap` (Hosts F and G)
reached **8.50–8.52 GiB/s** (**73.0–73.2 Gbps** end-to-end, **89.4–92.3 Gbps**
10–90% steady) on HTTP (**8.00–8.23 GiB/s** DirectPath ALTS) — **1.51×–2.15×**
same-VM `gcloud storage` (**5.64 GiB/s** on Host G; **3.97 GiB/s** on Host F;
**4.90 GiB/s** on Host E).

Downloading directly into application memory via `Fetcher::download_to_sink` on
the same 53.92 GiB prefix and VM (Host G, with full BLAKE3 verification) reached
**9.74 GiB/s** (repeat **9.56 GiB/s**, **83.7 Gbps** end-to-end, **43.7 GiB**
peak OS RSS) when loading complete objects into `BytesSink`, taking the
assembled `Bytes`, verifying, and dropping per object, and **8.49–8.91 GiB/s**
(**73.0–76.5 Gbps**, DirectPath ALTS, **54.7 GiB** peak OS RSS) when retaining
all 16 assembled objects (**53.92 GiB**) live in memory simultaneously until
every object finishes and verifies. Separately, a counting-only sink
(`--sink memory --blake3`, which streams and hashes without retaining object
buffers) reached **10.70 GiB/s** (**92.0 Gbps** end-to-end, **100.6 Gbps**
10–90% steady, **451 MiB** RSS; **10.51 GiB/s** repeated on Host F).

On an earlier 100 Gbps VM running `v0.6.0` (Host C), blob-beam uploaded the
154 GiB large set at **4.47 GiB/s** (49.3 GiB RSS) and downloaded it at
**2.30 GiB/s**, while stock `gcloud storage` reached **3.10** and **2.45 GiB/s**.
The default `auto` mode stays on HTTP on Compute Engine: HTTP outperforms
DirectPath ALTS end-to-end on both `tmpfs` (8.19 vs 2.77–3.08 GiB/s up) and
local SSDs (4.81 vs 4.22 GiB/s up) with lower CPU and 4.3× lower download RSS.

## End-to-end results

Rates are useful GiB/s, upload then download. A pair must pass both directions
to enter the table. A single pair is a single observation. The median of two
values is their arithmetic mean. Parentheses give the number of pairs.
Each median uses one host and one build, calculated separately by direction.

| Set | Client | A, 50 Gbps | B, 50 Gbps | C, 100 Gbps |
|---|---|---:|---:|---:|
| Large | blob-beam Auto, HTTP | — | 2.387 / 1.297 (3) | 4.471 / 2.295 (2) |
| Large | Forced HTTP | 2.340 / 1.295 (1) | 2.332 / 1.287 (1) | 4.485 / 2.208 (2) |
| Large | DirectPath ALTS, shards | — | 1.917 / 1.284 (1) | — |
| Large | gRPC TLS, shards | 1.905 / 1.293 (1) | — | — |
| Large | gcloud storage | — | 2.092 / 1.258 (1) | 3.101 / 2.448 (2) |
| Large | Auto, BLAKE3 report | — | 2.383 / 1.284 (1) | — |
| Large | Previous Auto, DirectPath | — | 0.517 / 1.283 (1) | — |
| Full | Auto | — | Failed | Failed |
| Full | Forced HTTP | — | — | 4.346 / 2.319 (1) |
| Full | gcloud storage | — | 1.926 / 1.266 (1) | 3.428 / 2.301 (1) |

### Comparison with S3

The [S3 upload](RESULTS-UPLOAD.md) and [S3 download](RESULTS-DOWNLOAD.md)
results used an AWS i3en.24xlarge with 96 vCPUs, eight NVMe drives and a
100 Gbps NIC. The large-set reference uses 192 connections, 64 MiB parts
and 16 MiB ranges. The full-tree download uses `sync`. The AWS figures are
the published reference runs. The GCS figures are the medians above.

| Workload | AWS S3 at 100 Gbps | GCS at 100 Gbps | AWS rate scaled to 50 Gbps | GCS measured at 50 Gbps |
|---|---:|---:|---:|---:|
| Large upload, GiB/s | 8.84 | 4.47 | 4.42 | 2.39 |
| Large download, GiB/s | 7.52 | 2.30 | 3.76 | 1.30 |
| Full upload, GiB/s | 8.52 | 4.35 forced HTTP | 4.26 | — |
| Full download, GiB/s | 6.96 | 2.32 forced HTTP | 3.48 | — |

The scaled column halves the S3 rate to show equal NIC efficiency. It is a
calculation. At 100 Gbps the GCS large-set rates reached 51% and 31% of the
published S3 rates. The hardware and client timing differ. The GCS download
timer includes a filesystem flush.

## Why Auto uses HTTP

The fixed file `large/02.bin` contains 4,259,178,030 bytes. A 5 GiB shard
target kept it on a single ordered resumable write with `BidiWriteObject`.
A 256 MiB target allowed 16 parallel shards. This raised upload throughput
from 0.072 to 0.836 GiB/s over TLS and from 0.080 to 0.646 GiB/s over ALTS.
The large-set gRPC runs used the smaller target with up to 32 shards per
object. Shards carried 164,875,410,038 bytes (99.68%). Ordered streams carried
527,767,333 bytes. The old Auto policy used ordered streams for the whole set.

On host B the previous Auto upload took 298.18 s. The new Auto median was
64.54 s on the same input, with the same CRC32C and BLAKE3 checks. HTTP
used XML multipart for all large bytes. The successful full HTTP run used
multipart for 165,630,439,136 bytes (99.59%) and single PUTs for 686,280,243.
Forced HTTP uploaded faster than TLS on A and DirectPath on B. The gRPC pool and
scheduler settings stayed unchanged. Use `grpc` for DirectPath with TLS
fallback, `grpc-direct` to require ALTS or `grpc-tls` to force TLS. The TLS
tests also set `GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true`. All gRPC downloads
used parallel `ReadObject`. This project did not have access to `BidiReadObject`.

The download bottleneck remains unknown. On B the Auto download rate of
1.297 GiB/s was close to the direct write baseline of 1.299 GiB/s. On C
both Auto (2.295 GiB/s) and gcloud (2.448 GiB/s) exceeded the short direct
write test (1.581 GiB/s). That test cannot establish a throughput limit.
The RAID device had I/O in progress for 99.2% of the Auto download on B
and 98.5% on C. This measures time with work outstanding. On C the faster
gcloud download shows that the same disks could sustain a higher rate.

## Machines and input

Runs took place on December 12, 2026 in us-central1-a against separate regional
STANDARD buckets in us-central1. All VMs used Debian 13, kernel
`6.12.121+deb13-cloud-amd64`, Intel Xeon Platinum 8581C at 2.30 GHz, gVNIC
(`gve`), MTU 1460, Google Cloud SDK 594.0.1 and an attached bucket-scoped
account. The local NVMe device model was `nvme_card0`. Only unmounted,
blank 375 GiB drives with distinct Google local SSD links were striped with
mdadm RAID 0 and formatted as ext4. The 10 GiB boot disk was excluded.

| Host | Machine | vCPU / RX queues | SSDs | Direct read / write GiB/s | CRC32C / BLAKE3 / both GiB/s |
|---|---|---:|---:|---:|---:|
| A, 50 Gbps | c4n-standard-24-lssd | 24 / 24 | 4 | 2.539 / 1.327 | 176.05 / 80.15 / 56.87 |
| B, 50 Gbps | c4n-standard-24-lssd | 24 / 24 | 4 | 2.519 / 1.299 | 168.61 / 81.18 / 57.90 |
| C, 100 Gbps | c4n-standard-48-lssd | 48 / 48 | 8 | 5.075 / 1.581 | 163.70 / 139.94 / 76.70 |

Before generating input, fio wrote then read 4 GiB per job, eight jobs,
libaio, direct I/O, depth 8, sequential 1 MiB blocks. `s3-bench hash-rate`
processed a private 16 MiB buffer 128 times on each available CPU.
These are in-memory hash rates.

Host A and the previous Auto client on B used commit
`d94b9842cfb4e6fdb21d520678d5badda88d6377`. The other B clients and C used
`01702d50eb09cdc26179faebf001c4d8d1c78619`. Both builds used rustc 1.100.1
(20ddd0171), default features `cli,gcs-grpc`, dynamic GNU linking and GNU ld.
Build on a compatible Linux host before allocating a VM.

```sh
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=/usr/bin/gcc \
  RUSTFLAGS='-D warnings -C link-arg=-fuse-ld=bfd' PROTOC=/nonexistent \
  cargo build --locked --release --target x86_64-unknown-linux-gnu \
  --bin blob-beam --example s3-bench
```

Each VM generated [the same tree](README.md#the-tree) once. The manifest
SHA256 was `b670c03631a8d96453401f935e2589d75f53560bc1720e130bc92c36ac9d70e3`
on all three hosts. The large set has 16 files, 20 staged objects and
165,403,177,371 bytes. The full tree has 9,213 files, 9,217 staged objects
and 166,316,719,379 bytes. Three files split at 24 GiB. Both clients
transferred the same staged keys and boundaries. No timed run joined files.

```sh
cd /mnt/bench
s3-bench gen --root /mnt/bench/input --manifest /mnt/bench/manifest.json \
  --seed 1 --scale 1 --small-files 9197 --split-bytes 24GiB
s3-bench link --root input --manifest manifest.json --files large --out large
s3-bench keys --manifest manifest.json --files all --materialize-from input \
  --out stage-all > keys-all
s3-bench check-download --manifest manifest.json --files all --layout objects \
  --dir stage-all --blake3 all
s3-bench keys --manifest manifest.json --files large > keys-large
mkdir stage-large
while IFS= read -r key; do
  mkdir -p "stage-large/$(dirname "$key")"
  ln "stage-all/$key" "stage-large/$key"
done < keys-large
find stage-large -type f -printf '%P\n' | sort | cmp keys-large -
```

## Timing and checks

Use a fresh random prefix per pair, including warm-ups. Follow the
[driver commands](README.md#google-cloud-storage). Each transfer started
after `sync -f /mnt/bench` and a cold page cache. Downloads started with
an empty or new destination. `netsample` timed process startup, discovery,
transfers, retries and finalization, then ran `sync -f` on the download
directory before it stopped the timer. Generation, staging, independent
verification and deletion were outside the interval. The controller removed
each prefix after the pair and checked for outstanding multipart uploads
before deleting each bucket.

The listing had to match every key, stored length and CRC32C. The driver
compared generation fingerprints between blob-beam receipts and listings.
For both clients the verified listing had to match after download and every
output had to match the manifest BLAKE3. The separate report run checked
object and whole-file BLAKE3 values from upload buffers.

Stock gcloud had no explicit parallel composite upload enable setting.
The threshold was 150M, component size 50M and compatibility check True.
The warm-up object had 32 components. Each large set had 427 components
across 18 composite objects. The full C set had the same 427. The B full
listing recorded only the first page, with 203 components across 11 objects.
Component counts show the stored composition. Exact temporary request and
delete counts were unavailable. No client logged a 429 in accepted samples.

## Failed or missing samples

- Host A stopped after three download failures. The gcloud warm-up and large
  copy required an existing destination directory. Host B and C created
  that directory first and verified the prefix inside it. The A DirectPath
  large download exited with an error. Its detailed cause was unavailable.
  B completed the same transfer. The three A uploads marked † passed the
  listing check only. Their pairs are excluded from every median.
- The B and C full Auto uploads exited after 64.63 and 36.14 seconds at
  `BulkUploadReport::has_unsettled()`. That check rejects unknown outcomes,
  conflicts and pending cleanup. The original summary did not distinguish
  these cases. The exact cause is unknown. Neither attempt has a valid
  upload rate or a download. Auto and forced HTTP selected the same upload
  plan and transport. The successful C HTTP pair remains a separate sample.
- Local checks with 9,217 single PUTs of 74 KiB and generation-pinned
  metadata reads confirmed all receipts at both 96 and 192 connections.
  All receipts also passed when nine PUTs per run returned 503 after the
  mock stored the data. If the first metadata GET also returns 503, the
  client retries the GET and can confirm the original write by its marker,
  length and CRC32C without sending another PUT.
  A separate mock returned 503 on one of two writes and 404 on readback.
  The client reported one unknown result and did not replay the write.
  This reproduces the rejection condition. The live logs do not establish
  that the service returned those codes. The driver now reports each
  failure count separately.
- Earlier setup attempts produced no accepted measurements. A static
  executable failed on the VM, so the measured runs used dynamic binaries.
  The guest time limits were 53 and 28 minutes. Host C ran HTTP, Auto,
  gcloud, the full-tree attempts, then gcloud, Auto, HTTP. Time remaining
  was insufficient for a third round. At 50 Gbps the gcloud and DirectPath
  reruns and the previous Auto baseline left time for three new Auto pairs
  but fewer repeats of the other clients.

## Individual measurements

Up and down are separate timers. Host letters identify the machines above.
The last rows give column medians for repeated settings. For a single
successful pair its values also give the median. Warm-ups and fixed-file
tests are separate from the large and full results.

Useful GiB/s = verified unique bytes / elapsed seconds / 2³⁰.
Payload Gbps = useful GiB/s × 8.589934592. NIC % = payload Gbps × 100 /
rated Gbps. These are payload equivalents. The 10–90% rate interpolates
between byte samples. For blob-beam it follows confirmed uploads and
received downloads. For gcloud it uses observed TCP bytes. Bursts of
confirmations can exceed NIC speed on short probes. They do not measure
instantaneous wire speed.

CPU is user plus system seconds divided by wall seconds. RSS is the peak
from GNU time in MiB. For gcloud this does not sum simultaneous processes.
Disk R and W are RAID sector deltas converted to GiB/s. Busy is the RAID
device's busy milliseconds divided by elapsed milliseconds.

| Host and run | Way | Seconds | GiB/s | Gbps | NIC % | 10–90% Gbps | CPU cores | RSS MiB | Disk R | Disk W | Busy % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A warm-http | Up | 3.37 | 1.178 | 10.12 | 20.24 | 49.12 | 1.01 | 4092.4 | 1.178 | 0.002 | 46.3 |
| A warm-http | Down | 3.58 | 1.109 | 9.53 | 19.05 | 12.39 | 1.59 | 792.7 | 0.001 | 1.111 | 80.3 |
| A warm-cloud † | Up | 7.92 | 0.501 | 4.3 | 8.6 | 12.08 | 2.36 | 95.4 | 0.501 | 0.002 | 17.7 |
| A grpc-tls-single | Up | 55.06 | 0.072 | 0.62 | 1.24 | 0.62 | 0.05 | 64.7 | 0.072 | 0.002 | 1.1 |
| A grpc-tls-single | Down | 3.66 | 1.082 | 9.3 | 18.6 | 13.42 | 2.35 | 889.7 | 0.001 | 1.085 | 80.8 |
| A grpc-tls-shards | Up | 4.74 | 0.836 | 7.18 | 14.37 | 88.89 | 0.77 | 290.5 | 0.836 | 0.002 | 13 |
| A grpc-tls-shards | Down | 3.67 | 1.082 | 9.3 | 18.59 | 13.05 | 2.35 | 1083.9 | 0.001 | 1.084 | 79.9 |
| A grpc-direct-single | Up | 49.45 | 0.08 | 0.69 | 1.38 | 0.7 | 0.04 | 74.6 | 0.08 | 0.002 | 1.3 |
| A grpc-direct-single | Down | 3.76 | 1.054 | 9.05 | 18.1 | 13.68 | 1.33 | 823.2 | 0.001 | 1.056 | 70.5 |
| A grpc-direct-shards | Up | 6.14 | 0.646 | 5.55 | 11.09 | 88.97 | 0.38 | 287.8 | 0.646 | 0.002 | 9.3 |
| A grpc-direct-shards | Down | 3.76 | 1.054 | 9.05 | 18.1 | 13.33 | 1.38 | 826.1 | 0.001 | 1.055 | 79.6 |
| A http-large-1 | Up | 65.83 | 2.34 | 20.1 | 40.2 | 22.44 | 1.59 | 24748.5 | 2.34 | 0.001 | 92.2 |
| A http-large-1 | Down | 118.97 | 1.295 | 11.12 | 22.25 | 11.19 | 1.57 | 940.6 | 0 | 1.297 | 99.2 |
| A direct-large-1 † | Up | 79.88 | 1.928 | 16.56 | 33.13 | 29.3 | 1.43 | 2748.8 | 1.928 | 0.002 | 42.9 |
| A tls-large-1 | Up | 80.88 | 1.905 | 16.36 | 32.72 | 28.09 | 1.85 | 3116.4 | 1.905 | 0.002 | 52 |
| A tls-large-1 | Down | 119.18 | 1.293 | 11.1 | 22.21 | 11.15 | 2.6 | 1142.6 | 0 | 1.295 | 98.8 |
| A cloud-large-1 † | Up | 77.08 | 1.999 | 17.17 | 34.34 | 21.88 | 10 | 95.2 | 2 | 0.001 | 77.4 |
| B warm-http | Up | 11.96 | 0.332 | 2.85 | 5.7 | 28.33 | 0.25 | 4088.8 | 0.332 | 0.012 | 13.1 |
| B warm-http | Down | 3.65 | 1.085 | 9.32 | 18.65 | 12.44 | 1.56 | 740.4 | 0.001 | 1.099 | 79.9 |
| B warm-cloud | Up | 8.06 | 0.492 | 4.22 | 8.45 | 12.95 | 2.25 | 94.7 | 0.492 | 0.013 | 16.3 |
| B warm-cloud | Down | 7.17 | 0.554 | 4.75 | 9.51 | 19.09 | 3.28 | 94.2 | 0 | 0.566 | 42.7 |
| B warm-direct | Up | 7.54 | 0.526 | 4.52 | 9.03 | 56.77 | 0.31 | 304.1 | 0.526 | 0.013 | 8.9 |
| B warm-direct | Down | 3.75 | 1.056 | 9.08 | 18.15 | 13.04 | 1.4 | 854.6 | 0.001 | 1.07 | 79.5 |
| B cloud-large-2 | Up | 73.65 | 2.092 | 17.97 | 35.93 | 21.53 | 10.6 | 95 | 2.093 | 0.006 | 81.1 |
| B cloud-large-2 | Down | 122.45 | 1.258 | 10.81 | 21.61 | 11.12 | 5.22 | 94.1 | 0 | 1.269 | 97.3 |
| B direct-large-2 | Up | 80.37 | 1.917 | 16.46 | 32.93 | 28.64 | 1.46 | 2742 | 1.917 | 0.013 | 41.9 |
| B direct-large-2 | Down | 119.96 | 1.284 | 11.03 | 22.06 | 11.12 | 1.56 | 951 | 0 | 1.297 | 98.5 |
| B auto-large-1 | Up | 65.25 | 2.361 | 20.28 | 40.56 | 21.96 | 1.71 | 24675.7 | 2.361 | 0.002 | 93.1 |
| B auto-large-1 | Down | 119.97 | 1.284 | 11.03 | 22.06 | 11.1 | 1.61 | 954.3 | 0 | 1.297 | 99.3 |
| B report-large | Up | 64.65 | 2.383 | 20.47 | 40.94 | 22.19 | 2.91 | 24706.4 | 2.383 | 0.003 | 93.9 |
| B report-large | Down | 119.97 | 1.284 | 11.03 | 22.06 | 11.1 | 1.6 | 933.5 | 0 | 1.297 | 99.1 |
| B before-large | Up | 298.18 | 0.517 | 4.44 | 8.88 | 4.63 | 0.27 | 333.7 | 0.517 | 0.013 | 8 |
| B before-large | Down | 120.11 | 1.283 | 11.02 | 22.03 | 11.1 | 1.54 | 1125.9 | 0 | 1.296 | 98.7 |
| B http-large-2 | Up | 66.05 | 2.332 | 20.03 | 40.07 | 22.27 | 1.65 | 24766.1 | 2.332 | 0.003 | 91.9 |
| B http-large-2 | Down | 119.66 | 1.287 | 11.06 | 22.12 | 11.12 | 1.61 | 945.6 | 0 | 1.3 | 99.5 |
| B cloud-full | Up | 80.44 | 1.926 | 16.54 | 33.08 | 19.78 | 10.12 | 107.1 | 1.926 | 0 | 76.3 |
| B cloud-full | Down | 122.34 | 1.266 | 10.88 | 21.75 | 11.3 | 5.58 | 107 | 0 | 1.266 | 96.6 |
| B auto-large-2 | Up | 64.05 | 2.405 | 20.66 | 41.32 | 22.73 | 1.77 | 24697.4 | 2.405 | 0 | 94.8 |
| B auto-large-2 | Down | 118.77 | 1.297 | 11.14 | 22.28 | 11.21 | 1.63 | 939.6 | 0 | 1.298 | 99.2 |
| B auto-large-3 | Up | 64.54 | 2.387 | 20.5 | 41 | 22.13 | 1.75 | 24783.1 | 2.387 | 0 | 94 |
| B auto-large-3 | Down | 118.77 | 1.297 | 11.14 | 22.28 | 11.2 | 1.63 | 948.6 | 0 | 1.298 | 99.2 |
| C warm-http | Up | 3.66 | 1.083 | 9.3 | 9.3 | 57.8 | 0.84 | 4090.3 | 1.083 | 0.004 | 21.4 |
| C warm-http | Down | 2.78 | 1.424 | 12.24 | 12.24 | 21.23 | 2.67 | 1461.6 | 0.001 | 1.428 | 70.8 |
| C warm-cloud | Up | 9.12 | 0.435 | 3.73 | 3.73 | 13.92 | 2.04 | 95 | 0.435 | 0.004 | 7.8 |
| C warm-cloud | Down | 5.6 | 0.708 | 6.09 | 6.09 | 20.63 | 4.4 | 93.8 | 0 | 0.712 | 33.9 |
| C http-large-1 | Up | 34.34 | 4.486 | 38.53 | 38.53 | 50.28 | 4.02 | 49382.3 | 4.486 | 0.001 | 88.3 |
| C http-large-1 | Down | 74.49 | 2.068 | 17.76 | 17.76 | 17.98 | 2.61 | 1729.2 | 0 | 2.073 | 98.3 |
| C auto-large-1 | Up | 34.26 | 4.497 | 38.63 | 38.63 | 52.28 | 4.07 | 49385.3 | 4.497 | 0.002 | 88.5 |
| C auto-large-1 | Down | 68.5 | 2.249 | 19.32 | 19.32 | 19.56 | 2.88 | 1769.7 | 0 | 2.254 | 98.5 |
| C cloud-large-1 | Up | 52.2 | 2.951 | 25.35 | 25.35 | 40.11 | 16.06 | 94.7 | 2.951 | 0.003 | 56.2 |
| C cloud-large-1 | Down | 62.88 | 2.45 | 21.04 | 21.04 | 24.89 | 10.4 | 93.8 | 0 | 2.454 | 94.1 |
| C cloud-full | Up | 45.19 | 3.428 | 29.44 | 29.44 | 45.55 | 19.81 | 103.8 | 3.428 | 0.003 | 67.5 |
| C cloud-full | Down | 67.31 | 2.301 | 19.77 | 19.77 | 23.7 | 10.32 | 106.4 | 0 | 2.305 | 88.4 |
| C http-full | Up | 35.64 | 4.346 | 37.33 | 37.33 | 50.49 | 4.58 | 49376.4 | 4.347 | 0.002 | 87 |
| C http-full | Down | 66.8 | 2.319 | 19.92 | 19.92 | 20.32 | 3.07 | 1944 | 0 | 2.339 | 97.7 |
| C cloud-large-2 | Up | 47.37 | 3.252 | 27.93 | 27.93 | 36.3 | 17.68 | 94.4 | 3.252 | 0.003 | 62.5 |
| C cloud-large-2 | Down | 62.95 | 2.447 | 21.02 | 21.02 | 24.88 | 10.33 | 93.8 | 0 | 2.451 | 92.5 |
| C auto-large-2 | Up | 34.65 | 4.446 | 38.19 | 38.19 | 47.49 | 3.94 | 49278.7 | 4.446 | 0.001 | 87.5 |
| C auto-large-2 | Down | 65.8 | 2.341 | 20.11 | 20.11 | 20.44 | 3 | 1734.9 | 0 | 2.346 | 98.6 |
| C http-large-2 | Up | 34.34 | 4.485 | 38.53 | 38.53 | 48.61 | 4.02 | 49306.9 | 4.485 | 0.002 | 88.4 |
| C http-large-2 | Down | 65.61 | 2.348 | 20.17 | 20.17 | 20.4 | 3.01 | 1709.2 | 0 | 2.353 | 98.2 |
| B auto-large median | Down | 118.77 | 1.297 | 11.14 | 22.28 | 11.2 | 1.63 | 948.6 | 0 | 1.298 | 99.2 |
| B auto-large median | Up | 64.54 | 2.387 | 20.5 | 41 | 22.13 | 1.75 | 24697.4 | 2.387 | 0 | 94 |
| C auto-large median | Down | 67.15 | 2.295 | 19.71 | 19.71 | 20 | 2.94 | 1752.3 | 0 | 2.3 | 98.5 |
| C auto-large median | Up | 34.45 | 4.471 | 38.41 | 38.41 | 49.88 | 4 | 49332 | 4.471 | 0.002 | 88 |
| C cloud-large median | Down | 62.91 | 2.448 | 21.03 | 21.03 | 24.89 | 10.36 | 93.8 | 0 | 2.452 | 93.3 |
| C cloud-large median | Up | 49.79 | 3.101 | 26.64 | 26.64 | 38.21 | 16.87 | 94.6 | 3.101 | 0.003 | 59.3 |
| C http-large median | Down | 70.05 | 2.208 | 18.97 | 18.97 | 19.19 | 2.81 | 1719.2 | 0 | 2.213 | 98.2 |
| C http-large median | Up | 34.34 | 4.485 | 38.53 | 38.53 | 49.44 | 4.02 | 49344.6 | 4.485 | 0.001 | 88.3 |

### Network, retries and route evidence

Each blob-beam row carried 100% of its data bytes on the named route and
zero on the other two. All rows with a blob-beam transfer report had zero
reported retries, retry events, 503 events and duplicate payload bytes.
Every ALTS row used the IPv4 backend class `34.126.0.0/18`, record protocol
`ALTSRP_GCM_AES128_REKEY`, active discovery and route lookup, and eight ALTS
connections. Bound calls include control traffic. The gcloud logs contained
no retry lines. Its internal route, retry volume and RPC counts are unknown.

RX and TX are interface GiB. TCP GiB is the sampled direction on newly
observed established connections across all ports. Sampling can include
other traffic or miss short connections. Idle counts 100 ms samples with
no observed TCP byte growth. Sockets counts distinct observed TCP connections.
P10 is the 10th percentile during the steady interval. It counts in-flight
data requests for blob-beam uploads and active TCP connections for downloads
and gcloud. Multiple HTTP/2 streams can share a socket. These measurements
do not give a count of active HTTP/2 streams on downloads.

| Host and run | Way | Route or tool | RX | TX | TCP GiB | Idle | Sockets | P10 | Data calls | Bound calls |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A warm-http | Up | Http | 0.038 | 3.976 | 3.972 | 12 | 60 | 13 | 64 | 0 |
| A warm-http | Down | Http | 4.202 | 0.015 | 3.98 | 8 | 97 | 2 | 254 | 0 |
| A warm-cloud † | Up | gcloud | 0.025 | 3.979 | 3.972 | 37 | 35 | 8 | — | — |
| A grpc-tls-single | Up | GrpcTls | 0.027 | 3.988 | 3.98 | 27 | 11 | 1 | 508 | 0 |
| A grpc-tls-single | Down | GrpcTls | 4.204 | 0.022 | 3.982 | 9 | 10 | 8 | 254 | 0 |
| A grpc-tls-shards | Up | GrpcTls | 0.056 | 3.989 | 3.98 | 4 | 11 | 3 | 508 | 0 |
| A grpc-tls-shards | Down | GrpcTls | 4.205 | 0.022 | 3.982 | 10 | 10 | 8 | 254 | 0 |
| A grpc-direct-single | Up | DirectPathAlts | 0.007 | 3.975 | 3.969 | 8 | 14 | 1 | 508 | 509 |
| A grpc-direct-single | Down | DirectPathAlts | 4.164 | 0.007 | 3.975 | 7 | 13 | 4 | 254 | 256 |
| A grpc-direct-shards | Up | DirectPathAlts | 0.007 | 3.975 | 3.969 | 3 | 12 | 2 | 508 | 543 |
| A grpc-direct-shards | Down | DirectPathAlts | 4.163 | 0.007 | 3.975 | 7 | 13 | 3 | 254 | 256 |
| A http-large-1 | Up | Http | 1.322 | 154.425 | 154.257 | 201 | 100 | 43 | 2474 | 0 |
| A http-large-1 | Down | Http | 163.028 | 0.265 | 154.439 | 10 | 111 | 68 | 10631 | 0 |
| A direct-large-1 † | Up | DirectPathAlts | 0.156 | 154.343 | 154.128 | 11 | 14 | 95 | 19727 | 20367 |
| A tls-large-1 | Up | GrpcTls | 0.762 | 154.883 | 154.555 | 12 | 11 | 95 | 19727 | 0 |
| A tls-large-1 | Down | GrpcTls | 163.287 | 0.925 | 154.634 | 7 | 14 | 8 | 10631 | 0 |
| A cloud-large-1 † | Up | gcloud | 0.844 | 154.524 | 154.252 | 49 | 133 | 3 | — | — |
| B warm-http | Up | Http | 0.015 | 3.978 | 3.972 | 43 | 52 | 7 | 64 | 0 |
| B warm-http | Down | Http | 4.204 | 0.011 | 3.98 | 8 | 97 | 23 | 254 | 0 |
| B warm-cloud | Up | gcloud | 0.012 | 3.978 | 3.972 | 29 | 36 | 10 | — | — |
| B warm-cloud | Down | gcloud | 4.198 | 0.006 | 3.978 | 17 | 18 | 15 | — | — |
| B warm-direct | Up | DirectPathAlts | 0.009 | 3.975 | 3.969 | 2 | 12 | 2 | 508 | 543 |
| B warm-direct | Down | DirectPathAlts | 4.163 | 0.007 | 3.975 | 6 | 12 | 5 | 254 | 256 |
| B cloud-large-2 | Up | gcloud | 0.564 | 154.521 | 154.252 | 37 | 132 | 5 | — | — |
| B cloud-large-2 | Down | gcloud | 163.018 | 0.388 | 154.455 | 17 | 71 | 42 | — | — |
| B direct-large-2 | Up | DirectPathAlts | 0.165 | 154.344 | 154.128 | 11 | 14 | 95 | 19727 | 20367 |
| B direct-large-2 | Down | DirectPathAlts | 161.612 | 0.213 | 154.366 | 6 | 15 | 8 | 10631 | 10652 |
| B auto-large-1 | Up | Http | 1.287 | 154.429 | 154.257 | 256 | 104 | 71 | 2474 | 0 |
| B auto-large-1 | Down | Http | 163.024 | 0.275 | 154.467 | 9 | 101 | 68 | 10631 | 0 |
| B report-large | Up | Http | 1.131 | 154.433 | 154.257 | 245 | 101 | 76 | 2474 | 0 |
| B report-large | Down | Http | 163.029 | 0.274 | 154.47 | 9 | 101 | 66 | 10631 | 0 |
| B before-large | Up | DirectPathAlts | 0.165 | 154.363 | 154.128 | 2 | 21 | 4 | 19727 | 19747 |
| B before-large | Down | DirectPathAlts | 161.612 | 0.191 | 154.367 | 8 | 15 | 8 | 10631 | 10652 |
| B http-large-2 | Up | Http | 1.202 | 154.429 | 154.257 | 177 | 98 | 76 | 2474 | 0 |
| B http-large-2 | Down | Http | 163.026 | 0.273 | 154.462 | 9 | 112 | 68 | 10631 | 0 |
| B cloud-full | Up | gcloud | 0.561 | 155.391 | 155.123 | 75 | 132 | 10 | — | — |
| B cloud-full | Down | gcloud | 163.931 | 0.231 | 155.331 | 19 | 70 | 44 | — | — |
| B auto-large-2 | Up | Http | 1.359 | 154.442 | 154.257 | 221 | 110 | 43 | 2474 | 0 |
| B auto-large-2 | Down | Http | 163.03 | 0.269 | 154.462 | 10 | 109 | 69 | 10631 | 0 |
| B auto-large-3 | Up | Http | 1.14 | 154.435 | 154.256 | 235 | 102 | 45 | 2474 | 0 |
| B auto-large-3 | Down | Http | 163.021 | 0.272 | 154.463 | 9 | 108 | 68 | 10631 | 0 |
| C warm-http | Up | Http | 0.02 | 3.979 | 3.972 | 8 | 65 | 8 | 64 | 0 |
| C warm-http | Down | Http | 4.201 | 0.019 | 3.981 | 5 | 193 | 0 | 254 | 0 |
| C warm-cloud | Up | gcloud | 0.009 | 3.979 | 3.972 | 38 | 36 | 8 | — | — |
| C warm-cloud | Down | gcloud | 4.197 | 0.005 | 3.972 | 17 | 18 | 16 | — | — |
| C http-large-1 | Up | Http | 1.02 | 154.444 | 154.257 | 144 | 197 | 130 | 2474 | 0 |
| C http-large-1 | Down | Http | 163.048 | 0.269 | 154.474 | 11 | 196 | 118 | 11016 | 0 |
| C auto-large-1 | Up | Http | 1.176 | 154.429 | 154.257 | 161 | 202 | 46 | 2474 | 0 |
| C auto-large-1 | Down | Http | 163.027 | 0.276 | 154.475 | 11 | 195 | 122 | 11016 | 0 |
| C cloud-large-1 | Up | gcloud | 0.759 | 154.507 | 154.252 | 38 | 133 | 24 | — | — |
| C cloud-large-1 | Down | gcloud | 163 | 0.239 | 154.464 | 16 | 67 | 41 | — | — |
| C cloud-full | Up | gcloud | 0.91 | 155.381 | 155.123 | 16 | 132 | 25 | — | — |
| C cloud-full | Down | gcloud | 163.918 | 0.258 | 155.334 | 19 | 68 | 40 | — | — |
| C http-full | Up | Http | 1.283 | 155.333 | 155.119 | 141 | 194 | 136 | 11671 | 0 |
| C http-full | Down | Http | 163.952 | 0.295 | 155.344 | 11 | 207 | 124 | 20319 | 0 |
| C cloud-large-2 | Up | gcloud | 0.639 | 154.513 | 154.252 | 46 | 131 | 2 | — | — |
| C cloud-large-2 | Down | gcloud | 163 | 0.235 | 154.442 | 18 | 69 | 40 | — | — |
| C auto-large-2 | Up | Http | 1.207 | 154.437 | 154.257 | 134 | 194 | 138 | 2474 | 0 |
| C auto-large-2 | Down | Http | 163.038 | 0.266 | 154.473 | 10 | 197 | 130 | 11016 | 0 |
| C http-large-2 | Up | Http | 1.255 | 154.432 | 154.257 | 144 | 194 | 58 | 2474 | 0 |
| C http-large-2 | Down | Http | 163.04 | 0.27 | 154.474 | 10 | 197 | 125 | 11016 | 0 |
| B auto-large median | Down | Http | 163.024 | 0.272 | 154.463 | 9 | 108 | 68 | 10631 | 0 |
| B auto-large median | Up | Http | 1.287 | 154.435 | 154.257 | 235 | 104 | 45 | 2474 | 0 |
| C auto-large median | Down | Http | 163.033 | 0.271 | 154.474 | 10.5 | 196 | 126 | 11016 | 0 |
| C auto-large median | Up | Http | 1.191 | 154.433 | 154.257 | 147.5 | 198 | 92 | 2474 | 0 |
| C cloud-large median | Down | gcloud | 163 | 0.237 | 154.453 | 17 | 68 | 40.5 | — | — |
| C cloud-large median | Up | gcloud | 0.699 | 154.51 | 154.252 | 42 | 132 | 13 | — | — |
| C http-large median | Down | Http | 163.044 | 0.27 | 154.474 | 10.5 | 196.5 | 121.5 | 11016 | 0 |
| C http-large median | Up | Http | 1.137 | 154.438 | 154.257 | 144 | 195.5 | 94 | 2474 | 0 |

## Post-0.6.0 optimization run (Host D, 100 Gbps `tmpfs` and 8× local SSDs)

Host D ran on December 12, 2026 in `us-central1-a` on a fresh
`c4n-standard-48-lssd` (48 vCPUs Intel Xeon Platinum 8581C at 2.30 GHz, 176 GiB
RAM, eight 375 GiB local NVMe SSDs in RAID 0 `chunk=256K` with ext4, gVNIC
48 RX/48 TX queues, MTU 1460, Debian 13 `6.12.121+deb13-cloud-amd64`, Google
Cloud SDK 594.0.1) comparing `v0.6.0` (`685cdae`) against the optimized build
(`3cb9870`, scaling gRPC/DirectPath pools to 32 channels × 8 streams, setting
16 MiB / 64 MiB HTTP/2 windows and direct `BytesMut` reads on ALTS, streaming
each gRPC shard over one `BidiWriteObject` RPC with parallel cleanup, bounding
GCS XML multipart buffers to `connections + ceil(connections / 4)`, and
retrying precondition-safe ambiguous single PUTs). All 30/30 timed runs passed
full verification with 0 errors, 0 retries, 0 HTTP 503s, and 0 unsettled
objects.

### `tmpfs` (RAM) 100 Gbps network ceiling (53.92 GiB, 0 disk I/O)

Input was generated directly into a 140 GiB `tmpfs` mount (`--seed 1 --scale
0.35 --small-files 0 --split-bytes 24GiB`: 16 files / 16 objects,
57,891,112,080 bytes, manifest SHA256
`4548fabc3beff02db84470f50fb02b1ef3bb62d65fae34e802fd476f20210497`).

| Run | Way | Client / config | Sec | GiB/s | Gbps | 10–90% Gbps | CPU cores (u/s s) | RSS MiB | Sock | P10 | Calls | Route / ALTS |
|---|---|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---|
| D ram-base-http | Up | v0.6.0 HTTP (`c192`, 24G) | 7.43 | 7.261 | 62.37 | 93.66 | 12.11 (29.3 / 60.5) | 24,673.1 | 224 | 184 | 869 | Http |
| D ram-opt-http | Up | **opt HTTP (`c192`, 48G)** | **6.59** | **8.186** | **70.32** | **97.43** | 12.44 (28.4 / 53.5) | **15,997.8** | 198 | 179 | 869 | Http (13 VIPs) |
| D ram-opt-direct | Up | opt DirectPath (`c192`) | 19.49 | 2.766 | 23.76 | 74.51 | 9.94 (78.1 / 115.8) | 4,963.1 | 81 | 20 | 232 | `34.126.0.0/18`, ALTS, 69 dials, 526 bnd |
| D ram-opt-tls | Up | opt gRPC TLS (`c192`) | 9.59 | 5.623 | 48.30 | 83.10 | 21.14 (85.3 / 117.4) | 4,371.6 | 34 | 18 | 232 | GrpcTls (`DISABLE_DIRECT_PATH`) |
| D ram-gcloud | Up | stock `gcloud storage` | 29.05 | 1.856 | 15.94 | 62.50 | 10.48 (240.7 / 63.7) | 94.5 | 131 | 39 | — | gcloud |
| D ram-opt-direct-c256 | Up | opt DirectPath (`c256`) | 17.48 | 3.084 | 26.49 | 65.93 | 10.35 (75.2 / 105.7) | 4,465.8 | 37 | 15 | 232 | `34.126.0.0/18`, ALTS, 32 dials, 526 bnd |
| D ram-base-http | Down | v0.6.0 HTTP (`c192`, `k16`) | 16.97 | 3.177 | 27.29 | 31.53 | 30.11 (29.1 / 481.9) | 1,789.1 | 207 | 136 | 4,718 | Http |
| D ram-opt-http | Down | opt HTTP (`c192`, `k16`) | 17.17 | 3.140 | 26.97 | 30.71 | 29.99 (29.7 / 485.3) | 1,814.4 | 197 | 141 | 4,718 | Http |
| D ram-opt-direct | Down | opt DirectPath (`c192`, `k16`) | 16.56 | 3.256 | 27.97 | 33.27 | 31.99 (46.4 / 483.3) | 5,479.6 | 73 | 21 | 4,718 | `34.126.0.0/18`, ALTS, 64 dials, 4,735 bnd |
| D ram-opt-tls | Down | opt gRPC TLS (`c192`, `k16`) | 18.75 | 2.875 | 24.70 | 27.71 | 35.90 (63.2 / 610.0) | 5,938.5 | 35 | 13 | 4,718 | GrpcTls |
| D ram-gcloud | Down | stock `gcloud storage` | 13.99 | **3.854** | 33.11 | 53.44 | 10.17 (45.7 / 96.6) | 94.1 | 66 | 17 | — | gcloud |
| D ram-opt-direct-c256 | Down | opt DirectPath (`c256`, `k64`) | 19.13 | 2.818 | 24.21 | 24.03 | 23.81 (45.2 / 410.4) | 10,167.6 | 37 | 19 | 3,218 | `34.126.0.0/18`, ALTS, 32 dials, 3,235 bnd |
| D ram-opt-http-c256 | Down | opt HTTP (`c256`, `k64`) | 19.30 | 2.794 | 24.00 | 23.98 | 21.51 (29.4 / 385.7) | 3,910.5 | 259 | 163 | 3,218 | Http |

Optimized HTTP upload saturated the 100 Gbps NIC (`97.43 Gbps` 10–90% steady)
while holding peak RSS at 16.0 GiB even with `--memory 48GiB`. On Host D `tmpfs`
downloads (before the buffered-write optimization below), Linux lacks `O_DIRECT`
on `tmpfs`, so 192–256 concurrent `pwrite` workers contending on a shared large
file's exclusive per-inode `i_rwsem` lock burned `482–610 s` of kernel `sys`
time while stock `gcloud` (`96.6 s` `sys`) bounded per-file slices and shared
connections across files. On local NVMe SSDs below, `O_DIRECT` eliminates that
lock contention completely.

#### Follow-up: buffered `tmpfs` downloads (Host E, same 53.92 GiB `tmpfs` manifest)

Host E ran on December 12, 2026 on a fresh `c4n-standard-48-lssd` in
`us-central1-a` (same OS, kernel, NIC, and `tmpfs` manifest SHA256
`4548fabc3beff02db84470f50fb02b1ef3bb62d65fae34e802fd476f20210497`) comparing
the Host D build (`3cb9870`) against the buffered-writer + fair-lane build
(`44734f1`: per-file self-draining blocking `BufferedQueue`, 512 KiB buffered
write cap, 8 MiB per-file write-ahead budget, inline hardware CRC32C when no
BLAKE3 is computed, and work-conserving max-min fair connection sharing via
`LaneShare`). All 13/13 runs passed full verification with 0 errors, 0 retries,
and 0 HTTP 503s; the shared seed upload hit `8.186 GiB/s` (`99.70 Gbps` 10–90%
steady).

| Run | Client / config | Sec | GiB/s | Gbps | 10–90% Gbps | CPU cores (u/s s) | RSS MiB | Sock | P10 | Calls | Route / ALTS |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---|
| E ram-before-http | `3cb9870` HTTP (`c192`, `k16`, `w2`) | 15.47 | 3.486 | 29.94 | 35.34 | 29.32 (30.1 / 423.5) | 1,768 | 195 | 134 | 4,718 | Http |
| E ram-after-http-w2 | `44734f1` HTTP (`c192`, `k16`, `w2`→512K) | 10.53 | **5.120** | 43.98 | 51.74 | 12.05 (55.3 / 71.6) | 821 | 213 | 140 | 4,718 | Http |
| E ram-after-http-w256k | `44734f1` HTTP (`c192`, `k16`, `w256k`) | 10.13 | **5.322** | 45.71 | 52.77 | 13.07 (54.8 / 77.6) | **780** | 330 | 172 | 4,718 | Http |
| E ram-after-http-c256 | `44734f1` HTTP (`c256`, `k32`, `w4`→512K) | 10.93 | 4.931 | 42.36 | 48.30 | 11.98 (48.8 / 82.2) | 1,192 | 392 | 227 | 3,531 | Http |
| **E ram-after-direct-w2** | **`44734f1` DirectPath (`c192`, `k16`, `w2`→512K)** | **9.90** | **5.445** | **46.77** | **55.49** | **11.17** (54.1 / **56.5**) | 4,718 | 37 | 31 | 4,718 | `34.126.0.0/18`, ALTS |
| E ram-after-direct-w256k | `44734f1` DirectPath (`c192`, `k16`, `w256k`) | 9.93 | **5.431** | 46.65 | 54.77 | 12.26 (62.1 / 59.6) | 5,214 | 39 | 31 | 4,718 | `34.126.0.0/18`, ALTS |
| **E ram-after-repeat** | **`44734f1` DirectPath (`c192`, `k16`, `w2` repeat)** | **10.03** | **5.378** | **46.19** | **54.34** | **11.19** (54.7 / **57.5**) | 5,107 | 37 | 31 | 4,718 | `34.126.0.0/18`, ALTS |
| E ram-gcloud | stock `gcloud storage` (same VM) | 11.00 | 4.903 | 42.12 | 62.29 | 16.39 (47.8 / 132.4) | 94 | 66 | 19 | — | gcloud |

Every `44734f1` configuration beat same-VM `gcloud` (`4.903 GiB/s`): DirectPath
ALTS led at **5.445 GiB/s** (**+11.1%** over `gcloud`, **+56.2%** over
`3cb9870`, cutting kernel `sys` time 7.5× from `423.5 s` to `56.5 s`), and HTTP
reached **5.322 GiB/s** (`w256k`, **+8.5%** over `gcloud`, `780 MiB` RSS) and
**5.120 GiB/s** at the default `2 MiB` flag (**+4.4%** over `gcloud`, `821 MiB`
RSS). Note that the `5.075 GiB/s` direct-read `fio` probe above was measured on
Host C, not Host D.

#### Follow-up: `WriteMode::Mmap`, full-object `BytesSink` loading, and counting sink (Hosts F and G, same 53.92 GiB manifest)

Hosts F and G ran on December 12, 2026 on fresh `c4n-standard-48-lssd` VMs in
`us-central1-a` (same Debian 13 OS, kernel, 100 Gbps gVNIC, and 53.92 GiB
16-object `tmpfs` manifest SHA256
`4548fabc3beff02db84470f50fb02b1ef3bb62d65fae34e802fd476f20210497`). Every run
passed full verification with 0 errors, 0 retries, and 0 HTTP 503s. File
downloads (`buffered`, `mmap`, `gcloud`) ran `sync -f` inside the timer and
verified every written file's BLAKE3 afterward; `blob-beam get --write-mode mmap
--json` on `/mnt/ram` confirmed `"write_mode": "mmap"`. Full-object `BytesSink`
runs (`--sink bytes --blake3`) assembled each complete object into a `BytesSink`,
called `sink.take()`, and hashed the assembled `Bytes` with BLAKE3 against the
manifest inside the timer; `--retain-bytes` held all 16 assembled `Bytes`
objects (`53.92 GiB`) live in memory simultaneously until every object finished
and verified. Counting-sink runs (`--sink memory --blake3`) are kept separate:
they stream and BLAKE3-verify every byte without assembling or retaining objects.

**Host F (`e5e6308`, 16/16 verified — `tmpfs` `mmap` sweep & counting sink, seed upload `7.945 GiB/s`):**

| Run | Mode / transport | Sec | GiB/s | Gbps | 10–90% Gbps | CPU cores (u/s s) | RSS MiB | Sock | P10 | Calls |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|---:|
| F ram-buffered-direct-c192 | `tmpfs` buffered DirectPath (`c192`, `k16`) | 10.09 | 5.344 | 45.90 | 54.38 | 10.15 (50.0 / 52.4) | 4,217 | 37 | 29 | 4,718 |
| **F ram-mmap-http-c192** | **`tmpfs` `mmap` HTTP (`c192`, `k16`)** | **6.34** | **8.500** | **73.02** | **92.30** | 33.75 (71.2 / 142.9) | 44,250 | 224 | 150 | 4,718 |
| **F ram-mmap-repeat-best** | **`tmpfs` `mmap` HTTP (`c192`, `k16` repeat)** | **6.33** | **8.519** | **73.18** | **89.88** | 35.91 (66.3 / 161.0) | 40,239 | 315 | 171 | 4,718 |
| F ram-mmap-direct-c192 | `tmpfs` `mmap` DirectPath (`c192`, `k16`) | 6.55 | 8.226 | 70.66 | 87.74 | 34.03 (74.5 / 148.5) | 45,047 | 37 | 32 | 4,718 |
| F ram-mmap-direct-c256 | `tmpfs` `mmap` DirectPath (`c256`, `k32`) | 7.14 | 7.548 | 64.84 | 85.95 | 30.28 (71.2 / 145.0) | 47,796 | 36 | 32 | 3,531 |
| F ram-mmap-http-c256 | `tmpfs` `mmap` HTTP (`c256`, `k32`) | 7.73 | 6.974 | 59.91 | 86.67 | 30.06 (67.2 / 165.2) | 44,734 | 342 | 222 | 3,531 |
| F ram-gcloud-down | stock `gcloud storage` (`tmpfs`, same VM) | 13.58 | 3.971 | 34.11 | 58.70 | 14.65 (46.8 / 152.1) | 94 | 67 | 12 | — |
| **F ram-mem-http-c192** | **counting `--sink memory --blake3` HTTP (`c192`, `k16`)** | **5.13** | **10.509** | **90.27** | **100.31** | 33.49 (106.1 / 65.7) | **432** | 200 | 164 | 4,718 |
| **F ram-mem-repeat-best** | **counting `--sink memory --blake3` HTTP (repeat)** | **5.13** | **10.506** | **90.25** | **100.97** | 33.62 (106.6 / 66.0) | **433** | 198 | 166 | 4,718 |
| F ram-mem-direct-c192 | counting `--sink memory --blake3` DirectPath (`c192`, `k16`) | 5.63 | 9.584 | 82.32 | 97.81 | **13.95** (50.6 / 27.9) | 914 | 36 | 32 | 4,718 |
| F ram-mem-direct-c256 | counting `--sink memory --blake3` DirectPath (`c256`, `k32`) | 5.73 | 9.415 | 80.87 | 98.37 | **13.82** (51.3 / 27.8) | 1,050 | 37 | 32 | 3,531 |

**Host G (`e319145`, 18/18 verified — same-VM comparison of full-object `BytesSink` loading vs counting sink vs `tmpfs` `buffered`/`mmap` vs `gcloud`, seed upload `8.313 GiB/s` / `100.00 Gbps` 10–90%):**

Note on Host G (`e319145`) instrumentation boundaries: Peak OS RSS is measured
independently by GNU `/usr/bin/time`. In `e319145`, the driver's own
in-flight byte counter and per-object duration timer started at task launch
(before `BytesSink::prepare`, so they include probe/connection setup and count
all 16 concurrent object tasks launched under `file_concurrency = 32`), the
50th-percentile column (`p50`) reported the lower-middle sample for the even
16-object count, and `verify_secs` wrapped `tokio::task::spawn_blocking` (so it
includes blocking pool scheduling wait). Subsequent commits narrowed `s3-bench`
to track live bytes and residence from `prepare()` through release, average the
two middle values for even medians, and time BLAKE3 inside the blocking closure;
end-to-end throughput, retained bytes, and OS RSS are unaffected.

| Run | Category | Mode / transport (`c192`, `k16`) | Sec | GiB/s | Gbps | 10–90% Gbps | CPU cores (u/s s) | Peak OS RSS | Peak in-flight / retained | Task-to-drop p50 / max |
|---|---|---|---:|---:|---:|---:|---|---:|---:|---:|
| G ram-buffered-http-c192 | `tmpfs` file | buffered HTTP (`w512K`) | 10.43 | 5.169 | 44.40 | 50.72 | 11.87 (49.7 / 74.2) | 826 MiB | file (`tmpfs`) | — |
| G ram-buffered-direct-c192 | `tmpfs` file | buffered DirectPath (`w512K`) | 10.00 | 5.391 | 46.31 | 54.88 | 10.72 (52.8 / 54.4) | 4,248 MiB | file (`tmpfs`) | — |
| **G ram-mmap-http-c192** | **`tmpfs` file** | **`mmap` HTTP** | **6.34** | **8.499** | **73.01** | **89.35** | 36.13 (65.8 / 163.4) | 44,683 MiB | file (`tmpfs`) | — |
| G ram-mmap-direct-c192 | `tmpfs` file | `mmap` DirectPath | 6.74 | 7.999 | 68.71 | 85.99 | 33.46 (71.7 / 153.9) | 45,996 MiB | file (`tmpfs`) | — |
| G ram-gcloud-down | `tmpfs` file | stock `gcloud storage` (same VM) | 9.57 | 5.636 | 48.41 | 61.30 | 21.70 (46.6 / 161.0) | 94 MiB | file (`tmpfs`) | — |
| **G ram-bytes-perobj-http-c192** | **full-object RAM** | **`BytesSink` per-object + BLAKE3, HTTP** | **5.53** | **9.742** | **83.69** | **96.98** | 38.48 (91.3 / 121.6) | **44,745 MiB** | 53.92 / 0 GiB | **2.12 s / 5.47 s** |
| **G ram-bytes-perobj-repeat** | **full-object RAM** | **`BytesSink` per-object + BLAKE3, HTTP (repeat)** | **5.64** | **9.560** | **82.12** | **96.42** | 37.11 (92.6 / 116.7) | **44,677 MiB** | 53.92 / 0 GiB | **1.95 s / 5.51 s** |
| G ram-bytes-perobj-direct-c192 | full-object RAM | `BytesSink` per-object + BLAKE3, DirectPath | 6.37 | 8.462 | 72.69 | 88.74 | 35.13 (115.3 / 108.5) | 48,386 MiB | 53.92 / 0 GiB | 1.60 s / 6.12 s |
| **G ram-bytes-retain-direct-c192** | **full-object RAM (all held)** | **`BytesSink` `--retain-bytes` + BLAKE3, DirectPath** | **6.35** | **8.495** | **72.97** | **87.07** | 35.86 (115.8 / 111.8) | **56,015 MiB** | **53.92 / 53.92 GiB** | **5.93 s / 6.04 s** |
| **G ram-bytes-retain-repeat** | **full-object RAM (all held)** | **`BytesSink` `--retain-bytes` + BLAKE3, DirectPath (repeat)** | **6.05** | **8.905** | **76.49** | **88.42** | 37.23 (113.7 / 111.7) | **55,973 MiB** | **53.92 / 53.92 GiB** | **5.72 s / 5.85 s** |
| G ram-bytes-retain-http-c192 | full-object RAM (all held) | `BytesSink` `--retain-bytes` + BLAKE3, HTTP | 7.73 | 6.972 | 59.89 | 97.69 | 27.57 (91.9 / 121.3) | 55,508 MiB | 53.92 / 53.92 GiB | 7.46 s / 7.59 s |
| **G ram-counting-http-c192** | **counting sink (no retention)** | **`--sink memory --blake3`, HTTP** | **5.04** | **10.705** | **91.95** | **100.59** | 34.07 (105.5 / 66.1) | **451 MiB** | 0 / 0 GiB | — |
| G ram-counting-direct-c192 | counting sink (no retention) | `--sink memory --blake3`, DirectPath | 5.83 | 9.254 | 79.49 | 98.10 | **13.37** (49.9 / 28.0) | 861 MiB | 0 / 0 GiB | — |

Key observations across Hosts F and G:
- **`WriteMode::Mmap` on `tmpfs` (`8.50–8.52 GiB/s` HTTP, `8.00–8.23 GiB/s` DirectPath)** bypasses per-inode `pwrite` lock contention and beats buffered `tmpfs` (`5.17–5.39 GiB/s`) by **+58%** and same-VM `gcloud` by **1.51×** (Host G `5.64 GiB/s`) to **2.15×** (Host F `3.97 GiB/s`).
- **Full-object `BytesSink` loading** proves real application-memory performance with full BLAKE3 verification of the assembled `Bytes` buffers (`verify_secs` summed `2.08–4.08 s` across tasks including blocking-pool wait):
  - **Per-object (`take()` + verify + drop):** **9.74 GiB/s** (repeat **9.56 GiB/s**, `83.7 Gbps` end-to-end) over HTTP, with **43.7 GiB** peak OS RSS and **1.95–2.12 s** `p50` (**5.47–5.51 s** max) task-to-drop duration (all 16 objects ran concurrently under `file_concurrency = 32`, while earlier objects released physical pages before the largest object finished faulting).
  - **Retain-all (`--retain-bytes`, all 53.92 GiB held simultaneously):** **8.49–8.91 GiB/s** (`73.0–76.5 Gbps` end-to-end) over DirectPath ALTS at **54.7 GiB** peak OS RSS (`53.92 GiB` retained until all 16 objects verified, **5.72–5.93 s** `p50` / **5.85–6.04 s** max task-to-drop duration), versus **6.97 GiB/s** over HTTP. On the counting runs DirectPath ALTS also used lower total process CPU (`13.4` vs `34.1` cores, including hashing); the exact cause of the retain-all throughput difference was not profiled.
- **Counting sink (`--sink memory --blake3`)** measures the streaming/hashing network ceiling without object allocation or retention: **10.70 GiB/s** (`92.0 Gbps` end-to-end, `100.6 Gbps` 10–90% steady) at `451 MiB` RSS on Host G (**10.51 / 10.51 GiB/s** on Host F).

### 8× local SSDs (exact 154 GiB tree, manifest SHA256 `b670c036...`)

Cold page cache before every transfer and `sync -f` inside every download timer.

#### Large set (154.04 GiB, 20 objects) — uploads

| Run | Client / transport | Sec | GiB/s | Gbps | 10–90% Gbps | CPU cores | RSS MiB | Disk R | Busy % | Sock | P10 | Calls |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| C auto-large median (v0.6.0) | baseline Auto HTTP (`c192`, 48G) | 34.45 | 4.471 | 38.41 | 49.88 | 4.00 | 49,332.0 | 4.471 | 88.0 | 198 | 92 | 2,474 |
| D ssd-opt-direct-large | opt DirectPath ALTS (`c192`) | 36.54 | 4.215 | 36.21 | 51.86 | 3.86 | 5,904.0 | 4.207 | 82.6 | 37 | 92 | **374** |
| D ssd-opt-http-large-1 | **opt HTTP (`c192`, 48G)** | **32.40** | **4.754** | **40.84** | 42.79 | **2.78** | **15,852.4** | 4.743 | 93.4 | 154 | 29 | 2,474 |
| D ssd-opt-http-large-2 | **opt HTTP (`c192`, 48G)** | **31.60** | **4.875** | **41.87** | 42.73 | **2.78** | **15,852.2** | 4.862 | 95.7 | 148 | 30 | 2,474 |
| **D opt-http-large median** | **opt HTTP (`c192`, 48G)** | **32.00** | **4.815** | **41.36** | 42.76 | **2.78** | **15,852.3** | **4.803** | **94.6** | **151** | **29.5** | **2,474** |

#### Large set (154.04 GiB, 20 objects) — 6-way download sweep on the same prefix and VM

| Run | Config | Sec | GiB/s | Gbps | 10–90% Gbps | CPU cores (u/s s) | RSS MiB | Disk W | Busy % | Sock | P10 | Calls |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|
| **D ssd-dl-http-c96-k32-w4-direct** | **HTTP `c96 / k32 / w4 / direct`** | **59.67** | **2.581** | **22.17** | **22.39** | **2.97** (88.4 / 89.0) | **1,533.7** | **2.579** | **98.7** | **108** | **87** | **5,895** |
| **D ssd-repeat-best-down** | **HTTP `c96 / k32 / w4 / direct` repeat** | **59.67** | **2.582** | **22.17** | **22.42** | **2.98** (88.1 / 89.5) | **1,504.3** | **2.579** | **98.4** | **103** | **86** | **5,895** |
| D ssd-dl-http-c192-k16-w2-direct | HTTP `c192 / k16 / w2 / direct` | 59.89 | 2.572 | 22.09 | 22.38 | 3.30 (90.7 / 106.7) | 1,734.5 | 2.570 | 97.2 | 197 | 137 | 11,016 |
| D ssd-dl-direct-c96-k32-w4-direct | DirectPath `c96 / k32 / w4 / direct` | 59.90 | 2.572 | 22.09 | 22.41 | 3.06 (124.9 / 58.4) | 6,690.0 | 2.569 | 98.0 | 38 | 22 | 5,895 |
| D ssd-opt-direct-large-down | DirectPath `c192 / k16 / w2 / direct` | 59.91 | 2.571 | 22.09 | 22.41 | 3.41 (139.7 / 64.3) | 6,440.3 | 2.569 | 95.6 | 72 | 22 | 11,016 |
| D ssd-dl-http-c96-k64-w4-buffered | HTTP `c96 / k64 / w4 / buffered` | 64.67 | 2.382 | 20.46 | 23.47 | 15.22 (80.0 / 904.1) | 1,695.7 | 2.380 | 91.1 | 119 | 95 | 3,649 |
| D ssd-dl-http-c64-k64-w8-direct | HTTP `c64 / k64 / w8 / direct` | 66.27 | 2.324 | 19.97 | 22.41 | 2.94 (103.6 / 91.3) | 1,804.4 | 2.322 | 88.7 | 79 | 63 | 3,320 |
| D ssd-dl-gcloud | stock `gcloud storage` (same VM) | 67.62 | 2.278 | 19.57 | 24.98 | 9.76 (121.3 / 538.5) | 94.9 | 2.276 | 87.1 | 67 | 41 | — |

#### Full tree (9,213 files / 9,217 objects / 154.89 GiB) — `Auto`

| Run | Way | Client / config | Sec | GiB/s | Gbps | 10–90% Gbps | CPU cores | RSS MiB | Disk R/W | Busy % | Sock | P10 | Calls | Retries / 503 |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| D ssd-opt-auto-full | Up | **opt Auto (`c192`, 48G)** | **32.49** | **4.767** | **40.95** | 42.69 | **2.98** | **16,078.9** | 4.757 R | 93.8 | 192 | 40 | 11,671 | 0 / 0 (0 unsettled) |
| D ssd-opt-auto-full | Down | **opt Auto `sync` (`c96/k32/w4/dir`)** | **60.77** | **2.549** | **21.89** | 22.32 | **3.11** | **1,584.6** | 2.556 W | 97.4 | 121 | 79 | 15,198 | 0 / 0 |

On Host D, `c96 / 32 MiB chunk / 4 MiB write-buffer / direct` matched the local
NVMe write ceiling (`2.581–2.582 GiB/s`, 0.00% repeat variance) while beating
same-VM `gcloud` (`2.278 GiB/s`) by **+13.3%** with 3.3× less CPU and cutting
GCS GET operations by 46% relative to `c192 / 16 MiB`. Global `FetchConfig`
defaults (`16 MiB` chunk, `2 MiB` write buffer, `direct`) remain unchanged to
preserve published S3 reference parity; use `--connections 96 --chunk-size
32MiB --write-buffer 4MiB` for GCS SSD downloads.

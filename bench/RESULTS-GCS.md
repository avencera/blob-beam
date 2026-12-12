# Google Cloud Storage throughput

On a 100 Gbps Compute Engine VM, blob-beam uploaded the 154 GiB large set at
**4.47 GiB/s** and downloaded it at **2.30 GiB/s** with the default transport.
Stock `gcloud storage` reached **3.10** and **2.45 GiB/s** on the same VM.
That gives blob-beam a 44% higher upload rate and a 6% lower download rate.
Each figure is the median of two complete transfers in that direction.

The default `auto` mode now uses HTTP on Compute Engine. On the 50 Gbps VM
the change raised the large upload rate from 0.517 to 2.387 GiB/s, a factor
of **4.62**. Neither host B nor C produced a verified full-tree pair in `auto` mode.
The separate forced HTTP run passed on the 100 Gbps VM.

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

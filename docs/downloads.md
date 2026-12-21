# How downloads work

What `get`, `sync`, `manifest` and `pull-stage` do on the wire and on disk.

## Cloud Storage

The default `auto` mode uses HTTP. On a Linux VM with the default
Compute Engine account, `grpc` prefers
DirectPath for a bucket in the same region. A failed read can continue over TLS
at the next byte of the selected generation. Use `grpc-direct` (alias `grpc-directpath`) to prohibit
TLS data transfers. Set `GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true` to skip discovery.
`Transport::gcs_routes()` counts the bytes received on each route.

With `grpc-direct`, `grpc-tls` or `grpc`, the reader uses `GetObject` to select a
generation and checksum, then runs parallel `ReadObject` requests. It checks the
returned generation, absolute range, byte count and each supplied chunk CRC32C.
It waits for successful trailers before it marks a range complete. An empty object
needs only the metadata check. A retry uses the same generation. If access fails,
the reader keeps the completed ranges. A generation or checksum mismatch clears
them. The file writer checks the full object CRC32C before rename.

`grpc-bidi` requests up to eight ranges at once in a 2 MiB buffer. Replies can arrive
in any order across ranges. A redirect can change the read handle and routing token
up to three times. The endpoint stays fixed. If the server denies this RPC, use
`grpc-tls` or `grpc-direct` for ordinary range reads. Both use the stored
generation and full CRC32C for multipart and composed objects, even when the
object has no MD5. A new generation invalidates saved ranges even at the same size.

With `http` or automatic HTTP, a `gs://` read uses the XML API. A `HEAD` selects the generation, stored length and
CRC32C. If the size or checksum is missing, the reader asks the JSON API for that exact
generation. Each range request sends `x-goog-if-generation-match`. A response must
identify the selected generation and the exact byte range. The reader counts the bytes
even if a chunked gzip response omits `Content-Length`. It rejects transcoded data.

Over HTTP, a small file of known size uses one whole `GET`. A listing pins the generation and gives
the expected size and checksum. An empty object needs the CRC32C of empty data and no
range request. A retry of a whole file starts with a new checksum.

The writer computes CRC32C while it writes each chunk. The engine combines these values
in byte order for each object, including each source of a joined file. A checksum in a
range response applies to the whole object. A generation change or CRC failure invalidates
the affected object's saved chunks and prevents the rename. Once the checkpointer receives
the failure, its next save excludes the object, even if another worker finishes a range
for that object. A crash before that save can leave the previous checkpoint. An authentication
failure or a disk write error leaves completed chunks available for a retry. A user digest
also checks the finished file.

## Steps

1. **Probe.** For other HTTP sources, `HEAD` comes first. If `HEAD` answers `403`, `405` or `501` (a presigned `GetObject`
   URL does not cover `HEAD`), it sends `GET Range: bytes=0-0` instead:
   - `206` gives the size.
   - `416 bytes */0` is an empty file.
   - `200` means the server ignores ranges, and that same body is streamed straight to the part
     file.
2. **Lock.** `<dest>.blob-beam.part` is opened without following a symlink and locked with a
   non-blocking exclusive `flock` before the resume state is read or the file resized. A second
   download of the same destination, in this process or another, fails at once with "locked".
   The lock lasts until the file is renamed into place or the download gives up, and any write
   still in flight lands first. It is then released explicitly, so a child process the program
   started meanwhile never keeps it.
3. **Plan.** For sources without GCS generation checks, ranges are used only when bytes from separate requests can be checked against each
   other: the server accepts ranges, and there is a strong `ETag` (sent as `If-Match`) or a
   digest. Only a single quoted strong tag can select a version. A wildcard, a list or a
   weak tag cannot. With neither a strong tag nor a digest, the file comes from one
   whole-body `GET` that starts over from byte 0
   on any failure, and is never resumed across runs. Otherwise, files at or below
   `--min-parallel-size` (4 MiB) are one range. Larger files are `--chunk-size` ranges (16 MiB,
   rounded down to a power of two). A file smaller than `concurrency × chunk` uses smaller
   chunks (`max(2 MiB, size / concurrency)`, again a power of two) so it still parallelizes.
   Power-of-two chunks are whole subtrees of the file's BLAKE3 tree (see step 5).
4. **Fetch.** `--concurrency` workers (16) pull chunks from a shared queue, each over its own
   HTTP/1.1 connection for HTTP transfers unless `--http2` is enabled.
   - Every request holds a permit from the global `--connections` budget, which defaults to
     `max(concurrency, 32)` and is shared across all files.
   - Every HTTP range response must be a `206` with the exact `Content-Range` and byte count. It
     must match the probe's `ETag` when both replies include one. The request sends a strong
     tag as `If-Match`. A `412` or a changed `ETag` fails the download. If a reply omits the
     tag, the server must have enforced `If-Match` or the final digest must catch a change.
   - Transient failures are retried with exponential backoff and jitter, up to
     `--max-retries` (8) without progress: `408`, `429`, `5xx`, resets, short bodies, and
     reads stalled past `--stall-timeout` (45 s). `Retry-After` is honored up to 30 s.
   - A retry resumes mid-chunk, after the last byte received. If every byte of a chunk arrived
     but the body still failed, the whole chunk is fetched again.
   - There is no whole-request timeout, and decompression is off, so lengths are exact.
5. **Write.** Bytes are coalesced into aligned buffers (`FetchConfig::write_buffer`, default 2 MiB)
   from one page-aligned pool of about `connections × 3 × write_buffer` (not zeroed before use) and
   written with `pwrite` on the blocking pool. A buffer is taken while its connection fills it and
   returned once its write lands, so a write still in flight can keep a buffer after its request has
   given its connection back; the pool's size bounds memory either way, however many files run.
   - `--write-mode direct` (the default) writes ranged downloads around the page cache: a
     second descriptor opened with `O_DIRECT` on Linux (through `/proc/self/fd`, so it is the
     locked file), `F_NOCACHE` on macOS. Many workers writing one large file through the page
     cache contend on that file's mapping lock and fill memory with pages that are only dropped
     again. A direct write uses the full `write_buffer` up to the last multiple of the file
     system's alignment (`statx` `STATX_DIOALIGN`); the rest waits for the chunk's next bytes,
     and the file's unaligned last block is written through the cache. A direct write the file
     system refuses (`EINVAL`) is written through the cache instead.
   - A download writes through the page cache when its file system reports no direct-I/O
     alignment (tmpfs, most network and FUSE file systems, Linux before 6.1), when its chunks
     are off that alignment, when it streams one response, when `--write-mode buffered` asks
     for it, and when it must read the file back to check it (step 7). `--json` reports the
     mode used as `write_mode`.
   - `--write-mode mmap` is an opt-in for downloads into a Linux tmpfs such as `/dev/shm`.
     tmpfs has no direct I/O, and `pwrite` holds the file's exclusive write lock, so one large
     file written through the page cache tops out at about one core's copy rate (around
     2.2 GiB/s). In this mode the part file is mapped `MAP_SHARED` once, and each range worker
     coalesces received bytes into bounded 512 KiB pool buffers (or `write_buffer`, if smaller)
     and copies them into its own part of the mapping on the blocking pool, so the copies run on
     every core. For BLAKE3 downloads, each buffer is hashed on the blocking pool before it is
     copied; for GCS CRC32C without BLAKE3, CRC32C is updated inline as bytes are copied in. The
     mapping is released once every write has landed, before the file is checked or renamed,
     while checkpoint storage stays reserved until all state writes finish.
     - It applies only on Linux, to a ranged download whose part file is on tmpfs, is not
       empty, and fits: tmpfs must have room for every byte not yet allocated across all live
       mapped and buffered downloads (plus their checkpoint files) in this process on that
       filesystem plus 64 MiB. Anywhere else (another file system or OS, too little free space,
       a failed `mmap`), and for a download streamed in one response, it writes as `buffered`
       does, and `write_mode` reports `buffered`.
     - The risk: writing a mapped page that tmpfs has no room for raises `SIGBUS`, which
       kills the process instead of failing the download. Concurrent mapped and buffered
       downloads in this process share a per-filesystem space reservation—if a buffered download
       or fallback would encroach on space reserved by a live mapping, it fails with storage-full
       instead of writing—so only an unrelated process filling the same tmpfs while it runs (or
       the tmpfs shrunk with `mount -o remount`) can crash blob-beam. So can another process
       truncating the locked `.blob-beam.part` file. Use it where nothing else competes for the
       tmpfs.
   - Buffered writes cap their coalesce buffer at 512 KiB (values above 512 KiB only apply to
     direct writes) so buffers stay hot in L2/L3 cache across cores. Each file drains its
     buffered writes serially on one self-draining blocking worker in ascending file-offset
     order—avoiding per-inode kernel write-lock contention (`i_rwsem`)—with an 8 MiB per-file
     write-ahead limit so one slow buffered file cannot exhaust the shared buffer pool.
   - With `--blake3`, each chunk is hashed as it is written, in order, as one subtree of the
     file's BLAKE3 tree (BLAKE3's `hazmat` API), on a blocking task before the write lands. For
     buffered downloads that only check GCS CRC32C (no BLAKE3), CRC32C is updated inline as
     bytes are copied in.
6. **Checkpoint.** About once a second the engine `fsync`s the part file, then atomically
   rewrites `<dest>.blob-beam.state.json`. The state records:
   - the redacted source, for people reading the file
   - a fingerprint of the source: the BLAKE3 of scheme, host, port, path and the sorted query
     parameters, leaving out per-signing ones (`Policy`, `Signature`, `Key-Pair-Id`,
     `Hash-Algorithm`, `Expires`, `AWSAccessKeyId`, `GoogleAccessId`, `sig`, `token`,
     `X-Amz-*`, `X-Goog-*`, in any case)
   - size and chunk size
   - HTTP `ETag` and `Last-Modified`, or GCS generation, object CRC32C and completed span checksums
   - completed chunks, as runs of indices
   - with `--blake3`, each completed chunk's subtree hash

   A joined file (see [Many files](#many-files)) records each of its sources this way. State
   versions 2 and 3 still resume HTTP downloads. A native GCS resume requires version 4
   with generation evidence. The reader checks saved spans against the bytes on disk.

   A later HTTP run resumes only unfinished chunks when the fingerprint, size and
   `ETag`/`Last-Modified` all still match, so a re-signed URL resumes but `?id=2` never
   continues a download of `?id=1`. Otherwise it starts over and says why.
7. **Finish.** If a digest was given, the file is checked:
   - `--blake3` merges the chunk hashes into the root hash, so a fresh ranged download whose
     chunks are subtrees of the file's tree does not read its file back. A resumed download
     does not trust the hashes in its state: before
     fetching anything it reads every finished chunk of `<dest>.blob-beam.part` back from
     disk (a thread per core) and hashes it again. A chunk whose bytes no longer match its
     saved hash is fetched again; with no saved hash to compare (a version 2 state), the
     chunk's hash from disk goes into the root hash, so a changed byte fails the check below.
     When the chunks are not all subtrees of the file's tree (a joined file with a part that
     is not a whole number of chunks, other than the last), or the file came in one response,
     the part file is read back instead: 4 MiB chunks read positionally on up to 32 threads,
     each hashed on the thread that read it (at most 128 MiB of buffers per file, never
     memory-mapped unless the crate's opt-in `mmap` feature is on). Bytes are checked as they
     arrive and when a resume starts; the part file is locked against other blob-beam runs,
     but a different process writing into it during a download is not detected.
   - `--sha256` is read sequentially in 4 MiB blocks.

   On a mismatch the part file and its state are deleted, and the destination is never
   created. Otherwise the part file is renamed onto the destination and the state is deleted.
8. **Page cache.** On Linux, with `--drop-page-cache` (default `true`),
   `posix_fadvise(DONTNEED)` drops the whole file once, after reading it back or after the
   final sync, so a large pull does not evict other data from the cache. A direct write leaves
   nothing to drop but its unaligned last block.

## Downloads into memory

`Fetcher::download_to_sink` follows the same probe, plan and range steps with a
`RangeSink` in place of the part file. Nothing is locked, written, checkpointed or
renamed, and nothing is resumed. Each network buffer goes to the sink at its object
offset. A range that fails part way resumes at its next byte. A range whose body fails
after its last byte is fetched and written again from its start. Ranges are powers of two
of at least 1 KiB, so each one is a subtree of the object's BLAKE3 and nothing is read
back. A BLAKE3 is hashed on the blocking pool in batches of about 1 MiB. A GCS range's
CRC32C is computed inline and combined in byte order. The whole object's checksum must
match the selected generation before the call returns. A SHA-256 is not accepted. See the
[library guide](library.md#downloads-into-memory).

## Skipping existing files

A matching user digest permits a skip. Without a digest, HTTP and S3 downloads can
skip a file of the same size. GCS downloads the object again, including when a join
contains a GCS part. Use `--force` to download regardless of the local file.

## Many files

`run_bulk` (used by `pull-stage`, `manifest` and `sync`) downloads a plan under the one
connection budget in two lanes:

- **Small files** (known to be at most `--min-parallel-size`) download `--small-streams` (64)
  at a time, each with a single `GET` and no `HEAD`. Files whose size is not known are probed
  first, at the same concurrency, and then join the lane their size picks. An existing
  destination is checked in the lane its size picks, so a check that fails downloads it under
  that lane's limits.
- **Large files** download `--file-concurrency` at a time, largest first, so the biggest file
  does not start last and set the run's tail. A file probed for its size joins the queue when
  its probe returns, and each free slot takes the largest file queued by then. Concurrent large
  files split the lane's connections with work-conserving max-min fairness: a file starting up
  reserves its estimated share during its initial probe (releasing it while rehashing a resumed
  file on disk), active files scale to their live non-sleeping worker count, and any unused
  share flows immediately to the other active files. While small files remain, the large lane
  holds at most `connections - min(small_streams, connections / 4)` requests, so small files
  always have connections; it gets them back once the small lane is done.
- **Joins.** A file split into parts (an `ASSEMBLE` line, a manifest `assemble` entry) is
  downloaded straight into `<base>.blob-beam.part` at each part's offset, as one download of
  several sources with one resume state, so the parts never touch the disk and nothing is
  copied. A BLAKE3 is checked from the chunk hashes when every part but the last is a whole
  number of chunks, and by reading the joined file back once otherwise (or for a SHA-256). Only the joined file's digest is checked then, since
  no part is ever a file of its own. The parts are downloaded as files and copied in instead
  when `--keep-parts` is set, when a part belongs to more than one join or is listed twice,
  when the join has no digest but a part does (so that part is checked), or when a part or
  its `.blob-beam.part` is already on disk. Those copies run four joins at a time, each on up
  to 8 threads using `copy_file_range` (a reflink on XFS and Btrfs), and the joined file is
  hashed once after. A copied join also removes the `.blob-beam.part` and state an
  interrupted in-place join of the same file left behind.

## Working files

The working files beside a destination are `<dest>.blob-beam.part`,
`<dest>.blob-beam.state.json` (with its `.tmp`), and `<dest>.blob-beam.partial` for joins
and `BLAKE3SUMS`. The long suffixes mean an object really named `data.part` downloads next to
`data` without a clash.

Before any file is downloaded, a bulk run (`manifest`, `sync`, `pull-stage`, `run_bulk`)
refuses a plan with two files of the same name, a file named like another's working file, or
a file whose directory is another file or a working file. `pull-stage` checks the names
`BLAKE3SUMS` lists before writing it, and checks them again with the joins once it has fetched
`ASSEMBLE`, before downloading anything else. Names compare without regard to case,
because on a case-insensitive file system (macOS's APFS as formatted by default, casefolded
ext4) `Data/a.bin` and `data/A.bin` are one file: such a plan is refused on every host rather
than writing a different tree on each.

## Redaction and redirects

Every URL in errors, events, progress lines, JSON output and the state file is a
`RedactedUrl`, `scheme://host[:port]/path?<redacted>`, so signatures and tokens never reach
logs. The URL sent on the wire is the original, byte for byte. A URL whose query would be
re-encoded is refused rather than sent with a broken signature.

Redirects are followed by hand, up to 10:

- A hop to another origin gets no `Authorization`, `x-amz-date`, `x-amz-security-token` or
  `x-amz-content-sha256` header.
- A redirect from `https` to `http` is refused.
- When the original request carried credentials (a signed query or auth headers), a redirect
  to another origin whose URL carries signature parameters (`Signature`, `X-Amz-Signature`,
  `Policy`, `X-Goog-Signature`, `AWSAccessKeyId`) is refused, so a still-valid signature is
  never handed to a third party. A request sent without credentials because the metadata
  server was unavailable follows the same redirect rules as any other unsigned request.
  This includes a public download after the cached token expires if the metadata server
  reports that the VM no longer has a default service account.

A bearer token is fetched once per request attempt and sent only to the original origin. When
that origin answers `401` to a token that refreshes, the request gets a new token and is sent
once more. If automatic discovery used metadata and the server now reports no service account,
the read retries once without a token. A static token's `401` fails at once. Token endpoint errors show only
the HTTP status and a recognized OAuth error code. They omit descriptions and unknown codes
because the server can repeat credentials in either field. The HTTP status determines whether
to retry even if the error body is too large or incomplete.

S3 and GCS error bodies contribute only their `<Code>`, and only when it is
`[A-Za-z0-9._-]`. `<Message>` is shown only when it cannot be quoting a URL, query or signature
(no `://`, `?`, `Signature=`, `X-Amz-` or `X-Goog-`). The CLI takes source URLs and signed
queries as plain strings and parses them itself, so a malformed one is never echoed back.

## Many front ends: the DNS pool

By default each new connection asks the system resolver for the host and connects to the
first address that answers, so connections opened together land on the front ends of one
answer, and a long-lived transport keeps its first connections for as long as they stay busy.
`--dns-pool` (`TransportConfig::dns = DnsMode::Pool(DnsPoolConfig::default())`) keeps a pool
of each host's addresses instead:

- The first connections to a host wait for one round of 4 lookups run together
  (`DnsPoolConfig::lookups`), merged in the order they answer. Once one answer arrives, the
  rest get 250 ms more, and a round never runs past 10 s. If the round fails, every connection
  that waited on it gets its error. A resolver that answers each query with a different subset
  of the front ends (S3 answers with several of its many) fills the pool faster this way, and
  one that answers from a cache costs three extra queries.
- After `--dns-refresh` (10 s), or sooner when the lookup reports a shorter TTL (never below
  1 s; a longer TTL does not extend it), the next connection starts a lookup in the background
  and uses the pool meanwhile, so a slow resolver never holds up a connection that has
  addresses. A failed refresh keeps the addresses already pooled. The system resolver runs each
  lookup on a thread of its own (at most 64 at once), so a stalled one never holds up exit, and
  reports no TTL; a TTL-aware resolver plugs in through `Transport::with_lookup` and the
  `HostLookup` trait.
- Distinct addresses accumulate up to `--dns-pool-size` (32). An address missing from every
  answer for 5 minutes leaves at the next successful refresh (while refreshes fail, the pool
  keeps what it has), and on a full pool a new address replaces the one seen longest ago. The
  pool holds up to 256 hosts; past that, hosts unused for 5 minutes leave, then the least
  recently used, but never one with a lookup running.
- Each new connection starts one address further round the pool and gets up to three addresses
  of each family; the connect timeout is split across a family's addresses. When the rotation
  picks no address from the latest answer, the last slot goes to one, so after a DNS failover
  every attempt still reaches an address DNS lists now. The family of the latest answer's first
  address leads (IPv6 when the system prefers it), and the other family starts when the leading
  family's addresses all fail, or after 300 ms if they are still connecting.
- An address that answered `5xx` or stalled a body moves to the end of new connections'
  attempts to that host for 30 seconds (`DnsPoolConfig::cooldown`), unless it is the latest
  answer's only address in the attempt; a family whose addresses are all cooling goes after one
  with a usable address, and still rotates. Other hosts on the same front end are unaffected.
  Connections already open stay where they are, including the one that got the `5xx`: S3's
  `503 SlowDown` throttles a key prefix, not a front end.
- Through an HTTP proxy, the pool rotates the proxy's addresses, since those are the ones
  reqwest connects to.

`--max-connection-age` (`TransportConfig::max_connection_age`) moves long runs onto fresh
connections: once the HTTP client is that old, a new one with an empty connection pool takes
new requests, requests in flight finish on the old connections, and those close as they end.
With the DNS pool, the new connections spread across the pool as it stands then. The new client
opens connections as requests need them, so a busy transport opens many close together at each
turnover: pick minutes, not seconds.

The pool is off by default: on real S3 at 100 Gbps the system order already reached the uplink,
and the pool can keep an address for minutes after DNS stops listing it. In the local multi-VIP
mock (`bench/RESULTS-DNS-POOL.md`), where each front end has its own ceiling, it held 989–999
MB/s with p99 latency of 281–319 ms where the system order gave 666–905 MB/s and 463–3305 ms
(answers that change per lookup), and 500–545 MB/s against 100 MB/s when every lookup gives the
same list. Turn it on for 200+ Gbps links and long-lived transports.

# How uploads work

What `put`, `put -` and `put-tree` (and `Uploader`) do on the wire and on disk.

## Google Cloud Storage

GCS accepts up to 5 TiB. Select the transport before preparing an upload.

### gRPC over DirectPath or TLS

The default `auto` mode uses HTTP. With the default account on a Linux
Compute Engine VM, `grpc` prefers DirectPath
for a bucket in the same region. If discovery or the ALTS connection fails before
dispatch, the client can use TLS. Use `grpc-direct` to require ALTS.
`grpc-tls` and `GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true` disable discovery.
If the server rejects the ALTS credential, a guarded write can retry over TLS
with the same generation condition. A resumable write first checks its offset.
An unguarded single write or compose fails on that rejection. Further requests
to the same bucket in preferred modes use TLS for 30 seconds.
A lost reply does not start a second upload over TLS. The client checks the
session offset or the published object first. `Transport::gcs_routes()` counts
the bytes sent on each route.

The gRPC modes send small files in one `BidiWriteObject` call. Larger files
can use parallel shards as described below. Other large files, stdin and
growing files use an ordered resumable write when they exceed the single
write limit or the stream's 8 MiB buffer. Each message carries at most 2 MiB and
its own CRC32C. The last message carries the full CRC32C. The uploader checks
the write marker, generation, size and checksum of the final object.

`StartResumableWrite` binds the destination and condition to an in-memory session.
The uploader keeps each replay window until the service confirms the stored offset.
After a reset, `QueryWriteStatus` determines which bytes to resend. Status checks
and cancellation share four reserved control slots with metadata calls. They can
run when all data slots are busy. A redirect keeps the same session and resumes
at the last confirmed offset. The uploader rejects an offset outside the
unconfirmed window. A producer failure cancels the session. A new process
starts over.

For a single write or compose, the client retries temporary failures before
dispatch and explicit rate limits. If the final reply is lost, the client
checks the destination for the write marker, size and CRC32C. It reports
`unknown` if it cannot confirm publication.

Both standard and resumable writes enforce `--if-absent` or `--if-generation-match`
at publication. They require no temporary objects or bucket policy reads.

### Parallel gRPC uploads

The explicit gRPC modes can split a closed file into up to 32 contiguous
ranges. The target size is 256 MiB. The number of streams cannot exceed
the connection count or the number of 8 MiB replay windows that fit in
memory. Interior boundaries align with the BLAKE3 subtrees. If only one
stream fits, or if the bucket fails the staging checks below, the uploader
uses a resumable write to the destination. Stdin and growing files always
use one stream. `auto` does not select parallel gRPC writes.

The uploader checks the bucket policy and tests create, get and delete
permissions. It caches the result for 60 seconds and checks a denial again
on resume. Before the first write it saves a private journal. Each stream
creates one object under `.blob-beam-tmp/<operation>/<index>` with its own
write marker and a create-only condition. The uploader checks each generation,
size and CRC32C. It combines the checksums in file order and publishes the
destination with one `ComposeObject` request. This request pins every source
generation and applies the requested destination condition and metadata.

Run the same command with the same file, state directory and settings after
a process stops. The uploader checks saved shards and restarts incomplete
streams. It keeps verified shards if the bucket check fails temporarily,
a stream runs out of retries, another job stops the plan, or the service
refuses compose before publication. If the bucket no longer permits staging,
the client cleans up the saved shards and stops. Run the same command again
to use the single stream fallback.

If compose could have succeeded, the uploader checks the destination marker,
size and CRC32C before it reports success. This also applies if a source in
a complete set of saved generations disappears. If the result is unknown, it
retains the journal and does not repeat the publication. After a confirmed
write, cancellation or a lost race, cleanup only deletes owned generations.
Use `uploads list` and `uploads abort --include-journaled` over HTTP to
remove inactive stages. An unresolved publication stays protected.

If a retry still reports `unknown`, stop all writers for that destination.
Check the destination generation history and any available audit logs for
the operation's `blob-beam-write` marker. A missing destination does not
prove that compose failed. Another writer could have replaced or deleted it.
If you can establish the outcome independently, check the name, marker,
generation, size and CRC32C of each remaining shard against the journal.
Delete only verified temporary generations with a generation precondition.
After cleanup, move that journal out of the state directory and keep it
with the evidence. Start a new write only if you intend to publish again.

### HTTP

Files up to 16 MiB use one XML PUT if they fit
`--single-put-max` and the buffer budget. Large closed files use XML multipart
upload. The default part size is 64 MiB. Each part except the last must be at
least 5 MiB. No part can exceed 5 GiB. The uploader increases the part size to
stay within 10,000 parts. It checks each CRC32C and combines the checksums in
byte order to verify the stored object, including objects without MD5.

With a generation condition, the uploader caches bucket settings and permissions
per client and bucket for 60 seconds. It retries temporary errors and leaves the
cache unchanged if the probe fails. A definitive denial (such as `403` on bucket
GET) is cached for that window and bypassed immediately when resuming a saved
multipart journal, so restored access takes effect on retry without creating a
new client. Staging needs STANDARD storage, explicit zero soft
delete duration, and permission to create, inspect and delete objects. Versioning,
Autoclass, hierarchical namespaces, holds, retention, a configured encryption
key or an unknown cleanup policy prevent staging. The uploader never changes
these settings.

An eligible upload creates one temporary object at `.blob-beam-tmp/<uuid>/0`.
The XML requests carry no generation condition. After the uploader checks the
temporary object's marker, generation, length and CRC32C, a single compose pins
that generation, applies the destination condition and requests source deletion.
The uploader verifies the result and checks for leftover source data. It removes
only the recorded generation with the matching marker. A confirmed receipt can
include `cleanup_pending` if cleanup fails.

When staging is unavailable, a guarded PUT can use the full configured limit
within the memory budget. Otherwise a guarded resumable session checks the
condition at finalization. If the budget cannot hold its 8 MiB window, the upload
fails before sending data. Small files that exceed a reduced PUT limit but fit
one replay window can also use this path.

**Restart.** If a part exhausts its retries, the uploader saves the parts that
GCS acknowledged. Run the same file upload with the same state directory. The journal
binds the source file and range, metadata, digest, condition and layout. It stores
a BLAKE3 fingerprint of the XML upload ID. Recovery requires permission to list
multipart uploads and parts. It matches the fingerprint and resends any part
without a matching saved checksum, size and ETag. A lost creation reply leaves an
unclaimed upload. Inspect it with `uploads list` before explicit cleanup. For a
staged upload that lost its creation reply, `uploads abort --key <logical-key> --include-journaled`
aborts any open temporary `.blob-beam-tmp/<uuid>/0` upload and retires the local
`Initiating` journal; aborting the temporary key directly removes only the remote
XML upload, leaving the logical `Initiating` journal until retired separately.
If completion of a temporary object was interrupted, a restart checks for that
object first. It can resume the exact open upload if the object is absent.
An uncertain destination completion or compose checks the marker, generation,
size and CRC32C. If the evidence is insufficient, the journal remains and the
uploader reports `unknown` without repeating publication.

An operator can set a bucket lifecycle rule with the
`AbortIncompleteMultipartUpload` action to expire open XML uploads.
It cannot remove a finalized staging object. Use `uploads abort --include-journaled`
with the original state directory for that cleanup.

**Streams.** A JSON resumable session uses ordered 8 MiB chunks and a possibly
shorter final chunk. A stream
holds a bounded window until another byte arrives or the producer finishes.
The uploader keeps this window until GCS acknowledges it. A growing file
supplies only flushed, committed bytes. A failed producer cancels its session.
The session URL stays in memory. A new process starts from the beginning.

A PUT carries CRC32C, a fresh write marker, the requested metadata and any
generation condition. A resumable session takes the condition and metadata
on initiation. The last PUT sends the total length and the full CRC32C.
Both paths check the returned generation, stored length and CRC32C. GCS can
return the size in a separate metadata read pinned to the returned generation.

After a lost chunk reply, an empty PUT asks for the stored offset. A 308
acknowledges the inclusive byte range, or zero bytes if the range is absent.
Only unacknowledged bytes are sent again. If the final reply is lost and
status cannot prove success, the uploader checks the current object. Only the
attempt's marker, a valid generation and matching size and CRC32C prove the
write. A different marker gives `unknown`. A checksum mismatch on the
identified write fails integrity verification.

`--skip-existing checksum` compares the stored size, full CRC32C and each
requested metadata and content property. It ignores extra properties and the
write marker. A missing checksum or a 403 or 404 causes an unconditional
upload. Malformed metadata fails the check. A concurrent writer can replace
the object between comparison and publication. Use a generation condition
when replacement must be guarded. The tree-only `size` option skips on size
alone. Neither skip mode applies to stdin or a growing file.

The remaining sections describe S3 multipart uploads and shared scheduling.

## Steps

1. **Prepare.** `Uploader::prepare` refuses a job that cannot run before sending anything:
   - `--if-absent`/`--if-match` on a provider whose conditional writes are not known to work.
     AWS, R2 and MinIO are known; any other endpoint is `other` until it is tested (`--provider`
     overrides the guess from the host).
   - A part size outside 5 MiB to 5 GiB, a memory budget smaller than one part, or an object
     that needs parts larger than the memory budget to stay within 10,000 parts.
   - An object or part larger than the provider stores: R2 takes objects up to 5 TiB less
     5 GiB and requests (a `PutObject` or one part) up to 5 GiB less 5 MiB; the others take
     5 GiB requests and 10,000 parts.

   A file up to `--single-put-max` (64 MiB) that fits the memory budget goes as one
   `PutObject`. Anything else is a multipart upload of `--part-size` parts (64 MiB, grown to
   the next whole MiB when 10,000 would not cover the file), all the same size but the last.
   With `--blake3` the part size is rounded up to a power of two (doubled again while 10,000
   parts would not cover the file), so each part is one subtree of the object's BLAKE3 tree.

   With `--skip-existing checksum` (`Overwrite::IfChecksumDiffers`) the upload may stop before
   sending anything; see [Skipping objects already stored](#skipping-objects-already-stored).
2. **Read.** The file is opened once, and every part is read with `pread` from that descriptor,
   so a path renamed or replaced mid-upload cannot mix two files. Multipart parts skip the page
   cache: on Linux the descriptor is reopened with `O_DIRECT` (through `/proc/self/fd`, so it is
   the same file) and each part is read into a buffer aligned to the filesystem's direct-I/O
   alignment (`statx` `STATX_DIOALIGN`); a last part that does not end on that alignment is read
   as the aligned length and trimmed. On macOS the descriptor is opened with `F_NOCACHE`. A
   filesystem that refuses direct I/O (tmpfs, or a kernel without `STATX_DIOALIGN`), a range
   whose offset or part size is off the alignment, a single `PutObject`, and an object already
   hashed ahead for its metadata digest all read through the page cache instead (the last so the
   upload reads the pages the hash just filled rather than the disk a second time). The report's
   `read_mode` says which one an upload used, and a file that cannot be reopened for direct
   reads falls back to buffered ones. The file's device, inode, size, `mtime` and `ctime` are
   recorded at open and checked again when the upload starts and before the `PutObject` or
   `CompleteMultipartUpload`; any difference fails the upload and nothing is committed. A write
   that changes none of them (such as one through a shared memory map whose pages were already
   dirty) goes unseen, so the file must not change until the upload ends.
3. **Buffers.** Part buffers come from one pool of `--memory` bytes (4 GiB), reused across parts
   and uploads. A buffer goes back to the pool only when the last reference to its bytes drops,
   so a body still owned by a connection is never overwritten. Buffers are page-aligned, take
   and are charged whole 4 KiB pages, and are never zeroed before a read fills them, so a fresh
   buffer is first touched by the thread that reads into it. Each part is read and checksummed
   on the blocking pool before it waits for a request slot, so disk reads never hold a
   connection and reading one part overlaps sending others. Parts of one object run
   concurrently: up to `min(connections, memory / part size)` sending and, memory allowing,
   as many again read ahead.
4. **Send.** Each part, or the single `PutObject`, carries its CRC-64/NVME as
   `x-amz-checksum-crc64nvme` (`--checksum crc64nvme`, the default on AWS; `none` elsewhere
   until tested). The multipart upload is created with `x-amz-checksum-algorithm: CRC64NVME` and
   `x-amz-checksum-type: FULL_OBJECT`, and completed with the whole-object CRC, combined from the
   part CRCs without reading the file again, so the store checks the assembled object end to
   end. Bodies go as `UNSIGNED-PAYLOAD`; `--signed-payload` signs each body's SHA-256 instead
   (hashed with its CRC on the blocking pool) for buckets whose policy requires it. Every new object carries `x-amz-meta-blob-beam-write: <uuid>`, a marker unique to this
   write. Retries, backoff, `Retry-After` and stall detection are those of downloads; a part's
   retry count restarts only once the part is acknowledged. With `--drop-page-cache`, an upload
   read through the page cache drops its range once, when the upload ends.
5. **Complete.** The `CompleteMultipartUpload` reply is parsed as XML; a `200 OK` whose body is
   an `<Error>` is retried when transient (`InternalError`, `SlowDown`). Then:
   - `InvalidPart`: one `ListParts` pass, which resends every part whose size, ETag or CRC does
     not match what was acknowledged, then completes again.
   - `409 ConditionalRequestConflict`: the upload is aborted and started over with a new upload
     ID, up to 3 times, unless a `HeadObject` shows the condition already fails (a HEAD that
     is denied leaves it to the condition on the next Complete).
   - `412`, or `404` for `--if-match` on a missing key: the outcome is `conflict`, and the
     upload is aborted.
6. **Ambiguous replies.** A retry can meet its own earlier attempt: a lost Complete reply turns
   the retry into `NoSuchUpload`, and a lost conditional `PutObject` reply turns it into `412`.
   Then `HeadObject` with `x-amz-checksum-mode: ENABLED` decides: the object counts as uploaded
   only if it carries this write's marker, the source size and (with checksums) the
   `FULL_OBJECT` CRC. Otherwise the outcome is `unknown`, never a success. The same check runs
   when every attempt of a `PutObject` or Complete failed without a definite reply, since one
   of them may have landed.
7. **Failure.** A fatal error stops every part from starting another attempt, waits for the
   attempts already on the wire (S3 may still store a part in progress during an abort), then
   aborts the multipart upload. If the abort itself fails, the error says so and `blob-beam put` prints the upload ID (the one place
   it is shown; it is a capability and appears in no URL, event or other error).

## Resume

Every multipart upload keeps a journal under `--state-dir` (default
`$XDG_STATE_HOME/blob-beam/uploads/`, else `~/.local/state/blob-beam/uploads/`; never inside
the source tree). There is one file per upload, named by the BLAKE3 of the endpoint, bucket,
key, the source's canonical path and its byte range (or "whole file", so a file that changed
length still finds its old upload), and readable only by its owner.

- **Lock.** A `.lock` file beside the journal is locked for the whole run, so a second
  `put` of the same file to the same key fails at once with "locked by another blob-beam
  upload". It is released explicitly when the run ends, so a child process the program
  started meanwhile never keeps it.
- **What it binds.** The journal records the destination, the source's identity (device,
  inode, size, `mtime`, `ctime`) and range, the part layout, the checksum mode, payload
  signing, `--blake3`, a hash of the user metadata, the overwrite condition, the write marker,
  the upload ID and each acknowledged part (number, size, ETag, CRC and, with `--blake3`, its
  subtree hash).
- **When it is written.** Durably (temp file, `fsync`, rename, directory `fsync`) before
  each `CreateMultipartUpload` attempt is sent, with the upload ID before any part is sent,
  and before `CompleteMultipartUpload` is sent. Acknowledged parts are batched about once a second, plus
  once more on the way out.
- **When it goes away.** Once the outcome is settled (`uploaded`, `conflict` or `unknown`), or
  once the run aborted its own upload. A run that stops any other way (killed, network down,
  disk error) keeps it, and so does an `unknown` that came from a failed `HeadObject`, so
  the next `put` checks again instead of uploading a second copy.

The next `put` of the same file to the same key picks it up:

- **Something changed** (the file, the metadata, the part size, the checksum mode, ...): the
  old upload is aborted (a failed abort is reported and left to the lifecycle rule) and a new
  one starts.
- **Parts were being sent**: `ListParts` (every page) shows which parts are stored. A part
  counts as done only when its size, its exact ETag and (with checksums) its CRC match the
  journal; every other part is sent again. If the upload no longer exists, `HeadObject` with
  this write's marker decides between "already uploaded" and a new upload.
- **Complete may have been sent**: `HeadObject` in checksum mode first. The marker, size and
  whole-object CRC prove the object is this write, and nothing is sent again. Otherwise
  `CompleteMultipartUpload` is retried on the same upload ID; if the upload is gone and the
  object is not this write, the outcome is `unknown`. Nothing is uploaded again blindly.
- **A Create reply was lost**: a Create whose reply never came may still have created an
  upload that nobody knows the ID of. When a Create needed a retry, or a journal shows Create
  attempts whose reply was never saved, the run lists this exact key's uploads
  (`ListMultipartUploads`) and aborts every other upload initiated between the first and the
  last of those attempts (give or take 60 s for clock skew). A stream or growing file keeps no
  journal, so it does the same at once when its Create fails or is stopped after an attempt
  that got no definite refusal. Only a concurrent writer of the same key inside that window
  could lose an upload to this.

Single `PutObject` uploads keep no journal; a killed one is simply sent again.

With `--skip-existing checksum`, a run whose object turns out to be stored already aborts the
upload its journal held (and any a lost Create reply may have left) and removes the journal; if
that abort fails, the journal stays so the next run tries again.

Add an `AbortIncompleteMultipartUpload` lifecycle rule to the bucket anyway (for example,
7 days): it removes uploads whose journal was deleted or whose machine is gone.

## How a bulk upload runs

`Uploader::upload_plan` (and `blob-beam put-tree`) runs every object through **one global
scheduler** (single-object `Uploader::upload` uses the same part queue and worker machinery):

1. **Prepare up front.** `Uploader::prepare_plan` validates every job, refuses colliding
   targets, and checks every `WholeFileDigest` group (contiguous ranges from 0 to EOF on the
   same file, power-of-two part sizes and aligned range offsets for `Report` mode, and user
   metadata room for `Metadata` mode) before a single byte is sent.
2. **Large lane (multipart).** Multipart objects enter largest first so huge
   files start first and never become a late tail. At most `max_open_uploads` (default 16)
   multipart sessions are open at once, and split ranges of one file run concurrently. All open
   sessions submit their parts into one shared part queue; the worker pool always pops from the
   **oldest open session** first, so sessions finish and release their slots early while
   keeping every connection busy.
3. **Small lane (single PUT).** Objects at or below `--single-put-max` run on an independent
   queue of up to `small_streams` (default 64) concurrent `PutObject` requests, so thousands of
   small files never wait behind large parts and large parts never wait behind small files.
4. **Shared budget and buffer reservation.** Both lanes share the one `Transport` connection
   budget and the one `BufferPool`, and disk reads never hold a request permit. When a plan has
   both lanes and memory fits at least one largest part plus one largest single PUT, the large
   lane stays capped so the small lane always keeps reserved buffer headroom (at least its
   largest single PUT, up to the sum of its top `small_streams` PUTs capped at 25% of memory);
   that reserve returns to the large lane once the small lane finishes. Connections are split
   the same way: while a `PutObject` is in flight or queued, large parts may hold at most
   `connections - min(small_streams, connections / 4)` requests, so the small lane always has
   its share of connections (none is reserved below 4 connections); once the small lane is idle
   the large lane may use all of them again. Every resource acquisition follows the strict
   acyclic order
   `hash_budget → large_cap → BufferPool → disk I/O → large_requests → Transport`, excluding
   deadlock: changing the large lane's request limit acquires nothing, and requests that are
   not large parts (creates, completes, aborts, `PutObject`) never wait on it.
5. **Hash-ahead for metadata digests.** Objects with `ContentDigest::Metadata { key }` or
   groups with `WholeFileDigestMode::Metadata { key }` are hashed ahead of the upload queue,
   one unit at a time (large units largest first, then small ones), bounded by
   `hash_ahead_bytes` (default 4 GiB) so the upload read is likely a page-cache hit:
   - Each range is cut into 4 MiB chunks hashed as BLAKE3 subtrees and merged, with 32
     reader threads each doing its own positional read into its own buffer (at most 128 MiB)
     and rayon hashing each chunk on every core. A split range at a multiple of 4 MiB shares
     the whole file's reads, so a group is read from disk once. There is no mmap, so a file
     truncated mid-hash is an error, not a `SIGBUS`.
   - The next unit, whatever its size, starts hashing once the hashed bytes still waiting to
     upload are at most `hash_ahead_bytes`, so hashing a file larger than the budget overlaps
     the upload of the one before. The waiting bytes never exceed the budget plus one unit,
     nothing waiting always admits the next unit, and since admission ignores size, no unit
     waits for budget another could take. Acknowledged parts release their share as they land.
   - The large lane holds open slots back for larger multipart jobs still being hashed, but
     not while the hash stage waits for budget, which only the ready jobs can release.
6. **Whole-file BLAKE3 (single pass).** For a `WholeFileDigestMode::Report` group of split
   ranges, each part buffer is also hashed at its file-relative offset (reusing the
   object-relative hash on range 0 when both trees have >1 part) with zero extra disk reads,
   and `BulkUploadReport::whole_files` returns the whole-file BLAKE3.
7. **Failure and resume.** The first fatal error stops scheduling new work (including
   hash-ahead, new sessions, new parts and new retries), lets in-flight requests drain, aborts
   the failing upload itself, and returns that error. Every other multipart session interrupted
   in progress flushes its acknowledged parts and **keeps its journal on disk** so rerunning
   resumes them. `Conflict` and `Unknown` outcomes are recorded per object in
   `BulkUploadReport::objects` without aborting the rest of the plan.
8. **Activity telemetry.** `Uploader::counters()` reports instantaneous `active_parts`,
   `active_puts`, `bytes_sent` and `bytes_confirmed` cheaply via atomics; setting
   `BulkUploadOptions::progress_interval` also emits periodic `UploadEvent::Progress` events,
   and `BulkUploadReport` records `peak_active_parts` and `peak_active_puts`.

## Skipping objects already stored

`--skip-existing checksum` on `put` and `put-tree` (`Overwrite::IfChecksumDiffers` in the
library) re-runs an upload without sending bytes the bucket already has, with no journal or
`x-amz-meta-*` digest needed: a retry from another machine, or an idempotent re-sync of large
objects over a slow link. Each object takes one more request first, and the default
(`Overwrite::Always`) adds none.

1. **HEAD.** Before any `PutObject` or `CreateMultipartUpload`, one `HeadObject` with
   `x-amz-checksum-mode: ENABLED`, under the same connection budget as every other request and
   retried like any other on a transient failure.
2. **Upload at once** when the key is missing (`404`, or a `403` for a caller without
   `s3:ListBucket`, which hides whether it exists), the stored size differs, the store returns
   no full-object CRC-64/NVME (R2, MinIO and other stores that keep none, or an object written
   without one), the object lacks one of the upload's metadata entries (`--meta` and
   `--blake3-meta` digests; entries only the stored object has are not compared), or the HEAD
   fails. The file has not been read yet, except by the hash a `--blake3-meta` digest
   (`ContentDigest::Metadata`) needs whatever the HEAD finds, which runs first.
3. **Compare** otherwise. When a `--blake3-meta` hash ran first, it took the CRC-64/NVME in
   the same pass, so nothing is read again, unless the range is in a whole-file
   `WholeFileDigestMode::Report` group, whose file-relative hashes that pass does not keep.
   Otherwise (a `comparing` line on stderr) the file is read once, the way the upload would
   read it (pool buffers, direct reads for multipart parts where the filesystem allows), and
   checksummed with CRC-64/NVME on the blocking pool, with the BLAKE3 report of `--blake3`
   (and a whole-file `WholeFileDigestMode::Report`) hashed in the same pass. The file's
   identity is checked again afterwards.
4. **Skip** when the CRCs match: no `PutObject`, `CreateMultipartUpload` or `UploadPart`, and
   the outcome is `skipped` (`already stored` in text output) with the stored ETag, CRC and
   version ID, plus the BLAKE3 from that read. A whole-file BLAKE3 over split ranges stays
   exact when some ranges were skipped and others uploaded.
5. **Upload** when they differ. A single `PutObject` that compared its own read sends the
   buffer it just compared, so the file is still read once; a multipart upload, or an upload
   whose CRC came from the `--blake3-meta` hash, reads the file again to send it.

The comparison works with `--checksum none` too: the CRC is computed only to compare, and the
upload that follows sends none. Whether the next run can skip the object it writes depends on
the store: S3 adds a full-object CRC-64/NVME of its own to an object uploaded without a
checksum, and stores that keep none make the next run upload again.
`--skip-existing checksum` conflicts with `--if-absent` and `--if-match`, and `put -` refuses
it, since a stream's bytes are not known before they are sent. No condition rides on the
upload, so a write landing between the HEAD and the upload is replaced, as without the flag.

CRC-64/NVME guards against accidental differences and partial writes. It is not a
cryptographic hash: someone with write access to the bucket could store different bytes with
the same size and CRC on purpose, and the upload would skip them. Use `--if-match` or a
BLAKE3 check of the stored object where that matters.

## BLAKE3

With `--blake3` (`ContentDigest::Report`), every part buffer is hashed as it is read, with no
extra read of the file. Each part's subtree chaining value (BLAKE3's `hazmat` API, started at
the part's offset in the object) is saved in the journal, and at the end the values are merged
in BLAKE3's own tree shape, which gives exactly what `b3sum` prints for the object (or for the
byte range). One part, or an empty file, is hashed as an ordinary root. A resumed upload uses
the saved values of the parts it does not send again.

## Streams and growing files

A stream (`blob-beam put -`, `Uploader::writer`) or a growing file (`GrowingFile`) has no length
until it ends, so the part size is fixed up front from the configured `--part-size`: as given,
or grown until 10,000 parts cover a size hint (`--size-hint`, `StreamPartSize::SizeHint`) or
expected length. With `--blake3` it is first rounded up to a power of two (`--part-size 96MiB
--blake3` sends 128 MiB parts, which `--memory` must hold). Only the library's
`StreamPartSize::Exact` takes a part size exactly as given, and refuses one that is not a power
of two with a BLAKE3 report. A stream that outgrows those 10,000 parts fails before part
10,001 is sent, and its upload is aborted.

- **Lazy create.** Nothing is sent until the stream is known to be longer than one part; one
  that ends within one part (an empty one included) goes as a single `PutObject`. A full part
  goes out only once the next byte arrives, so the last part is always known to be last.
- **Memory.** Part buffers come from the same pool as file uploads. A writer holds at most
  `min(memory / part size, 2 × connections)` parts (the one it fills plus those on the wire)
  and its writes wait for a buffer, so a fast producer never grows memory past the budget.
  Writers take a writer slot, then a buffer, then a connection, the same order as file
  sessions, so writers and plans never wait on each other in a cycle. One task interleaving
  several writers needs memory for one part per writer plus one.
- **Integrity.** Each part carries its CRC-64/NVME, Complete carries the combined
  `FULL_OBJECT` CRC, and with `--blake3` every part buffer is hashed as a BLAKE3 subtree, merged
  at the end into what `b3sum` prints. `--blake3-meta` is refused: the hash would have to be
  sent before the bytes exist. Conditions, the write marker and the HEAD proof of an ambiguous
  reply are those of file uploads.
- **Failure.** A part that fails for good, a stream dropped or abandoned before `finish`, a
  stream past the cap, or a producer mistake fails the upload and aborts its multipart upload,
  so a truncated object is never completed. A write cancelled while it waits for a buffer
  keeps that buffer once it frees, until the writer is used, finished or dropped. The end of
  the stream is the commit: `finish` completes whatever was written, so a caller that learns
  its producer failed calls `abort` instead. Every later write returns the failure. Streams keep
  no journal and never resume. A process killed before the store accepted its `PutObject` or
  `CompleteMultipartUpload` completes nothing and leaves any multipart upload to `blob-beam
  uploads abort` or the bucket's lifecycle rule; one killed after that leaves the object
  committed, though it never printed a report. `uploads abort` removes open multipart
  uploads only, never objects. A writer dropped outside
  a Tokio runtime cannot abort; `UploadWriter::abort` waits for the abort.

A `GrowingFile` is opened once and read with `pread` as its producer commits bytes. The producer
must:

- only append, and report a length (`GrowingLen::Committed`) only once those bytes are written
  and flushed; lengths never go back;
- send exactly one `GrowingLen::Final` with the file's whole length, and leave the file
  untouched after it until the upload ends;
- keep the path naming the same file (device and inode) until the upload ends.

Dropping the sender without `Final`, a `Final` shorter than what was committed, a file shorter
than what was committed, or a file replaced under its path fails and aborts the upload. These
checks see only the latest value on the watch channel, so a length that went back and forward
again between two of them, or a rewrite inside committed bytes, goes unseen: the append-only
contract is the guarantee, and the checks catch the mistakes they can.

Append-only writers such as tar or zstd bundle writers fit this contract. A file rewritten in
place while open, such as a Tantivy segment file, does not; upload it once closed, as an
ordinary file.

In an `UploadPlan`, each growing job is a large-lane session ordered (largest first) by its
`expected_len`. While it waits for bytes it holds one of the `max_open_uploads` slots but no
buffer or connection, and it queues a part only once its bytes are committed, so the other
sessions keep their workers. Its digest is a `StreamDigest`, so it can carry no metadata BLAKE3,
and it belongs to no `WholeFileDigest` group. Dropping an `upload_plan` future leaves a growing job's multipart
upload open for `blob-beam uploads abort` or a lifecycle rule; dropping an `upload_growing`
future aborts it.

## Write requests

`Transport::send_write` sends one `PUT`, `POST` or `DELETE` under a permit from the shared
request budget. It is the building block for S3 uploads, and it differs from the download path:

- It never follows a redirect. Any `3xx` is a fatal error naming the redacted URL.
- For bearer authentication, a `401` triggers one retry of the whole body if the provider
  supplies a different token. Otherwise the caller receives the original `401` response.
  If token replacement failed, `token_error` gives the cause. A transient replacement error
  makes `into_error()` return a retryable error.
- The body is one `Bytes` buffer, sent with its exact `Content-Length` in 64 KiB slices of that
  buffer (no copies). `WriteBody::unsigned` sends it as `UNSIGNED-PAYLOAD`; `WriteBody::sha256`
  puts its SHA-256 in the signature, for buckets that require signed payloads.
- The attempt fails as transient when no slice is taken for `--stall-timeout`, or when no
  response headers arrive within `--stall-timeout` of the last slice.
- The progress callback counts bytes handed to the connection. That is bytes sent, not bytes
  the server accepted.
- SigV4 signs `host`, every `x-amz-*` header (metadata, checksums, checksum type) and
  `If-Match`/`If-None-Match`. Downloads sign only `host` and their `x-amz-*` headers.
- A `2xx` that arrives before the whole body was sent is a fatal error, never a success. When
  the call returns, any unsent body is cut off and its connection closed, so a write never
  runs on outside its budget permit.
- `Host` always comes from the URL; a `Host` header is refused, since it would not match the
  signature.
- Any other status comes back as a `WriteResponse`, even when an error status's body stalls
  (the body is then empty). `s3_error()` parses the S3 error code and request ID, and
  `into_error()` classifies it as downloads do: `408`, `429` and `5xx` are transient, honoring
  `Retry-After`. Its message carries only the code and request ID, because an S3 `Message` can
  quote the query (an upload ID) that the redacted URL hides.

`s3proto` parses the replies into typed values. A `CompleteMultipartUpload` that answers
`200 OK` and then an `<Error>` document (after whitespace) parses as an error, and
`InternalError`, `SlowDown`, `ServiceUnavailable` and `RequestTimeout` count as transient.

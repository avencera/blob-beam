# Download verification

Each requested byte belongs to one planned chunk. A retry can write the same byte
again. The Lean proofs show why this still gives the exact concatenation of the
sources. The TLA+ models check when a worker may accept a response, when a
checkpoint may claim a chunk and when the destination may appear.

These are models of the [download protocol](../downloads.md). The Rust tests
below check the connection to the implementation. The proofs do not execute Rust.

## Run the checks

Use WarpSpec 0.5.0 (revision `aae97c11862f563dbc66e7d2477f34aa0a60fef9`).
Set `WARPSPEC` to the executable. From this directory, run the following in Bash
with `timeout` and `jq`. The first comment in each configuration names its module.
Each fault configuration selects just the invariant under test so that a different
failure cannot hide the intended counterexample.

```bash
set -eu
export CUDA_VISIBLE_DEVICES=""
"$WARPSPEC" --version
for cfg in *.cfg; do
    module=$(awk 'NR == 1 {print $2}' "$cfg")
    cache=$(mktemp -d)
    code=0
    timeout 90s "$WARPSPEC" check --cpu --threads 2 --cache-dir "$cache" \
        "$module.tla" "$cfg" --json >"$cache/result.json" || code=$?
    case "$cfg" in
        *Before.cfg)
            test "$code" = 12
            expected=$(awk '/^INVARIANT / {print $2}' "$cfg")
            jq -e --arg inv "$expected" '.violation.property == $inv' "$cache/result.json"
            ;;
        *)
            test "$code" = 0
            jq -e '.result == "ok" and .stats.queue == 0' "$cache/result.json"
            ;;
    esac
    jq '{cfg, stats, violation}' "$cache/result.json"
    rm -rf "$cache"
done
(cd lean && lake build)
```

The Lean project needs only the standard library of
[Lean 4.37.1](lean/lean-toolchain). With that toolchain installed, it builds offline.
A clean build took 1.427 seconds.

## Interrupted ranges

[DownloadResume](DownloadResume.tla) uses two workers, one chunk each, with a
width of two bytes. The single HTTP object can change once at any step from
version 1 to version 2 (three bytes again) or version 3 (four bytes).
[JoinedHttp](JoinedHttp.cfg) fixes the first two bytes in a separate object.
The second object can change from two bytes to two or one. Slot `i` is one-based.
The value `10 * version + i` identifies the source byte using the version of
its own object. Zero means unwritten.

1. Probe, take the exclusive lock and compare saved identity and size. Source
   URLs are fixed. A mismatch discards all progress. The selected version can be
   older than the live object at rename.
2. Open the remaining range. A 412, changed validator, wrong total or wrong
   range fails the attempt. A successful body keeps its response version.
   Receive advances a cursor before the pending write lands. A short body resumes
   at the next byte. A failure after the last byte rewinds the whole chunk.
   A write failure ends the run even if the network also failed.
3. Sync the part and capture the flags for finished chunks. Other workers can
   run before publication of that snapshot. A crash discards pending writes,
   volatile bytes, workers, lock and unpublished state. After a crash, the next
   probe may see a different version. Verification waits for the final save.
   Rename publishes the file in one step.

| Invariant | Required result |
|---|---|
| `NoMixedVersions` | One historical version per object explains all its bytes and length. |
| `CheckpointSound` | Each saved flag has the recorded version's bytes on durable storage. |
| `WriteFailureWins` | A retry cursor never skips an unwritten slot. |
| `FinalComplete` | Every requested slot equals its source byte at the selected version. |

## Generation changes and joins

[MultiSegmentGcs](MultiSegmentGcs.tla) uses two spans of one GCS object and,
when joined, an HTTP sibling. A size change moves the sibling and resets the
whole plan. A same-size generation change clears only the GCS spans. In
[SingleGcs](SingleGcs.cfg) the sibling slot is a constant with no worker.
The generation tags represent the bytes and their measured span checksums.
Tag 9 represents damaged GCS bytes with matching generation metadata. Tag 4
is the expected sibling and tag 5 is a wrong sibling in digest mode.

Workers enqueue completion indices or zero for an invalid segment. A FIFO
receiver, a timer, worker shutdown, remote changes and crashes interleave.
This model combines sync and state replacement in one save. The first model
separates them. The final GCS check compares the combined spans with the
selected object's CRC32C. A mismatch clears that object. An optional digest
checks the whole join before publication.

| Invariant | Required result |
|---|---|
| `InvalidExcluded` | A save after receipt of an invalidation excludes that segment. |
| `SiblingPreserved` | After the queue drains and the save completes, the unaffected sibling retains its progress. |
| `GenerationPinned` | No accepted GCS span names a different generation, even before the CRC check. |
| `JoinedComplete` | Both GCS spans match the selected object and the sibling has its expected bytes at rename. |

### Why the time of invalidation matters

The deferred-invalidation trace has seven states. A worker completes span 1.
Another reports invalid evidence. The receiver takes both messages. The timer
then saves span 1 before the channel closes. A crash can preserve that save.
This also occurs when the generation has **not** changed.

A new generation or object checksum clears the saved spans on resume. With the
same metadata, rehashing can match the saved span checksum even if the transfer
was wrong. The final object CRC still checks the assembled data. The defect
allows reuse of rejected progress and can cause a second failed download.
The trace does not show publication of a corrupt file with verification enabled.

The receiver now clears flags, hashes and span checksums immediately and
ignores late completions for that segment. A crash **before** the next save can
still leave an older checkpoint. A subsequent run checks it against the probe
and the bytes on disk.

## CPU results

The tables give the JSON fields `stats.generated`, `stats.distinct`,
`stats.depth` and `stats.seconds` from one run. Counts for faults stop at the
first violation and can vary with worker scheduling. Times exclude process
startup. Passing searches exhausted their queues with exit 0. Every other row
returned exit 12 and named the invariant shown.

| Configuration | Generated | Distinct | Depth | Seconds | Result or broken invariant |
|---|---:|---:|---:|---:|---|
| [DownloadResume](DownloadResume.cfg) | 24205 | 7045 | 36 | 0.06926779 | Pass |
| [JoinedHttp](JoinedHttp.cfg) | 46752 | 13615 | 36 | 0.132045709 | Pass |
| [JoinRetryBefore](JoinRetryBefore.cfg) | 28330 | 9381 | 23 | 0.070273587 | NoMixedVersions |
| [NoVersionPinBefore](NoVersionPinBefore.cfg) | 12820 | 4383 | 19 | 0.035197128 | NoMixedVersions |
| [IgnoreVersionOnResumeBefore](IgnoreVersionOnResumeBefore.cfg) | 19531 | 6136 | 25 | 0.045839491 | NoMixedVersions |
| [StateBeforeSyncBefore](StateBeforeSyncBefore.cfg) | 1050 | 367 | 10 | 0.003772004 | CheckpointSound |
| [CrashAfterSaveBefore](CrashAfterSaveBefore.cfg) | 7358 | 2198 | 22 | 0.016987761 | FinalComplete |
| [NetworkMasksWriteErrBefore](NetworkMasksWriteErrBefore.cfg) | 13819 | 4386 | 19 | 0.03029459 | FinalComplete |
| [RetryPastHoleBefore](RetryPastHoleBefore.cfg) | 142 | 75 | 7 | 0.000847678 | WriteFailureWins |
| [WrongRangeBefore](WrongRangeBefore.cfg) | 43536 | 15079 | 18 | 0.092687774 | FinalComplete |

Removing either version check permits `[11, 12, 23]`. In a join, a mid-chunk
drop and an unpinned retry produce `[11, 12, 13, 24]`. Early state publication
breaks the checkpoint immediately. After a crash it can lead to rename with
all three slots unwritten. Masking a write error permits a retry past slot 1
and the final bytes `[0, 12, 13]`. Accepting an incorrect range can put the
first byte in the third slot.

| Configuration | Generated | Distinct | Depth | Seconds | Result or broken invariant |
|---|---:|---:|---:|---:|---|
| [SingleGcs](SingleGcs.cfg) | 2900 | 1056 | 10 | 0.006675551 | Pass |
| [MultiSegmentGcs](MultiSegmentGcs.cfg) | 19138 | 5776 | 12 | 0.036917332 | Pass |
| [DeferredInvalidBefore](DeferredInvalidBefore.cfg) | 3936 | 1841 | 7 | 0.009753046 | InvalidExcluded |
| [LateCompletionBefore](LateCompletionBefore.cfg) | 3867 | 1817 | 7 | 0.011241724 | InvalidExcluded |
| [ClearSiblingsBefore](ClearSiblingsBefore.cfg) | 3890 | 1822 | 7 | 0.010591888 | SiblingPreserved |
| [ReuseGenerationBefore](ReuseGenerationBefore.cfg) | 7550 | 2998 | 8 | 0.018436814 | GenerationPinned |
| [NoGenerationBefore](NoGenerationBefore.cfg) | 79 | 48 | 4 | 0.000674793 | GenerationPinned |
| [SkipCrcBefore](SkipCrcBefore.cfg) | 17968 | 5691 | 11 | 0.030163002 | JoinedComplete |
| [SkipDigestBefore](SkipDigestBefore.cfg) | 18661 | 5740 | 11 | 0.029669011 | JoinedComplete |

The first three join faults delay clearing, allow late completions or clear the
sibling too. The next two trust a stale generation on resume or accept a wrong
generation on fetch. Skipping the CRC admits tag 9 with no user digest.
Skipping the digest admits tag 5 even when both GCS spans are correct.

## Unbounded proofs

[Ranges.lean](lean/BlobBeamFormal/Ranges.lean) uses natural numbers, a positive
width and arbitrary finite lists, including zero-length segments. The exclusive
`stop` equals the inclusive Rust end plus one.

- `contiguous` constructs a chain of nonempty bounded intervals. `segment_bounds`
  gives the actual source index, prefix length and both bounds.
- `empty_iff`, `exact_once` and `outside` cover zero, every byte below the sum
  and every byte at or above it. `Hit` uses an indexed lookup that must succeed.
- `subtree_boundaries`, `part_count` and `aligned_to` assume every non-last
  length is a multiple of the width. Start is index times width, only the last
  chunk may be short and the count for a nonempty file is the ceiling quotient.
  Every divisor of the width aligns all starts and all non-final stops. This
  includes the power-of-two widths of at least 1024 bytes that the tree accepts.

[Reassembly.lean](lean/BlobBeamFormal/Reassembly.lean) models a buffer by its
optional byte at every natural index. Equality covers the length as well as the
contents. `Reads` ties the object reader to each member of the source list.

- `disjoint_commute`, `retry_idempotent`, `resume_write` and `rewind_write`
  cover opposite write orders, duplicates, any prefix split and full replay.
- `fetch_exact` translates the file offset to an offset in one source.
  `write_span_at` and `arrivals` show why each write preserves correct bytes.
- `exact_reassembly` allows any covering schedule of valid subranges.
  `permuted_retries` and `permutation_reassembly` cover every permutation of
  the full plan plus any list of overlapping slices or duplicates. The initial
  bytes are arbitrary. Only the initial length must match.
- `accept_iff` and `reject_mixed` characterize the version guard.
  `pinned_writes` and `version_coherence` prove that accepted covering replies
  give the concatenation of `remote s (pins s)` in segment order.

[ResumeRuns.lean](lean/BlobBeamFormal/ResumeRuns.lean) follows the open-run
cursor and uses inclusive endpoints. `canonical_runs` proves sorted, bounded
runs with at least one false flag between runs. `runs_roundtrip` proves exact
recovery for every finite Boolean list. `decode_iff`, `reject_invalid`,
`bad_run` and `bad_order` characterize rejection of inverted, out-of-bounds,
overlapping and unsorted runs. As in Rust, adjacent input runs are legal.

[Axioms.lean](lean/BlobBeamFormal/Axioms.lean) runs `#print axioms` on all
42 theorems, including auxiliary lemmas. The clean build gave these results
with the common namespace omitted.

| Theorems | Output |
|---|---|
| `Tiles.append` | does not depend on any axioms |
| `pinned_writes` | depends on axioms: `[propext, Classical.choice]` |
| All other 40 | depends on axioms: `[propext, Classical.choice, Quot.sound]` |

## Implementation map

| Operation | Rust source |
|---|---|
| Range selection and probe | [ranges_are_safe](../../src/engine.rs#L421), [probe_part](../../src/engine.rs#L697), [probe_once](../../src/engine.rs#L713), [stream_whole](../../src/engine.rs#L1182) |
| Source offsets and plan | [download_joined](../../src/engine.rs#L1023), [ChunkPlan::new](../../src/engine.rs#L1677), [tree](../../src/engine.rs#L1725), [aligned_to](../../src/engine.rs#L1737), [PartTree](../../src/digest.rs#L204) |
| Wire bounds and validators | [ByteRange](../../src/types.rs#L429), [ContentRange](../../src/types.rs#L480), [strong_etag](../../src/state.rs#L54), [same_version](../../src/state.rs#L66), [check_validator](../../src/engine.rs#L461), [open_range](../../src/engine.rs#L1955) |
| Exclusive ownership | [open_locked](../../src/workfile.rs#L32), [LockedFile drop](../../src/workfile.rs#L92), [PartFile::lock](../../src/writer.rs#L330) |
| Restart or reuse | [load](../../src/state.rs#L202), [resume_mismatch](../../src/engine.rs#L1292), [download_ranges](../../src/engine.rs#L1382), [generation and CRC comparison](../../src/engine.rs#L1455), [rehash_finished](../../src/engine.rs#L1331) |
| Disk worker and retry | [download_chunk](../../src/engine.rs#L1773), [fetch_range](../../src/engine.rs#L1865), [attempt_outcome](../../src/engine.rs#L2041), [push](../../src/writer.rs#L657), [park](../../src/writer.rs#L699), [settle](../../src/writer.rs#L948), [rewind](../../src/writer.rs#L961), [finish](../../src/writer.rs#L985) |
| In-memory worker | [download_to_sink](../../src/engine/sink.rs#L221), [sink_whole](../../src/engine/sink.rs#L308), [sink_ranges](../../src/engine/sink.rs#L402), [download_chunk](../../src/engine/sink.rs#L577), [SinkCursor](../../src/engine/sink.rs#L712) |
| GCS evidence and invalidation | [HTTP](../../src/gcs/http.rs#L314), [gRPC](../../src/gcs/grpc/read.rs#L49), [record](../../src/engine.rs#L2143), [invalidate](../../src/engine.rs#L2160), [verify](../../src/engine.rs#L2173) |
| State encoding | [completed_flags](../../src/state.rs#L251), [set_completed](../../src/state.rs#L267), [set_chunk_hashes](../../src/state.rs#L286) |
| Durability and rename | [checkpoint_loop](../../src/engine.rs#L2201), [persist](../../src/engine.rs#L2233), [sync](../../src/writer.rs#L486), [save_atomic](../../src/state.rs#L296), [write_atomic](../../src/state.rs#L314), [finalize](../../src/engine.rs#L1118) |
| Regression tests | [joined coverage](../../src/engine.rs#L2386), [timer save](../../src/engine.rs#L2409), [write error](../../src/engine.rs#L2490), [runs](../../src/state.rs#L488), [validator fallback](../../tests/e2e/download.rs#L525), [range length](../../src/types.rs#L715) |

## Assumptions and limits

- These are safety results. The finite searches allow repeated drops and
  crashes without promising progress. They abstract scheduling, retry limits,
  transport routes, buffer sizes and cancellation into the outcomes above.
  The HTTP model tracks individual bytes. The GCS model groups bytes into
  spans. In each join, one source can change. Lean covers arbitrary layouts.
- A version identifies immutable bytes. A conforming server enforces a strong
  `If-Match` even if the 206 omits its tag. A returned conflicting tag fails.
  Weak or missing tags require a trusted digest for ranges. Whole responses
  restart at zero. Memory sinks must honor positional writes and report errors.
  Existing-file skips, whole-body transport and live services are outside the searches.
- One owner holds the lock. No outside writer changes the file. Successful sync
  preserves prior writes. Replacement is atomic. Crashes may discard all
  unsynced bytes. The models omit torn storage, rollback of directory entries,
  storage faults after successful sync and changes to the state by third parties.
- Checksum comparisons detect the modeled changes. The proofs cover layout
  and byte equality, with no claim about checksum algorithms or collisions.
  The Rust implementation also checks file size, chunk count and allocation
  limits. Lean reasons about successful plans without machine integer limits.

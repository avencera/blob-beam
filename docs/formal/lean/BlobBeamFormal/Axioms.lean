import BlobBeamFormal.Ranges
import BlobBeamFormal.Reassembly
import BlobBeamFormal.ResumeRuns

namespace BlobBeamFormal

#print axioms Tiles.append
#print axioms pieces_tiles
#print axioms plan_tiles
#print axioms contiguous
#print axioms Tiles.le
#print axioms Tiles.bounds
#print axioms empty_iff
#print axioms pieces_owner
#print axioms ownerFrom
#print axioms segment_bounds
#print axioms Tiles.once
#print axioms exact_once
#print axioms outside
#print axioms pieces_regular
#print axioms regular
#print axioms Tiles.zero
#print axioms Tiles.index
#print axioms subtree_boundaries
#print axioms aligned_to
#print axioms part_count

#print axioms disjoint_commute
#print axioms retry_idempotent
#print axioms resume_write
#print axioms rewind_write
#print axioms permuted_retries
#print axioms fetch_exact
#print axioms write_span_at
#print axioms arrivals
#print axioms exact_reassembly
#print axioms permutation_reassembly
#print axioms accept_iff
#print axioms reject_mixed
#print axioms pinned_writes
#print axioms version_coherence

#print axioms decode_iff
#print axioms reject_invalid
#print axioms bad_run
#print axioms bad_order
#print axioms encode_ordered
#print axioms canonical_runs
#print axioms decode_encode
#print axioms runs_roundtrip

end BlobBeamFormal

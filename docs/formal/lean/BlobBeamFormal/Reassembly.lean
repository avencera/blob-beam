import BlobBeamFormal.Ranges

namespace BlobBeamFormal

abbrev Bytes := List UInt8
abbrev Buffer := Nat → Option UInt8
def buffer (xs : Bytes) : Buffer := fun i => xs[i]?

def writeAt (buf : Buffer) (x : Nat) (data : Bytes) : Buffer :=
  fun i => if x ≤ i ∧ i < x + data.length then data[i-x]? else buf i

theorem disjoint_commute (buf : Buffer) (x y : Nat) (a b : Bytes)
    (d : x + a.length ≤ y ∨ y + b.length ≤ x) :
    writeAt (writeAt buf x a) y b = writeAt (writeAt buf y b) x a := by
  funext i
  unfold writeAt
  (repeat' split) <;> first | rfl | omega

theorem retry_idempotent (buf : Buffer) (x : Nat) (data : Bytes) :
    writeAt (writeAt buf x data) x data = writeAt buf x data := by
  funext i
  unfold writeAt
  split <;> simp_all

theorem resume_write (buf : Buffer) (x : Nat) (data : Bytes) (n : Nat) (h : n ≤ data.length) :
    writeAt (writeAt buf x (data.take n)) (x+n) (data.drop n) = writeAt buf x data := by
  funext i
  simp only [writeAt, List.length_drop, List.length_take, List.getElem?_drop,
    List.getElem?_take]
  (repeat' split) <;> first | rfl | omega | congr 1; omega

theorem rewind_write (buf : Buffer) (x : Nat) (data : Bytes) (n : Nat) :
    writeAt (writeAt buf x (data.take n)) x data = writeAt buf x data := by
  funext i
  simp only [writeAt, List.length_take]
  (repeat' split) <;> first | rfl | omega

/-- A worker can deliver any subrange, including an overlapping retry -/
structure Span where
  chunk : Chunk
  skip : Nat
  count : Nat

def whole (c : Chunk) : Span := ⟨c,0,c.len⟩
def Span.offset (w : Span) := w.chunk.start + w.skip
def Span.covers (w : Span) (i : Nat) := w.offset ≤ i ∧ i < w.offset + w.count
def Span.valid (w : Span) (cs : List Chunk) :=
  w.chunk ∈ cs ∧ w.skip + w.count ≤ w.chunk.len

def Scheduled (cs : List Chunk) (ws : List Span) :=
  (∀ w ∈ ws, w.valid cs) ∧
  ∀ c ∈ cs, ∀ i, c.contains i → ∃ w ∈ ws, w.covers i

theorem permuted_retries {cs : List Chunk} {ws extra : List Span}
    (order : ws.Perm (cs.map whole ++ extra)) (ok : ∀ w ∈ extra, w.valid cs) :
    Scheduled cs ws := by
  constructor
  · intro w m
    rcases List.mem_append.mp (order.mem_iff.mp m) with h | h
    · obtain ⟨c,hc,rfl⟩ := List.mem_map.mp h
      exact ⟨hc,by simp [whole]⟩
    · exact ok w h
  · intro c m i h
    refine ⟨whole c, order.mem_iff.mpr (List.mem_append_left _ (List.mem_map.mpr ⟨c,m,rfl⟩)), ?_⟩
    simp only [Span.covers, whole, Span.offset, Chunk.len]
    unfold Chunk.contains at h
    omega

abbrev Source := Nat → Bytes

/-- File offsets become object offsets before the range request -/
def fetch (src : Source) (w : Span) : Bytes :=
  ((src w.chunk.segment).drop (w.offset - w.chunk.base)).take w.count

def writeSpan (src : Source) (buf : Buffer) (w : Span) :=
  writeAt buf w.offset (fetch src w)

def Reads (src : Source) (xs : List Bytes) :=
  ∀ i data, xs[i]? = some data → src i = data

variable {k : Width} {xs : List Bytes} {src : Source} {w : Span}

theorem fetch_exact (read : Reads src xs)
    (valid : w.valid (plan k (xs.map List.length))) :
    (fetch src w).length = w.count ∧
    ∀ i, w.covers i → (fetch src w)[i-w.offset]? = xs.flatten[i]? := by
  obtain ⟨pre,n,post,eq,seg,base,lo,pos,hi,_⟩ := segment_bounds valid.1
  obtain ⟨before,rest,rfl,rfl,restEq⟩ := List.map_eq_append_iff.mp eq
  obtain ⟨data,after,rfl,rfl,rfl⟩ := List.map_eq_cons_iff.mp restEq
  rw [List.length_map] at seg
  rw [← List.length_flatten] at base
  have access := read before.length data (by simp)
  have bound := valid.2
  unfold Chunk.len at bound
  have off : w.offset = w.chunk.start + w.skip := rfl
  unfold fetch
  rw [seg, access]
  constructor
  · rw [List.length_take, List.length_drop]; omega
  · intro i hit
    unfold Span.covers at hit
    rw [List.getElem?_take, ite_eq_left (by omega), List.getElem?_drop, List.flatten_append,
      List.flatten_cons, List.getElem?_append_right (by omega),
      List.getElem?_append_left (by omega)]
    congr 1
    omega

theorem write_span_at (read : Reads src xs) (valid : w.valid (plan k (xs.map List.length)))
    (buf : Buffer) (i : Nat) :
    writeSpan src buf w i = if w.offset ≤ i ∧ i < w.offset + w.count
      then xs.flatten[i]? else buf i := by
  obtain ⟨len,bytes⟩ := fetch_exact read valid
  simp only [writeSpan, writeAt, len]
  split
  · exact bytes _ (by assumption)
  · rfl

theorem arrivals (read : Reads src xs) (ws : List Span)
    (valid : ∀ w ∈ ws, w.valid (plan k (xs.map List.length)))
    (buf : Buffer) (i : Nat)
    (covered : buf i = xs.flatten[i]? ∨ ∃ w ∈ ws, w.covers i) :
    ws.foldl (writeSpan src) buf i = xs.flatten[i]? := by
  induction ws generalizing buf with
  | nil => simpa using covered
  | cons w ws ih =>
    apply ih (fun a m => valid a (List.mem_cons_of_mem _ m))
    rw [write_span_at read (valid w (by simp))]
    split
    · exact .inl rfl
    · rcases covered with h | ⟨u,m,h⟩
      · exact .inl h
      · rcases List.mem_cons.mp m with rfl | m
        · contradiction
        · exact .inr ⟨u,m,h⟩

theorem exact_reassembly (read : Reads src xs) (initial : Bytes)
    (len : initial.length = xs.flatten.length) {ws : List Span}
    (schedule : Scheduled (plan k (xs.map List.length)) ws) :
    ws.foldl (writeSpan src) (buffer initial) = buffer xs.flatten := by
  funext i
  apply arrivals read ws schedule.1
  by_cases h : i < xs.flatten.length
  · rw [List.length_flatten] at h
    obtain ⟨j,⟨c,e,hit⟩,_⟩ := exact_once k h
    exact .inr (schedule.2 c (List.mem_iff_getElem?.mpr ⟨j,e⟩) i hit)
  · left; unfold buffer
    rw [List.getElem?_eq_none (by omega), List.getElem?_eq_none (by omega)]

/-- Any permutation of the full plan interleaved with any valid extra slices -/
theorem permutation_reassembly (read : Reads src xs) (initial : Bytes)
    (len : initial.length = xs.flatten.length) {ws extra : List Span}
    (order : ws.Perm ((plan k (xs.map List.length)).map whole ++ extra))
    (ok : ∀ w ∈ extra, w.valid (plan k (xs.map List.length))) :
    ws.foldl (writeSpan src) (buffer initial) = buffer xs.flatten :=
  exact_reassembly read initial len (permuted_retries order ok)

structure Reply where
  span : Span
  version : Nat

abbrev Remote := Nat → Nat → Bytes
abbrev Pins := Nat → Nat
def pinned (remote : Remote) (pins : Pins) : Source := fun s => remote s (pins s)

def writeReply (remote : Remote) (buf : Buffer) (r : Reply) :=
  writeSpan (fun s => remote s r.version) buf r.span

def Matches (pins : Pins) (rs : List Reply) :=
  ∀ r ∈ rs, r.version = pins r.span.chunk.segment

def accept (remote : Remote) (pins : Pins) (initial : Bytes) (rs : List Reply) : Option Buffer :=
  if rs.all (fun r => r.version == pins r.span.chunk.segment) then
    some (rs.foldl (writeReply remote) (buffer initial))
  else none

theorem accept_iff (remote : Remote) (pins : Pins) (initial : Bytes) (rs : List Reply) :
    (accept remote pins initial rs).isSome = true ↔ Matches pins rs := by
  simp [accept, Matches, List.all_eq_true]

theorem reject_mixed (remote : Remote) (pins : Pins) (initial : Bytes) {rs : List Reply}
    {a b : Reply} (ha : a ∈ rs) (hb : b ∈ rs)
    (same : a.span.chunk.segment = b.span.chunk.segment) (mixed : a.version ≠ b.version) :
    accept remote pins initial rs = none := by
  have bad : ¬ Matches pins rs := fun h => mixed (by rw [h a ha, h b hb, same])
  simpa using mt (accept_iff remote pins initial rs).mp bad

theorem pinned_writes (remote : Remote) (pins : Pins) (buf : Buffer)
    (rs : List Reply) (ok : Matches pins rs) :
    rs.foldl (writeReply remote) buf =
      (rs.map Reply.span).foldl (writeSpan (pinned remote pins)) buf := by
  induction rs generalizing buf with
  | nil => rfl
  | cons r rs ih =>
    have eq : writeReply remote buf r = writeSpan (pinned remote pins) buf r.span := by
      simp only [writeReply, writeSpan, fetch, pinned, ok r (by simp)]
    rw [List.foldl_cons, eq, List.map_cons, List.foldl_cons]
    exact ih _ (fun a m => ok a (List.mem_cons_of_mem _ m))

theorem version_coherence (remote : Remote) (pins : Pins) (segments : Nat)
    (initial : Bytes) (rs : List Reply) (ok : Matches pins rs)
    (len : initial.length = ((List.range segments).map (pinned remote pins)).flatten.length)
    (schedule : Scheduled
      (plan k (((List.range segments).map (pinned remote pins)).map List.length))
      (rs.map Reply.span)) :
    accept remote pins initial rs =
      some (buffer ((List.range segments).map (pinned remote pins)).flatten) := by
  have read : Reads (pinned remote pins) ((List.range segments).map (pinned remote pins)) := by
    intro i data h
    obtain ⟨l,rfl⟩ := List.getElem?_eq_some_iff.mp h
    simp
  have checked : rs.all (fun r => r.version == pins r.span.chunk.segment) = true := by
    simpa [List.all_eq_true, Matches] using ok
  rw [accept, ite_eq_left checked, pinned_writes remote pins _ rs ok,
      exact_reassembly read initial len schedule]

end BlobBeamFormal

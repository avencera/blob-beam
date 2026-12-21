import Std

namespace BlobBeamFormal

/-- Inclusive indices as stored in the checkpoint -/
structure Run where
  first : Nat
  last : Nat

def encode (i : Nat) (start : Option Nat) : List Bool → List Run
  | [] => match start with
    | none => []
    | some j => [⟨j,i-1⟩]
  | true :: rest => encode (i+1) (some (start.getD i)) rest
  | false :: rest => match start with
    | none => encode (i+1) none rest
    | some j => ⟨j,i-1⟩ :: encode (i+1) none rest

def set_completed := encode 0 none

/-- The decoder permits adjacent runs. The encoder always leaves a gap -/
def Ordered (gap lo limit : Nat) : List Run → Prop
  | [] => True
  | r :: rest => lo ≤ r.first ∧ r.first ≤ r.last ∧ r.last < limit ∧
                 Ordered gap (r.last + 1 + gap) limit rest

def decode (lo limit : Nat) : List Run → Option (List Bool)
  | [] => some (List.replicate (limit-lo) false)
  | r :: rest =>
    if lo ≤ r.first ∧ r.first ≤ r.last ∧ r.last < limit then
      (decode (r.last+1) limit rest).map fun tail =>
        List.replicate (r.first-lo) false ++ List.replicate (r.last+1-r.first) true ++ tail
    else none

def completed_flags (rs : List Run) (limit : Nat) := decode 0 limit rs

theorem decode_iff (rs : List Run) (lo limit : Nat) :
    (decode lo limit rs).isSome = true ↔ Ordered 0 lo limit rs := by
  induction rs generalizing lo with
  | nil => simp [decode, Ordered]
  | cons r rest ih =>
    rw [decode, Ordered]
    split
    · simp only [Option.isSome_map, ih, Nat.add_zero]; grind
    · simp; grind

theorem reject_invalid {rs : List Run} {limit : Nat} (h : ¬ Ordered 0 0 limit rs) :
    completed_flags rs limit = none := by
  simpa [completed_flags] using mt (decode_iff rs 0 limit).mp h

theorem bad_run {pre post : List Run} {r : Run} {limit : Nat}
    (bad : r.last < r.first ∨ limit ≤ r.last) :
    completed_flags (pre ++ r :: post) limit = none := by
  apply reject_invalid
  suffices ∀ lo, ¬ Ordered 0 lo limit (pre ++ r :: post) from this 0
  induction pre with
  | nil => intro lo h; simp [Ordered] at h; omega
  | cons _ _ ih => intro lo h; exact ih _ h.2.2.2

theorem bad_order {pre post : List Run} {r s : Run} {limit : Nat}
    (bad : s.first ≤ r.last) :
    completed_flags (pre ++ r :: s :: post) limit = none := by
  apply reject_invalid
  suffices ∀ lo, ¬ Ordered 0 lo limit (pre ++ r :: s :: post) from this 0
  induction pre with
  | nil => intro lo h; simp [Ordered] at h; omega
  | cons _ _ ih => intro lo h; exact ih _ h.2.2.2

def Cursor (lo i : Nat) : Option Nat → Prop
  | none => lo ≤ i
  | some j => lo ≤ j ∧ j < i

theorem encode_ordered (flags : List Bool) (lo i : Nat) (start : Option Nat)
    (h : Cursor lo i start) :
    Ordered 1 lo (i + flags.length) (encode i start flags) := by
  induction flags generalizing lo i start with
  | nil =>
    cases start <;> simp [Cursor, encode, Ordered] at * <;> omega
  | cons b rest ih =>
    rw [List.length_cons, show i + (rest.length+1) = i+1 + rest.length by omega]
    cases b with
    | true =>
      rw [encode]
      apply ih
      cases start <;> simp [Cursor] at * <;> omega
    | false =>
      cases start with
      | none => exact ih lo (i+1) none (by unfold Cursor at *; omega)
      | some j =>
        simp only [Cursor] at h
        simp only [encode, Ordered]
        exact ⟨h.1, by omega, by omega, ih _ _ none (by simp [Cursor]; omega)⟩

theorem canonical_runs (flags : List Bool) :
    Ordered 1 0 flags.length (set_completed flags) := by
  simpa [set_completed] using encode_ordered flags 0 0 none (Nat.le_refl _)

theorem decode_encode (flags : List Bool) (lo i : Nat) (start : Option Nat)
    (h : Cursor lo i start) :
    decode lo (i + flags.length) (encode i start flags) =
      some (List.replicate (start.getD i - lo) false ++
            List.replicate (i - start.getD i) true ++ flags) := by
  induction flags generalizing lo i start with
  | nil =>
    cases start with
    | none => simp [encode, decode]
    | some j =>
      simp only [Cursor] at h
      simp [encode, decode, show i-1+1 = i by omega, h.1, show j ≤ i-1 by omega,
        show i-1 < i by omega]
  | cons b rest ih =>
    rw [List.length_cons, show i + (rest.length+1) = i+1 + rest.length by omega]
    cases b with
    | true =>
      have next : Cursor lo (i+1) (some (start.getD i)) := by
        cases start <;> simp [Cursor] at * <;> omega
      have l : start.getD i ≤ i := by cases start <;> simp [Cursor] at * <;> omega
      rw [encode, ih _ _ _ next]
      simp only [Option.getD_some, show i+1-start.getD i = (i-start.getD i)+1 by omega,
        List.replicate_succ', List.append_assoc, List.cons_append, List.nil_append]
    | false =>
      cases start with
      | none =>
        simp only [Cursor] at h
        rw [encode]
        simp [ih lo (i+1) none (by simp [Cursor]; omega),
          show i+1-lo = (i-lo)+1 by omega, List.replicate_succ']
      | some j =>
        simp only [Cursor] at h
        simp [encode, decode, h.1, show j ≤ i-1 by omega, show i-1 < i+1+rest.length by omega,
          show i-1+1 = i by omega, ih i (i+1) none (by simp [Cursor])]

theorem runs_roundtrip (flags : List Bool) :
    completed_flags (set_completed flags) flags.length = some flags := by
  simpa [completed_flags, set_completed] using decode_encode flags 0 0 none (Nat.le_refl _)

end BlobBeamFormal

import Std

namespace BlobBeamFormal

abbrev Width := {n : Nat // 0 < n}

/-- The exclusive stop is one past the inclusive HTTP end -/
structure Chunk where
  segment : Nat
  base : Nat
  start : Nat
  stop : Nat
  deriving DecidableEq

def Chunk.len (c : Chunk) := c.stop - c.start
def Chunk.contains (c : Chunk) (b : Nat) := c.start ≤ b ∧ b < c.stop

def pieces (k : Width) (s base x n : Nat) : List Chunk :=
  if n = 0 then [] else
    let step := min k.val n
    ⟨s, base, x, x + step⟩ :: pieces k s base (x + step) (n - step)
termination_by n
decreasing_by have := k.property; omega

def planFrom (k : Width) (s x : Nat) : List Nat → List Chunk
  | [] => []
  | n :: ns => pieces k s x x n ++ planFrom k (s+1) (x+n) ns

def plan (k : Width) := planFrom k 0 0

/-- Each head ends exactly where the tail begins -/
inductive Tiles (k : Width) : Nat → Nat → List Chunk → Prop
  | nil (x) : Tiles k x x []
  | cons {c : Chunk} {cs y} (positive : c.start < c.stop) (bounded : c.len ≤ k.val)
      (tail : Tiles k c.stop y cs) : Tiles k c.start y (c :: cs)

variable {k : Width} {x y z s base n : Nat} {cs ds : List Chunk}

theorem Tiles.append (a : Tiles k x y cs) (b : Tiles k y z ds) :
    Tiles k x z (cs ++ ds) := by
  induction a with
  | nil => exact b
  | cons p q _ ih => exact .cons p q (ih b)

theorem pieces_tiles (k : Width) (s base x n : Nat) :
    Tiles k x (x+n) (pieces k s base x n) := by
  rw [pieces]
  split
  · subst n; exact .nil _
  · have := k.property
    have h := pieces_tiles k s base (x + min k.val n) (n - min k.val n)
    rw [show x + min k.val n + (n - min k.val n) = x+n by omega] at h
    refine Tiles.cons (k := k) (c := ⟨s,base,x,x + min k.val n⟩) ?_ ?_ h
    · dsimp; omega
    · unfold Chunk.len; dsimp; omega
termination_by n
decreasing_by have := k.property; omega

theorem plan_tiles (k : Width) (s x : Nat) (ns : List Nat) :
    Tiles k x (x + ns.sum) (planFrom k s x ns) := by
  induction ns generalizing s x with
  | nil => exact .nil _
  | cons n ns ih =>
    rw [planFrom, List.sum_cons, ← Nat.add_assoc]
    exact (pieces_tiles k s x x n).append (ih _ _)

theorem contiguous (k : Width) (ns : List Nat) : Tiles k 0 ns.sum (plan k ns) := by
  simpa [plan] using plan_tiles k 0 0 ns

theorem Tiles.le (h : Tiles k x y cs) : x ≤ y := by
  induction h with
  | nil => exact Nat.le_refl _
  | cons p _ _ ih => omega

theorem Tiles.bounds (h : Tiles k x y cs) {c : Chunk} (m : c ∈ cs) :
    x ≤ c.start ∧ c.start < c.stop ∧ c.stop ≤ y ∧ c.len ≤ k.val := by
  induction h with
  | nil => simp at m
  | cons p q t ih =>
    rcases List.mem_cons.mp m with rfl | m
    · exact ⟨Nat.le_refl _, p, t.le, q⟩
    · obtain ⟨a,b,d,e⟩ := ih m
      exact ⟨by omega,b,d,e⟩

theorem Tiles.zero (h : Tiles k x y cs) : cs.length = 0 ↔ x = y := by
  cases h with
  | nil => simp
  | cons p _ t => have := t.le; simp; omega

theorem empty_iff (k : Width) (ns : List Nat) : plan k ns = [] ↔ ns.sum = 0 := by
  simpa [eq_comm] using (contiguous k ns).zero

theorem pieces_owner {x n : Nat} {c : Chunk} (m : c ∈ pieces k s base x n) :
    c.segment = s ∧ c.base = base := by
  rw [pieces] at m
  split at m
  · simp at m
  · rcases List.mem_cons.mp m with rfl | m
    · exact ⟨rfl,rfl⟩
    · exact pieces_owner m
termination_by n
decreasing_by have := k.property; omega

theorem ownerFrom {ns : List Nat} {c : Chunk} (m : c ∈ planFrom k s x ns) :
    ∃ pre n post, ns = pre ++ n :: post ∧ c.segment = s + pre.length ∧
      c.base = x + pre.sum ∧ c.base ≤ c.start ∧ c.stop ≤ c.base + n := by
  induction ns generalizing s x with
  | nil => simp [planFrom] at m
  | cons n ns ih =>
    rw [planFrom, List.mem_append] at m
    rcases m with m | m
    · obtain ⟨a,b⟩ := pieces_owner m
      obtain ⟨lo,_,hi,_⟩ := (pieces_tiles k s x x n).bounds m
      exact ⟨[], n, ns, rfl, a, b, b.symm ▸ lo, by omega⟩
    · obtain ⟨pre,l,post,rfl,a,b,d,e⟩ := ih m
      exact ⟨n::pre,l,post,rfl,by simp; omega,by simp; omega,d,e⟩

theorem segment_bounds {ns : List Nat} {c : Chunk} (m : c ∈ plan k ns) :
    ∃ pre n post, ns = pre ++ n :: post ∧ c.segment = pre.length ∧
      c.base = pre.sum ∧ c.base ≤ c.start ∧ c.start < c.stop ∧
      c.stop ≤ c.base + n ∧ c.len ≤ k.val := by
  obtain ⟨pre,n,post,e,a,b,d,f⟩ := ownerFrom m
  obtain ⟨_,p,_,q⟩ := (contiguous k ns).bounds m
  exact ⟨pre,n,post,e,by simpa using a,by simpa using b,d,p,f,q⟩

/-- A successful lookup witnesses the index bound as well as membership -/
def Hit (cs : List Chunk) (b i : Nat) :=
  ∃ c, cs[i]? = some c ∧ c.contains b

theorem Tiles.once (h : Tiles k x y cs) {b : Nat} (lo : x ≤ b) (hi : b < y) :
    ∃ i, Hit cs b i ∧ ∀ j, Hit cs b j → j = i := by
  induction h with
  | nil => omega
  | @cons c cs y p q t ih =>
    by_cases before : b < c.stop
    · refine ⟨0, ⟨c,rfl,lo,before⟩, ?_⟩
      rintro (_|j) ⟨d,e,l,_⟩
      · rfl
      · have := t.bounds (List.mem_iff_getElem?.mpr ⟨j, e⟩)
        omega
    · obtain ⟨i,⟨d,e,r⟩,u⟩ := ih (by omega) hi
      refine ⟨i+1,⟨d,e,r⟩,?_⟩
      rintro (_|j) ⟨a,f,v⟩
      · simp at f; subst a; exact False.elim (before v.2)
      · exact congrArg Nat.succ (u j ⟨a,f,v⟩)

theorem exact_once {ns : List Nat} (k : Width) {b : Nat} (h : b < ns.sum) :
    ∃ i, Hit (plan k ns) b i ∧ ∀ j, Hit (plan k ns) b j → j = i :=
  (contiguous k ns).once (Nat.zero_le b) h

theorem outside {ns : List Nat} {b : Nat} (h : ns.sum ≤ b)
    {c : Chunk} (m : c ∈ plan k ns) : ¬ c.contains b :=
  fun hit => Nat.not_lt_of_ge (Nat.le_trans ((contiguous k ns).bounds m).2.2.1 h) hit.2

/-- Only the last source may have a short final chunk -/
def Uniform (k : Width) (ns : List Nat) :=
  ∀ (pre : List Nat) n m tail, ns = pre ++ n :: m :: tail → k.val ∣ n

theorem pieces_regular {x n : Nat} (a : k.val ∣ n ∨ x+n = y)
    {c : Chunk} (m : c ∈ pieces k s base x n) :
    c.len = k.val ∨ c.stop = y := by
  rw [pieces] at m
  split at m
  · simp at m
  · have := k.property
    rcases List.mem_cons.mp m with rfl | m
    · unfold Chunk.len
      dsimp
      rcases a with a | a
      · have := Nat.le_of_dvd (by omega) a; omega
      · omega
    · refine pieces_regular ?_ m
      rcases a with a | a
      · have l := Nat.le_of_dvd (by omega) a
        rw [Nat.min_eq_left l]
        exact .inl (Nat.dvd_sub a (Nat.dvd_refl _))
      · right; omega
termination_by n
decreasing_by omega

theorem regular {ns : List Nat} (a : Uniform k ns)
    {c : Chunk} (m : c ∈ planFrom k s x ns) :
    c.len = k.val ∨ c.stop = x + ns.sum := by
  induction ns generalizing s x with
  | nil => simp [planFrom] at m
  | cons n ns ih =>
    rw [planFrom, List.mem_append] at m
    rcases m with m | m
    · refine pieces_regular ?_ m
      cases ns with
      | nil => right; simp
      | cons b bs => exact .inl (a [] n b bs rfl)
    · rw [List.sum_cons, ← Nat.add_assoc]
      apply ih _ m
      intro pre u v tail eq
      exact a (n::pre) u v tail (by rw [eq]; rfl)

theorem Tiles.index (h : Tiles k x y cs)
    (a : ∀ c ∈ cs, c.len = k.val ∨ c.stop = y)
    {i : Nat} {c : Chunk} (e : cs[i]? = some c) :
    c.start = x + i * k.val ∧ (c.len = k.val ∨ i+1 = cs.length) ∧
    (i+1 = cs.length → c.stop = y) := by
  induction h generalizing i with
  | nil => simp at e
  | @cons d ds y p q t ih =>
    have first := a d (by simp)
    have rest : ∀ c ∈ ds, c.len = k.val ∨ c.stop = y :=
      fun c m => a c (List.mem_cons_of_mem _ m)
    cases i with
    | zero =>
      simp at e; subst c
      simp only [Nat.zero_mul, Nat.add_zero, List.length_cons]
      have := t.zero
      refine ⟨trivial, ?_, ?_⟩ <;> omega
    | succ i =>
      obtain ⟨u,v,w⟩ := ih rest (i := i) e
      have l := t.bounds (List.mem_iff_getElem?.mpr ⟨i,e⟩)
      simp only [List.length_cons, Nat.succ_mul]
      unfold Chunk.len at first
      omega

theorem subtree_boundaries {ns : List Nat} (a : Uniform k ns)
    {i : Nat} {c : Chunk} (e : (plan k ns)[i]? = some c) :
    c.start = i * k.val ∧ (c.len = k.val ∨ i+1 = (plan k ns).length) ∧
    (i+1 = (plan k ns).length → c.stop = ns.sum) := by
  have r : ∀ c ∈ plan k ns, c.len = k.val ∨ c.stop = ns.sum :=
    fun c m => by simpa using regular a m
  simpa using (contiguous k ns).index r e

theorem aligned_to {ns : List Nat} (a : Uniform k ns) {align : Nat}
    (d : align ∣ k.val) {c : Chunk} (m : c ∈ plan k ns) :
    align ∣ c.start ∧ (align ∣ c.stop ∨ c.stop = ns.sum) := by
  obtain ⟨i,e⟩ := List.mem_iff_getElem?.mp m
  obtain ⟨u,v,w⟩ := subtree_boundaries a e
  have start : align ∣ c.start := u.symm ▸ Nat.dvd_mul_left_of_dvd d i
  refine ⟨start, ?_⟩
  rcases v with v | v
  · have := (contiguous k ns).bounds m
    unfold Chunk.len at v
    rw [show c.stop = c.start + k.val by omega]
    exact .inl (Nat.dvd_add start d)
  · exact .inr (w v)

theorem part_count {ns : List Nat} (a : Uniform k ns) (pos : 0 < ns.sum) :
    (plan k ns).length = (ns.sum - 1) / k.val + 1 := by
  obtain ⟨i,⟨c,e,_,hi⟩,_⟩ := exact_once (ns := ns) k (b := ns.sum - 1) (by omega)
  have m := List.mem_iff_getElem?.mpr ⟨i,e⟩
  obtain ⟨lo,p,b,q⟩ := (contiguous k ns).bounds m
  obtain ⟨u,_,_⟩ := subtree_boundaries a e
  have len : i + 1 = (plan k ns).length := by
    obtain ⟨l,rfl⟩ := List.getElem?_eq_some_iff.mp e
    by_cases last : i+1 = (plan k ns).length
    · exact last
    have f := List.getElem?_eq_getElem (l := plan k ns) (i := i+1) (by omega)
    have g := (contiguous k ns).bounds (List.mem_iff_getElem?.mpr ⟨_,f⟩)
    have j := (subtree_boundaries a f).1
    rw [Nat.succ_mul] at j
    unfold Chunk.len at q
    omega
  unfold Chunk.len at q
  rw [Nat.div_eq_of_lt_le (k := i) (by omega) (by rw [Nat.succ_mul]; omega)]
  exact len.symm

end BlobBeamFormal

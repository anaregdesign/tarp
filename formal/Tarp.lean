import Std

/-!
Executable safety model for Tarp #228. Naturals stand for encoded keys, values
and non-wrapping generations. The ordered history contains complete calls after
validation. A record models a logical change, independent of its DATA address.
-/

namespace Tarp

abbrev State := Nat → Option Nat
structure Change where
  key : Nat
  value : Option Nat
abbrev Batch := List Change
abbrev History := List Batch

def step (s : State) (m : Change) : State :=
  fun k => if k = m.key then m.value else s k

def apply (s : State) (b : Batch) : State := b.foldl step s
def replay (s : State) (h : History) : State := h.foldl apply s

theorem missingDelete (s : State) (k : Nat) (missing : s k = none) :
    step s ⟨k, none⟩ = s := by
  funext j
  by_cases e : j = k
  · subst j
    simp [step, missing]
  · simp [step, e]

theorem overwritten (s : State) (k : Nat) (a b : Option Nat) :
    step (step s ⟨k, a⟩) ⟨k, b⟩ = step s ⟨k, b⟩ := by
  funext j
  by_cases e : j = k <;> simp [step, e]

theorem replay_append (s : State) (a b : History) :
    replay s (a ++ b) = replay (replay s a) b :=
  List.foldl_append

-- Flattening never folds across calls, including two writers of the same key.
theorem group_serial (s : State) (g : History) :
    apply s g.flatten = replay s g := by
  induction g generalizing s with
  | nil => rfl
  | cons b rest ih =>
    change apply s (b ++ rest.flatten) = replay (apply s b) rest
    rw [← ih (apply s b)]
    exact List.foldl_append

theorem checkpoint_suffix (s : State) (h : History) (cut : Nat) :
    replay (replay s (h.take cut)) (h.drop cut) = replay s h := by
  rw [← replay_append, List.take_append_drop]

def existsAt (s : State) (group : History) (key : Nat) : Bool :=
  (apply s group.flatten key).isSome

theorem resolve_before_next_call (initial : State) (prior group : History) (k : Nat) :
    existsAt (replay initial prior) group k = (replay initial (prior ++ group) k).isSome := by
  rw [existsAt, group_serial, replay_append]

inductive Phase where
  | staging | dataSynced | selecting | durable | visible
  deriving DecidableEq

inductive Result where
  | notApplied | unknown | committed
  deriving DecidableEq

def outcome : Phase → Result
  | .staging | .dataSynced => .notApplied
  | .selecting => .unknown
  | .durable | .visible => .committed

-- Atomic same-directory rename and honest directory sync are assumptions.
-- The choice during selection includes a crash before the reply is observed.
def recover (old group : History) (p : Phase) (renameSurvived : Bool) : History :=
  match p with
  | .staging | .dataSynced => old
  | .selecting => if renameSurvived then old ++ group else old
  | .durable | .visible => old ++ group

theorem crash_atomic (old group : History) (p : Phase) (survived : Bool) :
    recover old group p survived = old ∨ recover old group p survived = old ++ group := by
  cases p <;> cases survived <;> simp [recover]

theorem preserves_acknowledged (acked later group : History) (p : Phase) (survived : Bool) :
    (recover (acked ++ later) group p survived).take acked.length = acked := by
  rcases crash_atomic (acked ++ later) group p survived with h | h <;>
    rw [h] <;> simp [List.append_assoc]

theorem definitive (old group : History) (p : Phase) (survived : Bool) :
    (outcome p = .committed → recover old group p survived = old ++ group) ∧
    (outcome p = .notApplied → recover old group p survived = old) := by
  cases p <;> simp [outcome, recover]

theorem unknown_both (old group : History) (p : Phase) (uncertain : outcome p = .unknown) :
    recover old group p false = old ∧ recover old group p true = old ++ group := by
  cases p <;> simp_all [outcome, recover]

def readView (s : State) (g : History) (p : Phase) : State :=
  if p = .visible then apply s g.flatten else s

theorem publish_atomic (s : State) (g : History) (p : Phase) :
    readView s g p = s ∨ readView s g p = replay s g := by
  by_cases visible : p = .visible <;> simp [readView, visible, group_serial]

-- A poisoned publisher cannot advance or acknowledge another request.
structure Publisher where
  stable : History
  healthy : Bool

def finish (db : Publisher) (g : History) (p : Phase) : Publisher × Bool :=
  if !db.healthy then (db, false)
  else if p = .visible then (⟨db.stable ++ g, true⟩, true)
  else (⟨db.stable, false⟩, false)

theorem ack_durable (db : Publisher) (g : History) (p : Phase) (survived : Bool)
    (success : (finish db g p).2 = true) :
    (finish db g p).1.stable = recover db.stable g p survived ∧
      recover db.stable g p survived = db.stable ++ g := by
  cases db with
  | mk old healthy =>
    cases healthy <;> cases p <;> simp_all [finish, recover]

theorem uncertain_stops (db : Publisher) (g next : History) (p : Phase) :
    let stopped := (finish db g .selecting).1
    finish stopped next p = (stopped, false) := by
  cases db with
  | mk old healthy => cases healthy <;> simp [finish]

-- A bad selected DATA value is distinct from an authenticated absent key.
inductive Checked (α : Type) where
  | invalid
  | verified (v : α)

def checkedRead (page : Checked (Option (Checked Nat))) : Except Unit (Option Nat) :=
  match page with
  | .verified none => .ok none
  | .verified (some (.verified v)) => .ok (some v)
  | .invalid | .verified (some .invalid) => .error ()

theorem missing_only_authenticated (page : Checked (Option (Checked Nat))) :
    checkedRead page = .ok none ↔ page = .verified none := by
  cases page with
  | invalid => simp [checkedRead]
  | verified entry =>
    cases entry with
    | none => simp [checkedRead]
    | some val => cases val <;> simp [checkedRead]

-- Only a validated checkpoint can replace the prefix. A failed check never
-- authorizes shortening selected DATA. The caller verifies DATA on fallback.
def startup (init : State) (history : History) (checkpoint : Checked State)
    (cut tailBytes budget : Nat) : State :=
  match checkpoint with
  | .invalid => replay init history
  | .verified base =>
    if tailBytes ≤ budget then replay base (history.drop cut) else replay init history

theorem startup_equivalent (s : State) (h : History) (cp : Checked State)
    (cut bytes budget : Nat)
    (sound : ∀ base, cp = .verified base → base = replay s (h.take cut)) :
    startup s h cp cut bytes budget = replay s h := by
  cases cp with
  | invalid => rfl
  | verified base =>
    rw [startup, sound base rfl, checkpoint_suffix]
    simp

-- Each retired page records the last root generation that could refer to it.
-- The sentinel "oldest" when no snapshots remain is the current generation.
def reclaim (oldest budget : Nat) (retired : List Nat) : List Nat :=
  (retired.take budget).takeWhile (fun g => decide (g < oldest))

theorem reclaim_bounded (oldest budget : Nat) (q : List Nat) :
    (reclaim oldest budget q).length ≤ budget := by
  unfold reclaim
  exact Nat.le_trans (List.takeWhile_prefix _).length_le (by rw [List.length_take]; omega)

theorem pin_safe (oldest budget : Nat) (q : List Nat) (page pin : Nat)
    (active : oldest ≤ pin) (released : page ∈ reclaim oldest budget q) :
    page < pin := by
  unfold reclaim at released
  have h := List.all_eq_true.mp List.all_takeWhile page released
  exact Nat.lt_of_lt_of_le (of_decide_eq_true h) active

theorem reclaim_progress (oldest budget x : Nat) (q : List Nat)
    (eligible : x < oldest) :
    (reclaim oldest (budget+1) (x :: q)).length > 0 := by
  simp [reclaim, eligible]

-- Compute the physical log lazily in serial order. A missing Delete can be
-- elided even if its key was present before this group began.
def elide (s : State) : Batch → Batch
  | [] => []
  | c :: rest =>
    if c.value = none ∧ s c.key = none then elide s rest
    else c :: elide (step s c) rest

theorem elision_exact (s : State) (batch : Batch) :
    apply s (elide s batch) = apply s batch := by
  induction batch generalizing s with
  | nil => rfl
  | cons c rest ih =>
    rw [elide]
    change _ = apply (step s c) rest
    split
    · next missing =>
        obtain ⟨key, v⟩ := c
        simp at missing
        rw [missing.1, missingDelete s key missing.2, ih]
    · exact ih (step s c)

theorem elided_group_serial (s : State) (g : History) :
    apply s (elide s g.flatten) = replay s g := by
  rw [elision_exact, group_serial]

-- A strict batch rejects atomically on any absent required key. The following
-- caller sees only the effects of the earlier successful requests.
structure Request where
  requireLive : List Nat
  batch : Batch

def accept (s : State) (r : Request) : Batch :=
  if r.requireLive.all (fun k => (s k).isSome) then r.batch else []

theorem strict_reject (s : State) (r : Request) (k : Nat)
    (required : k ∈ r.requireLive) (absent : s k = none) :
    accept s r = [] := by
  rw [accept]
  split
  · next h =>
      have live := List.all_eq_true.mp h k required
      simp [absent] at live
  · rfl

def resolve (s : State) : List Request → History
  | [] => []
  | r :: rs =>
    let b := accept s r
    b :: resolve (apply s b) rs

theorem reject_no_effect (s : State) (r : Request) (rest : List Request)
    (k : Nat) (required : k ∈ r.requireLive) (absent : s k = none) :
    replay s (resolve s (r :: rest)) = replay s (resolve s rest) := by
  rw [resolve, strict_reject s r k required absent]
  rfl

-- Reclamation can pause at every slice boundary without skipping a page.
theorem retirement_continuation (oldest budget : Nat) (q : List Nat) :
    let done := reclaim oldest budget q
    done ++ q.drop done.length = q := by
  have initial : (reclaim oldest budget q).IsPrefix q :=
    (List.takeWhile_prefix _).trans (List.take_prefix _ _)
  generalize reclaim oldest budget q = result at *
  obtain ⟨rest, rfl⟩ := initial
  simp

end Tarp

/-!
Tarp #233. The anchor selects one catalog and active DATA identity. The
independent end selector on that inode is mandatory while this mode is active.
An extent's expected bytes stand for their exact length and a sound digest.
The executable model uses equality in place of collision resistance. Neither
a valid CRC on the final record nor the file size is a publication witness.
-/
namespace Tarp.SingleSync

abbrev Bytes := List Nat

-- A pre-commit torn append and a post-acknowledgment truncation can be the
-- same observable file. A rule required to discard the first must also discard
-- the second if the only witness is the byte stream itself.
theorem ambiguous_tail (old suffix : Bytes) (n : Nat) (partialTail : n < suffix.length) :
    ¬ ∃ choose : Bytes → Option Bytes,
        choose (old ++ suffix.take n) = some old ∧
        (choose ((old ++ suffix).take (old.length + n)) = none ∨
         choose ((old ++ suffix).take (old.length + n)) = some (old ++ suffix)) := by
  rintro ⟨choose, drop, reject⟩
  rw [List.take_append, List.take_of_length_le (by omega)] at reject
  simp [drop] at reject
  simp [reject] at partialTail

structure Boundary where
  root : Nat  -- database, active ID, MANIFEST ID and MANIFEST digest
  generation : Nat
  sequence : Nat
  size : Nat
  deriving DecidableEq

-- Equal only at activation. Every later group has at least one record.
def fits (a h : Boundary) : Prop :=
  a = h ∨ (a.root = h.root ∧ a.generation < h.generation ∧
    a.sequence < h.sequence ∧ a.size < h.size)

instance (a h : Boundary) : Decidable (fits a h) := by unfold fits; infer_instance

theorem fits_trans {a h k : Boundary} (base : fits a h) (step : fits h k) :
    fits a k := by
  rcases base with rfl | ⟨same, g, s, n⟩
  · exact step
  rcases step with rfl | ⟨same', g', s', n'⟩
  · exact Or.inr ⟨same, g, s, n⟩
  exact Or.inr ⟨same.trans same', Nat.lt_trans g g', Nat.lt_trans s s', Nat.lt_trans n n'⟩

structure Extent where
  boundary : Boundary
  expected : Bytes
  deriving DecidableEq

structure Disk where
  selector : Option Extent  -- none covers absent or damaged metadata
  data : Bytes

def inspect (anchor : Boundary) (disk : Disk) : Option Extent :=
  match disk.selector with
  | none => none
  | some h =>
    if fits anchor h.boundary ∧ h.boundary.size = h.expected.length ∧
        disk.data.take h.boundary.size = h.expected then
      some h
    else none

theorem checked {a : Boundary} {d : Disk} {h : Extent} :
    inspect a d = some h ↔ d.selector = some h ∧ fits a h.boundary ∧
      h.boundary.size = h.expected.length ∧ d.data.take h.boundary.size = h.expected := by
  obtain ⟨sel, bytes⟩ := d
  cases sel with
  | none => simp [inspect]
  | some e =>
    simp only [inspect, Option.some.injEq]
    split
    · next ok =>
        simp only [Option.some.injEq]
        constructor
        · rintro rfl
          exact ⟨rfl, ok⟩
        · exact And.left
    · next bad =>
        constructor
        · intro impossible
          contradiction
        · rintro ⟨rfl, ok⟩
          contradiction

theorem selected_damage (a : Boundary) (h : Extent) (bytes : Bytes)
    (bad : bytes.take h.boundary.size ≠ h.expected) :
    inspect a ⟨some h, bytes⟩ = none := by
  simp [inspect, bad]

theorem invalid_selector (a : Boundary) (bytes : Bytes) :
    inspect a ⟨none, bytes⟩ = none := rfl

theorem trim_only_after_validation {a : Boundary} {d : Disk} {h : Extent}
    (ok : inspect a d = some h) (tail : Bytes) :
    inspect a ⟨d.selector, d.data.take h.boundary.size ++ tail⟩ = some h := by
  obtain ⟨sel, fit, len, data⟩ := checked.mp ok
  apply checked.mpr
  exact ⟨sel, fit, len, by rw [data, len]; simp⟩

-- Honest sync protects the complete selected prefix, and a later attempted
-- replacement cannot resurrect earlier metadata. No atomicity of a DATA
-- transfer or of an interrupted selector update is used for safety.
inductive Stage where
  | appending | selecting | synced | visible
  deriving DecidableEq

def outcome : Stage → Result
  | .appending => .notApplied
  | .selecting => .unknown
  | .synced | .visible => .committed

def possible (old fresh : Extent) (s : Stage) (selector : Option Extent) : Prop :=
  match s with
  | .appending => selector = some old ∨ selector = none
  | .selecting => selector = some old ∨ selector = some fresh ∨ selector = none
  | .synced | .visible => selector = some fresh ∨ selector = none

theorem whole_group {a : Boundary} {old fresh h : Extent} {d : Disk} {s : Stage}
    (allowed : possible old fresh s d.selector) (opened : inspect a d = some h) :
    (h = old ∨ h = fresh) ∧ (outcome s = .committed → h = fresh) ∧
      (outcome s = .notApplied → h = old) := by
  rw [(checked.mp opened).1] at allowed
  cases s <;> simp_all [possible, outcome]

-- After a successful earlier group its bytes remain a prefix of every
-- accepted recovery, even during an unrelated interrupted publication.
theorem preserves_prefix {a : Boundary} {old fresh h : Extent} {d : Disk} {s : Stage}
    (extendsOld : old.expected.IsPrefix fresh.expected)
    (allowed : possible old fresh s d.selector) (opened : inspect a d = some h) :
    old.expected.IsPrefix h.expected := by
  rcases (whole_group allowed opened).1 with rfl | rfl
  · exact List.prefix_refl _
  · exact extendsOld

-- The stronger ordering requirement for uninterrupted service after a cut:
-- a valid persisted choice implies its matching DATA has arrived in full.
def complete (a : Boundary) (h : Extent) (bytes : Bytes) : Prop :=
  fits a h.boundary ∧ h.boundary.size = h.expected.length ∧ h.expected.IsPrefix bytes

theorem open_complete {a : Boundary} {h : Extent} {bytes : Bytes}
    (ordered : complete a h bytes) : inspect a ⟨some h, bytes⟩ = some h := by
  obtain ⟨fit, len, tail, rfl⟩ := ordered
  exact checked.mpr ⟨rfl, fit, len, by simp [len]⟩

-- Counterexample to unconditional automatic restart. The new selector alone
-- can reach storage first. Returning the valid anchor would also lose an
-- acknowledged group in a second execution with subsequent DATA loss.
theorem ahead_fails_closed (a : Boundary) (old fresh : Extent)
    (grows : old.expected.length < fresh.expected.length) :
    inspect a ⟨some fresh, old.expected⟩ = none := by
  apply selected_damage
  intro eq
  have len := congrArg List.length eq
  rw [List.length_take] at len
  omega

-- A snapshot pinned at the prior end reads precisely that prefix, regardless
-- of how much of a later append has reached memory or storage.
theorem pin_unchanged (pinned later pending : Bytes) :
    ((pinned ++ later) ++ pending).take pinned.length = pinned := by
  simp [List.append_assoc]

-- Reuse the writer gate and publication code, with no dataSynced phase
-- between the selector attempt and its confirming file sync.
def gateStage : Stage → Phase
  | .appending => .staging
  | .selecting => .selecting
  | .synced => .durable
  | .visible => .visible

theorem failed_attempt_fences (db : Publisher) (g next : History) (s t : Stage)
    (failed : s ≠ .visible) :
    let stopped := (finish db g (gateStage s)).1
    finish stopped next (gateStage t) = (stopped, false) := by
  obtain ⟨old, healthy⟩ := db
  cases healthy <;> cases s <;> simp_all [finish, gateStage]

theorem acknowledged_group (db : Publisher) (g : History) (state : State)
    {a : Boundary} {old fresh h : Extent} {d : Disk} {s : Stage}
    (success : (finish db g (gateStage s)).2 = true)
    (allowed : possible old fresh s d.selector) (opened : inspect a d = some h) :
    h = fresh ∧
    replay state (finish db g (gateStage s)).1.stable =
      apply (replay state db.stable) (elide (replay state db.stable) g.flatten) := by
  have committed : outcome s = .committed := by
    obtain ⟨before, healthy⟩ := db
    cases healthy <;> cases s <;> simp_all [finish, gateStage, outcome]
  have r := ack_durable db g _ false success
  exact ⟨(whole_group allowed opened).2.1 committed,
    by rw [r.1, r.2, replay_append, elided_group_serial]⟩


-- The marker itself chooses the validation algorithm. Publishing a new
-- catalog returns to the ordinary protocol. A failure to access a required
-- selector cannot be handled as a portable open of the marker's lower bound.
inductive Mode where
  | portable | anchored
  deriving DecidableEq

def resolveMarker (mode : Mode) (eligible : Bool) (anchor : Extent) (d : Disk) :
    Option Extent :=
  match mode with
  | .portable => inspect anchor.boundary ⟨some anchor, d.data⟩
  | .anchored => if eligible then inspect anchor.boundary d else none

theorem no_fallback (a : Extent) (d : Disk) (enabled : Bool)
    (blocked : enabled = false ∨ inspect a.boundary d = none) :
    resolveMarker .anchored enabled a d = none := by
  rcases blocked with rfl | invalid <;> simp [resolveMarker, *]

-- During activation the candidate bytes are synced before the directory
-- rename. Either persistent name can therefore be opened after a cut.
theorem activation_cut (old fresh : Extent) (tail : Bytes) (mode : Mode)
    (previous : old.expected.IsPrefix fresh.expected)
    (size : old.boundary.size = old.expected.length)
    (newSize : fresh.boundary.size = fresh.expected.length) :
    let disk : Disk := ⟨some fresh, fresh.expected ++ tail⟩
    resolveMarker mode true (if mode = .portable then old else fresh) disk =
      some (if mode = .portable then old else fresh) := by
  cases mode with
  | portable =>
    exact open_complete ⟨Or.inl rfl, size, previous.trans (List.prefix_append _ _)⟩
  | anchored =>
    exact open_complete ⟨Or.inl rfl, newSize, List.prefix_append _ _⟩

-- Model only ordinary publications which reach all required barriers.
-- Each has one file sync and, unless already anchored, one directory sync.
-- The selector contains a 128-byte frontier, a SHA-256 digest and CRC32C.
def charge (enabled : Bool) (mode : Mode) : Nat × Nat :=
  if enabled then (if mode = .anchored then 1 else 2, 128 + 32 + 4)
  else (2, 0)

theorem bounded_metadata (enabled : Bool) (mode : Mode) :
    (charge enabled mode).2 ≤ 164 ∧
    ((charge enabled mode).1 = 1 ↔ enabled = true ∧ mode = .anchored) := by
  cases enabled <;> cases mode <;> decide

end Tarp.SingleSync

/-!
#235. Per-caller results after FIFO resolution on the portable path.
Inputs have passed shape and size validation. Strict and mixed Delete keys
are distinct within a call. The touched set contains only staged records,
even if a later call restores a key to its original value.
-/
namespace Tarp.Group

inductive Call where
  | puts (keys : List Nat)
  | strict (keys : List Nat)
  | mixed (records : Batch)

structure Pending where
  records : Batch
  dependent : Bool
  missing : Option Nat

def deletes (keys : List Nat) : Request :=
  ⟨keys, keys.map fun k => ⟨k, none⟩⟩

def prepare (s : State) (touched : List Nat) : Call → Pending
  | .puts keys => ⟨keys.map (fun k => ⟨k, some 1⟩), false, none⟩
  | .strict keys =>
    let live := fun k => (s k).isSome
    let n := (keys.takeWhile live).length
    -- Stop consulting membership at and including the first missing key.
    ⟨accept s (deletes keys), (keys.take (n+1)).any touched.contains,
      if keys.all live then none else some n⟩
  | .mixed records =>
    ⟨elide s records, records.any (fun r => r.value.isNone && touched.contains r.key), none⟩

def plan (s : State) (touched : List Nat) : List Call → List Pending
  | [] => []
  | c :: cs =>
    let r := prepare s touched c
    r :: plan (apply s r.records) (r.records.map Change.key ++ touched) cs

theorem one_result_per_call (s : State) (touched : List Nat) (cs : List Call) :
    (plan s touched cs).length = cs.length := by
  induction cs generalizing s touched with
  | nil => rfl
  | cons _ _ ih => simp [plan, ih]

theorem strict_failure_atomic (s : State) (touched ks : List Nat) (k : Nat)
    (required : k ∈ ks) (absent : s k = none) (rest : List Call) :
    (prepare s touched (.strict ks)).records = [] ∧
    (plan s touched (.strict ks :: rest)).tail = plan s touched rest := by
  have h : (prepare s touched (.strict ks)).records = [] :=
    strict_reject s (deletes ks) k required absent
  exact ⟨h, by simp [plan, h, apply]⟩

theorem mixed_effect (s : State) (touched : List Nat) (records : Batch) :
    apply s (prepare s touched (.mixed records)).records = apply s records :=
  elision_exact s records

inductive Reply where
  | success
  | missing (index : Nat)
  | failure (own : Result) (predecessor : Option Result)
  deriving DecidableEq

def report (p : Phase) (r : Pending) : Reply :=
  if p = .visible ∨ (r.records.isEmpty ∧ !r.dependent) then
    match r.missing with
    | none => .success
    | some i => .missing i
  else if r.records.isEmpty then .failure .notApplied (some (outcome p))
  else .failure (outcome p) none

def reconcileOwn : Reply → Bool
  | .failure .unknown _ => true
  | _ => false

def matchesUncertain : Reply → Bool
  | .failure outer inner => decide (outer = .unknown ∨ inner = some .unknown)
  | _ => false

theorem independent_result (p : Phase) (miss : Option Nat) :
    report p ⟨[], false, miss⟩ = report .visible ⟨[], false, miss⟩ := by
  simp [report]

theorem dependent_failure (p : Phase) (failed : p ≠ .visible) (miss : Option Nat) :
    report p ⟨[], true, miss⟩ = .failure .notApplied (some (outcome p)) := by
  simp [report, failed]

theorem reconcile_iff_participant (p : Phase) (r : Pending) :
    reconcileOwn (report p r) = true ↔ r.records ≠ [] ∧ outcome p = .unknown := by
  obtain ⟨records, dep, miss⟩ := r
  cases p <;> cases records <;> cases dep <;> cases miss <;>
    simp [report, reconcileOwn, outcome]

theorem dependent_selection (miss : Option Nat) (old group : History) :
    let r := report .selecting ⟨[], true, miss⟩
    matchesUncertain r = true ∧ reconcileOwn r = false ∧
      recover old group .selecting false = old ∧
      recover old group .selecting true = old ++ group :=
  ⟨rfl, rfl, rfl, rfl⟩

-- The last strict and mixed calls both consult an earlier staged tombstone.
example : (plan (fun _ => none) []
    [.puts [1], .strict [3,1], .strict [1,3], .strict [1], .strict [1],
     .mixed [⟨1,none⟩]]).map (report .selecting) =
    [.failure .unknown none, .missing 0, .failure .notApplied (some .unknown),
     .failure .unknown none, .failure .notApplied (some .unknown),
     .failure .notApplied (some .unknown)] := by decide

end Tarp.Group

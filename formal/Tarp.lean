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

end Tarp

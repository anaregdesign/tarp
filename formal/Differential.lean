import Lean
import Tarp

open Lean Tarp Tarp.Group

-- Key 0 is the gate written by the preceding group. All writes use a
-- single fixed value. The committed gate is deliberately larger in Go.
private def base : History := [[⟨0, some 1⟩]]
private def empty : State := fun _ => none

private def traces : List (List Call) := [
  [.puts [1], .puts [2,4], .strict [3], .strict [1], .strict [1]],
  [.puts [1], .strict [0,3,1], .strict [1,3], .strict [1],
   .mixed [⟨1,none⟩], .mixed [⟨3,none⟩], .strict [0]],
  [.strict [0], .mixed [⟨0,none⟩,⟨2,some 1⟩], .strict [2,0],
   .strict [0], .puts [1], .mixed [⟨3,none⟩,⟨0,none⟩], .strict [4,1]]
]

private def cuts : List (String × Phase × Bool) := [
  ("data.write:before",.staging,false), ("data.write:after",.staging,false),
  ("data.sync:before",.staging,false), ("data.sync:after",.staging,false),
  ("current.open:before",.dataSynced,false), ("current.open:after",.dataSynced,false),
  ("current.rename:before",.selecting,false), ("current.rename:after",.selecting,true),
  ("current.dirsync:before",.selecting,true), ("current.dirsync:after",.selecting,true),
  ("success",.visible,true)]

private def request (c : Call) : Json :=
  let (op, keys, puts) : String × List Nat × List Bool := match c with
    | .puts ks => ("put", ks, [])
    | .strict ks => ("strict", ks, [])
    | .mixed rs => ("mixed", rs.map Change.key, rs.map (·.value.isSome))
  Json.mkObj [("op",toJson op),("keys",toJson keys),("puts",toJson puts)]

private def showResult : Result → String
  | .notApplied => "not-applied"
  | .unknown => "unknown"
  | .committed => "committed"

private def response (r : Reply) : Json :=
  let (kind, cause) : String × Option String := match r with
    | .success => ("success", none)
    | .missing i => (s!"missing-{i}", none)
    | .failure outer inner => (showResult outer, inner.map showResult)
  Json.mkObj [("kind",toJson kind), ("predecessor",toJson cause),
    ("uncertain",toJson (matchesUncertain r))]

def main : IO Unit := do
  let mut cases := #[]
  for calls in traces do
    let resolved := plan (replay empty base) [] calls
    let group := resolved.map Pending.records
    for (point, phase, survived) in cuts do
      let after := replay empty (recover base group phase survived)
      let healthy := (finish ⟨base,true⟩ group phase).1.healthy
      cases := cases.push (Json.mkObj [
        ("hook",toJson point), ("requests",toJson (calls.map request)),
        ("replies",toJson (resolved.map fun r => response (report phase r))),
        ("healthy",toJson healthy),
        ("live",toJson ((List.range 5).map fun key => (after key).isSome))])
  IO.println (toJson cases).compress

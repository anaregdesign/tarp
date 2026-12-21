# Durable groups and bounded maintenance

This specification for [issue #228](https://github.com/anaregdesign/tarp/issues/228)
extends the [durability contract](durability.md). It applies to one exclusively
owned DB and its concurrent goroutines. The DB owns local ordered keys,
snapshots, cache, checkpoint validation and physical reclamation. Clients own
replication, transaction outcomes, log retention and messaging. A client can
defer submitting an Apply. Once submitted, the same durable contract applies
to every client. No asynchronous acknowledgment or sync bypass is available.

## Serialization and acknowledgment

A group consists of a FIFO prefix of ready calls. An idle writer starts
immediately. No timer waits for peers. Bound the pending queue, requests per
group, record count and combined encoded size. A single legal batch always
fits on its own. ApplyStaged retains its own publication. Backpressure can
delay admission. Size checks, codecs and application callbacks belong outside
the queue lock. Callers retain immutable inputs until their own returns.

Validate each call independently and retain its API's duplicate handling,
missing-key result and original input positions. Apply folds only within that
call. A later Delete observes preceding operations in the group. Nothing
from a rejected call changes the next call's input. No-op calls add no DATA
records. Preserve consecutive sequence assignment for surviving records,
including repeated writes to a hot key. All calls in the group overlap in
real time. One publication in FIFO order can therefore linearize them
together. A competing read sees the old or new state. A pinned snapshot
retains its old state. A subsequent successful call starts from the new
state. Count logical write commits separately from physical publications.

The ordinary portable path appends each surviving record in order, syncs
DATA once, renames the CURRENT marker and syncs the marker directory once.
Rotation also syncs the new MANIFEST and its containing directory. Make
the in-memory index visible only after stable publication. A single sync
per group is a target conditional on a proven storage primitive and
power-cut qualification that distinguish an incomplete write from corruption
of an acknowledged group. No currently supported stack establishes this.
The [experimental Linux path](single-sync.md) requires an explicit storage
ordering declaration and remains unqualified. A checksum failure alone never
justifies shortening a selected prefix.

| Last completed boundary | Allowed on recovery | Error outcome for participating mutations |
| --- | --- | --- |
| Validation, staging, or DATA sync before rename | Prior frontier | NotApplied |
| Rename attempted, successful marker directory sync unconfirmed | Prior or complete new frontier | Unknown |
| Marker directory sync confirmed, memory or reply incomplete | Complete new frontier | Committed |
| Memory publication and success reply | Complete new frontier | Success |

Do not advance through an uncertain frontier. Fail the handle before
releasing the writer gate and require reopen. Keep a rejected call's result
independent of an unrelated group failure. Results derived from speculative
changes must never escape as definitive successes if publication fails.
A no-op is not a durability witness for an earlier uncertain call.

## Recovery and checking

The normal B+tree open selects an authenticated INDEX and verifies the
selected layout, headers and required DATA changes. Bound the changed DATA
replay before admitting that path. Verify each INDEX page and DATA record
before using it. An unchecked location can conceal damage until first use
or inspection. Do not turn a failed check into a missing key.

An unusable optional index, missing checkpoint or excessive tail requires
explicitly reported reconstruction from authoritative DATA. Full validation
remains available. Startup through reconstruction is proportional to retained
DATA. Even indexed startup includes catalog and header work proportional to
segment count. Neither path silently rolls back an invalid CURRENT, a bad
selected catalog or corrupted committed DATA. Isolate a damaged source or stop
the handle according to the [failure contract](durability.md). Keep backup
verification independent of a live index. Provide cancellable online scrubbing
of a pinned cut, with bounded buffers, no writer gate over the scan and an
explicit result. Background inspection must yield to foreground operations.

## Reclamation

A retired B+tree page generation must precede every active root generation
before its page ID can be reused. Bound per-writer work on deferred page
reclamation after long snapshots. Do not copy an unbounded queue suffix
under the writer gate. Keep bookkeeping spillable and reclaim empty chunks.
Process old files in bounded groups. Retain files while selected, referenced
or pinned. Account for pressure and provide space for continued reclamation.
A single large batch can still require work proportional to its own records.
A pinned workload can keep sources indefinitely. Eventual recovery of space
requires release of pins, fair scheduling and sufficient maintenance capacity.

## Evidence and limits

Run `cd formal && lake build` with the pinned Lean release.
[Tarp.lean](../formal/Tarp.lean) verifies grouped replay, crash frontiers,
acknowledgment, fail-stop, checkpoint equivalence, authenticated absence,
and bounded generation-safe reclamation. It assumes atomic rename and honest
sync, sound validation, ordered complete requests and non-wrapping counters.
Go tests must establish that the implementation follows those assumptions.
The model does not prove syscall behavior, cryptography, performance or
progress under resource exhaustion.

Check both index backends, overlapping keys, validation failures, cancellation,
rotation, shutdown, competing compaction, interrupted recovery, damaged
selected tails, ENOSPC and uncertain publication. Test the exact candidate
on a disposable VM against an external acknowledgment ledger before making
power-loss claims. Include failure during recovery and checkpoint replacement.
Apply the [qualification procedure](qualification.md). Prior revision
results do not transfer.

Record logical calls per publication, physical syncs, admitted bytes, actual
writes, writer wait, p99 and p99.9, pinned and reclaimed bytes, and startup
DATA reads. Compare a lone writer and concurrent arrivals, hot and separate
keys, fixed-key overwrite and create/delete churn over at least six collection
cycles. Report generated traffic, resource limits, residual debt and failures.
The [20–50 TB campaign](https://github.com/anaregdesign/tarp/issues/195)
is separate. Benchmarks establish performance independently of proofs.

## Individual results in a failed group

For [#235](https://github.com/anaregdesign/tarp/issues/235), the first
`*OpError` returned by `errors.As` describes the caller's own publication.
The DB's health and any error on a predecessor are separate observations.
See the [FIFO group terminology](terminology.md#fifo-group-results).

| Resolved call | Publication succeeds | Publication fails before rename | Rename outcome is uncertain |
| --- | --- | --- | --- |
| Contributes records | Success | NotApplied | Unknown |
| Independent strict rejection or mixed no-op | Missing key or success | Same | Same |
| Rejection or no-op that consulted staged membership | Missing key or success | NotApplied wrapping NotApplied | NotApplied wrapping Unknown |

For example, queue Put(a), BatchPut(b), Delete(absent), Delete(a), Delete(a).
The third call fails independently. The fifth observes the staged deletion
by the fourth call. If the marker rename fails, the fifth receives
`NotApplied` at `group-predecessor`. Its cause matches
`ErrCommitUncertain` because the earlier writes may have published.
Reopen the stopped DB and reconcile the participating writes. The fifth
call made no change. Re-evaluate membership after recovery before deciding
whether that operation is still wanted.

The [executable model](../formal/Tarp.lean) tracks only membership checks
through the first missing strict key. A rejected batch contributes neither
records nor staged membership (`Tarp.Group.strict_failure_atomic`).
`Tarp.Group.reconcile_iff_participant` characterizes which calls need their
own writes reconciled. `Tarp.Group.dependent_selection` permits either
complete recovered frontier despite the caller's definitive outer result.

From the repository root, run `(cd formal && lake build)` followed by
`sh formal/verify-differential.sh`. CI compares 33 histories, combining
three deterministic FIFO groups with ten injected I/O failures and one
success per group. It checks each caller, the wrapped outcome, the injected
cause, handle health and values after reopen. The model starts after input
validation and normalization, with nonempty publishing groups and no size
failure. The test uses ordered goroutines and ordinary portable publication
on the local filesystem. It does not qualify physical power loss, arbitrary
interleavings or the experimental single-sync protocol.

# Single-sync publication on ordered storage

[Issue #233](https://github.com/anaregdesign/tarp/issues/233) defines an
experimental Linux implementation of the [group contract](bounded-durability.md).
It preserves synchronous acknowledgment. It has no power-cut qualification.
The ordinary build continues to use two barriers per nonrotating group.

## Eligibility and storage contract

On Linux amd64 and arm64, build with `-tags tarpsinglesync` and set
`TARP_SINGLE_SYNC_MEDIA=ordered-xattr` for the process before opening the DB.
The declaration asserts the following properties of the actual filesystem,
mount, kernel, device and cache configuration. Merely allowing extended
attributes does not establish them.

* The [portable assumptions](durability.md#support-boundary) hold. A file
  sync on the open active DATA descriptor persists its previously written
  contents, length and user extended attribute together before reporting
  success. Later crashes cannot roll them back to an older consistent state.
* Replacing that attribute recovers either the previous complete value or
  the new complete value. For automatic restart after an interruption,
  persistence of the new value must imply persistence of all DATA bytes
  through its end. This ordering is needed **before** the sync returns as well.
  A failed storage operation can require offline intervention.
* Appending past the committed end cannot damage earlier bytes. Checksum and
  digest validation is sound for the faults considered. Storage that lies
  about flush, replays old valid metadata or forges a consistent image is
  outside the model, as it is for the directory marker.

The declaration is an operator assertion. No generic Linux, ext4, overlay,
Docker or virtual disk qualification is inferred. Use this mode for isolated
evaluation pending independent qualification. Keep both settings for reopen.
An opener without them rejects the anchored format as unsupported. Copying
only live file contents can lose the required attribute. Use Tarp backup and
restore to transfer a database across storage stacks. The portable backup
records the resolved frontier and its exact DATA prefix.

## Selection and publication

CURRENT continues to select exactly one catalog and active file. An ordinary
marker selects the complete frontier. A `TARPSYNC` marker selects an immutable
lower bound and requires the end selector in `user.tarp.frontier` on the
corresponding DATA inode. See the [binary layout](format.md#active-end-selector).
Only that selector can advance the end without changing the catalog. Every
catalog publication, including a rotation or staged append, resolves the latest
end under the writer gate, publishes a complete ordinary marker with both
portable barriers and leaves any previous attribute unselected.

For a group with surviving records, stage the index and append the same dense
records under the same writer gate. Check health before attempting selection.
Compute the active prefix digest from the running SHA-256. The selector holds
the resulting frontier and digest. Its encoded size is 164 bytes, independent
of history and group size. Reserve space for allocation of filesystem metadata
as well as DATA. There is no full-prefix read on the foreground append path.

* **Activation** follows an ordinary marker. Set the attribute on the active
  file, sync that file, then durably publish the new anchored marker by
  rename and directory sync. Until rename the attribute is unreachable.
  Both possible marker choices are safe after an interrupted rename.
* **Steady state** replaces the required attribute on that same descriptor,
  then syncs the active file once. There is no marker rename or directory sync.
  Memory publication, accounting and success replies follow this barrier.
  The group has a single outcome. A pinned Snapshot or backup keeps its
  prior root and exact prefix. No mutable selector is read to extend the cut.
* **Reactivation** after catalog publication uses the activation protocol
  again. A pre-existing attribute on an ordinary active file has no authority.
  Its replacement becomes authoritative only through the anchored rename.
  An offline reader or online repair may never combine an old anchor with a
  selector for a different catalog. Serialize root inspection with publication.

| Last boundary on an already anchored file | Allowed selection after interruption | Failure outcome |
| --- | --- | --- |
| Before selector attempt | Previous end | NotApplied |
| Selector attempted, sync unconfirmed | Previous or complete new group, or stop if damage is detected | Unknown |
| File sync confirmed | Complete new group, or stop if damage is detected | Committed |
| Memory published and success delivered | Complete new group, or stop if damage is detected | Success |

For activation the portable outcomes still apply. Fail the handle on an I/O
failure before releasing the writer gate. A selector replacement error has
unknown outcome even if the old bytes look valid in memory. No later writer
may start from that uncertain end. Do not retry an uncertain write blindly.

## Recovery and counterexamples

Decode the single selected marker. If anchored, require the exact selector
size, checksums, matching UUID, active ID and catalog identity. Its generation,
sequence and end must all equal the lower bound or all strictly increase.
Validate the exact selected DATA extent, dense sequence and active prefix
digest in both full and indexed recovery. Stabilize a validated choice by
syncing the active file and CURRENT directory before any tail truncation or
retirement. A recovery sync failure prevents opening. A second recovery
after truncation revalidates the same extent. Do not scan backwards, select
a different slot, drop a checksum-invalid record or clear the attribute.
Missing or invalid evidence is corruption. Preserve unrelated I/O errors.

For a previously selected prefix P and group G, both of these histories can
produce the file P followed by the first k bytes of G, where k is less than
the length of G.

1. Power fails during the append, before the caller receives success.
2. An acknowledged complete G subsequently loses its last bytes.

An algorithm that observes only that file and discards the first tail must
also lose the acknowledged group in the second history. The independent
selector distinguishes them. A valid old selector allows discarding only its
unselected suffix. A valid new selector requires all of G. If storage can
persist that new selector before G, even an interrupted append can require a
fail-closed open. A selector rolled back to an older valid value after a
successful sync would defeat this scheme, which is why the media contract
excludes that failure.

## Verification boundary

The `Tarp.SingleSync` namespace in [Tarp.lean](../formal/Tarp.lean) checks
the ambiguity example, activation cuts, mandatory selector, strict monotonic
bounds, successful and uncertain publication, prefix retention, repeated
recovery, pinned bytes, failure fencing and fixed encoded selector cost.
The model abstracts the checksums, physical I/O, gate and previously verified
record encoding. It assumes no old valid selector can reappear after a
successful sync. It cannot establish filesystem ordering, allocation cost,
Go implementation correctness or throughput.

Exercise both build modes, concurrent groups, catalog transitions, backups,
injected errors and interrupted reopen. Before any durability claim, extend
the [isolated VM campaign](qualification.md) with cuts around attribute
replacement, file sync, activation, recovery and repeated cold boots. Use an
external acknowledgment ledger, check data integrity and count failures to
open. Any cut that requires manual intervention disproves automatic recovery
on that stack. Record the exact build, storage setup, successful calls,
barriers, tail latency and allocation pressure independently of the proofs.

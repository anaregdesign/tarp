# Durability, concurrency, and operational contract

## Support boundary

Revision `d89f7b8` passed the extended whole-VM phase matrix:
1,168 engine cuts and separate cold boots across Go 1.26.11 and 1.27.4,
including dedicated batch, automatic-cleaner/repacking, ordered-checkpoint,
INDEX, interrupted repair, and real DATA/checkpoint/private-pager ENOSPC cases.
The [qualification record](qualification-v1-candidate.md) binds those results
to the source, raw archives and precisely tested virtual stack. Merging this
record does not transfer the results to the integrated `main` revision.
All 15 guest package race suites and at least 10,000 guided decoder fuzz
executions passed on each Go family. The durability gate passed for the
recorded stack only; this does not authorize a release or qualify physical
devices, other storage stacks, or automatic-maintenance ENOSPC.
Interrupted DATA repair cases explicitly retry file-only repair before Open;
they do not establish automatic healing by Full Open.

The historical qualification below belongs to the previous storage
implementation. Its frozen source fingerprint and run links are in the
[execution matrix](qualification.md#final-selected-target-execution-matrix).

That qualification passed on revision
[`347a1a1`](https://github.com/anaregdesign/tarp/commit/347a1a1f53be13100a8c83da7378b9af26e4657c)
with Go 1.26.11/1.27.4, Ubuntu 24.04.5 amd64, kernel 6.8.0-147-generic,
local guest ext4 `data=ordered` with normal journaling/barriers and no DAX,
QEMU 8.2.2 and an honest-flush volatile NBD block model.
The external controller performed 328 phase cuts and two post-exhaustion cuts,
waited for NBD EOF, discarded any RAM overlay, and verified file-only recovery/
captured backups. All 330 engine cuts recorded zero dirty NBD overlay bytes;
they still abruptly lost the complete guest CPU/RAM, including its page cache.
The separate raw-device controls actually discarded 4,096 overlay-page bytes:
flushed A survived and unflushed B was absent. Observed guest FUA traffic was zero.
The recorded image/kernel hashes, exact features/mounts, storage parameters,
source fingerprint and raw witnesses define this experimental boundary.
NBD here backs a guest block device; it is not a network filesystem.

Each qualification applies to its revision and precisely tested virtual stack. A physical
deployment must satisfy the same documented filesystem/sync and honest-flush
assumptions; no firmware/cache certification is inferred from a VM result.
Additional kernels/filesystems/storage configurations require separate evidence.

Native macOS ordinary tests, hosted Linux amd64 CI, and Linux arm64
Docker/LinuxKit overlayfs tests are development/functional evidence only.
They do not establish that production target's crash guarantees.
No XFS, NFS/SMB, FUSE, overlayfs, tmpfs, DAX,
barrier-disabled filesystem, or generic-all-Linux power-loss guarantee is made.
Device failure/loss and lying flush implementations are excluded. Checksums
detect accidental corruption; they do not repair lost hardware or authenticate
data. Files alone are the engine's recovery source.

The initial Go support policy is the latest officially supported patches of Go 1.26 and
1.27, with a `go 1.26.0` module minimum and no forced `toolchain` directive.
Observed validation patches are 1.26.11 and 1.27.4. Advance the policy with Go
support rather than interpreting those patches as permanently supported.
Automated CI intentionally covers only Linux amd64 with the latest stable Go.

## Package and lock ownership

The root package exposes the public Go API. `internal/engine` coordinates
lifecycle admission, index and cache access, writers, and maintenance.
`internal/storage` owns file protocols, replay and leases. `internal/format`
defines binary codecs, `internal/cache` implements exact global LRU, and
`internal/platform` provides Linux and Darwin primitives. Measurement drivers
and qualification tools live under `benchmark/`.

One nonblocking advisory `flock` and an in-process actual-directory identity
registry reject duplicate and aliased opens. The stable `LOCK` inode is never
unlinked to "break" ownership. External edits/renames/unlinks of the directory,
its lock, or engine files are unsupported. Parent hierarchies must already
exist durably and remain stable.
Generated directories/files use 0700/0600, subject to a stricter umask.

A writer gate serializes durable publications. The short state mutex orders
index/cache visibility and exact global MRU updates. Disk I/O, waiting for a
writer/read handle, and full-value copying do not happen under the state mutex.
BatchGet captures the Value LRU and index under the publication gate. Cold index lookups execute outside the state mutex. It returns results
in input order and preserves cache recency. BatchPut and BatchDelete publish
all index and cache updates under one state lock. Each separate API call has
its own linearization point.

Hits capture immutable cached bytes under state and return a copy outside it.
Misses pin an indexed location, perform positional checked I/O outside state,
then recheck health and version. A changed/deleted/reinserted key causes retry;
an unchanged version may safely have moved physically during compaction.
Failed or missing reads do not create cache entries. A source read failure
on protected sealed DATA can trigger verified online repair and a retry. A
confirmed local loss in sealed DATA fails the affected request and permits
other reads and writes to continue. Cache hits read memory and never
start an on-disk scrub.

For units, identifiers and lifetimes, see the [storage terminology](terminology.md).

## Commit and recovery

The segmented full-value log supplies the WAL/recovery role; there is no second
duplicate-value redo WAL. A backup is not a WAL.

For an ordinary mutation:

1. Reject invalid or oversized input. The caller keeps the input stable through return.
2. Under the writer gate, own the key and stage its index change at the intended DATA address. Append the record at that address.
3. Sync the data file.
4. Completely write and sync a private replacement `CURRENT`.
5. Rename it over `CURRENT` and sync the directory.
6. For a Put, copy the value for the Value LRU. Publish the prepared index and cache update
   under the state lock, then return nil. Writers waiting for the gate retain
   their callers' input slices.

This conservative protocol normally uses three sync barriers per mutation.
There is no asynchronous acknowledgment, disabled-sync setting, or group commit.
When an append would take a nonempty log past its target (256 MiB by default),
tarp writes the new segment header and first record, then syncs them together.
It writes and syncs a catalog edit and syncs the directory before replacing
`CURRENT`. This one frontier publication selects both the new active log and
the committed record. Sealing for a full DATA checkpoint instead selects an empty
active log at the existing sequence. Sequences, generations and file IDs never wrap.
No record spans files or overwrites previously committed bytes.

A catalog edit authenticates the preceding MANIFEST ID and digest. Rotation,
cleaning and INDEX installation can publish edits against an immutable in-memory
view. Background rebasing prepares a standalone base outside the writer gate
and publishes it if the catalog still matches. At the hard edit limit, a
publication can build a base synchronously so recovery work stays bounded.
A selected base and all its edits stay on disk until durably superseded.

BatchPut, BatchDelete and Apply commit their surviving records with dense user
sequences in a single segment. Each write batch accepts up to 65,535 inputs,
counting all inputs before deduplication. Encoded records must still fit within
TargetSegmentBytes minus the segment header. If the active file has insufficient
room, the writer starts a new segment containing the entire batch. A single
replacement CURRENT publishes its final sequence and offset, after the data
and any new catalog are synced. Memory publication follows durable publication.
An uncertain commit outcome applies to the entire batch. Reopen and backup
select either frontier and can never select an intermediate record boundary.
The recorded whole-VM matrix at `d89f7b8` used an external batch-aware
witness to verify whole-batch recovery across 100 cuts per Go family. It
predates mixed Apply and the 65,535-input write limit.

ApplyStaged accepts final mutations in strictly increasing encoded-key order
on the B+tree backend. It validates and spools the stream outside the writer
gate. Under the gate it evaluates Deletes against the latest committed view
and elides missing keys. It stages checked DATA in consecutive raw logs and
prepares a private B+tree root. Staging memory tracks the current record,
the bounded pager and the accounting for affected segments. Staging never
rewrites unchanged DATA.

Every candidate DATA file is synced before the staged catalog append, whose
directory sync makes the DATA names and MANIFEST durable. One replacement
CURRENT selects the new active segment, catalog and complete sequence range.
Previously captured Snapshots retain their old root and DATA pins. New
Snapshot and point readers see the old view until the index and accounting
are published together. Known-unpublished candidates are discarded. An
uncertain selector preserves the candidate files and requires reopen.

An unknown outer signature in an existing `CURRENT` returns
`ErrUnsupportedFormat` before any repair, initialization or cleanup. For the
supported layout, recovery locks the directory and validates the selected `CURRENT`, its
SHA-256-bound catalog base and edit chain, each selected segment header and length, and all live
option minima. Full recovery verifies each sealed DATA digest and each committed
active record. A validated standalone INDEX can supply the covered key history.
Indexed B+tree recovery authenticates the selected INDEX and any ancestors, and
checks individual pages on access. It reads the committed DATA suffix and
replacement DATA segments that differ from the covered layout. Both modes
start with a cold value cache. Raw logs retain dense sequences. Cleaned intervals
preserve coverage even when they have zero records. Deletes through the catalog
pruning boundary may refer to a Put removed by cleaning. All selected physical
DATA files must exist. See the [replay rules](format.md#catalog-payload).
Missing required files and invalid checksums match `ErrCorrupt`.
Read failures such as permission or device errors preserve the filesystem
cause for `errors.Is` and `errors.As`.
Only after that validation may recovery truncate/sync the active suffix
strictly beyond the committed frontier or delete recognized unselected objects.

Full replay, `Restore`, and the validation pass of a manual full DATA checkpoint
read each selected segment sequentially in read-ahead chunks of up to 32 KiB.
In the active segment the committed end offset bounds read-ahead, even when
the physical file has a longer tail. The
decoder verifies each record's checksum before applying it to the rebuilt index.

An incomplete or checksum-invalid final **committed** record is corruption, not
a torn tail to skip. Never select an older catalog, promote temporary metadata,
or infer commitment from a plausible final CRC. Missing/truncated/extended
selected sealed files, unrecognized directory entries and nonregular engine files
fail explicitly.
At the database root, cleanup identifies obsolete DATA, catalogs and temporary
CURRENT files by their UUID-bound names.

### Capacity-protected Full recovery on ext4

`Options.RecoveryCapacity` is an opt-in for `Full` with `IndexBTree`. It
guarantees capacity for the engine to replay an eligible, intact selected cut
and release the handle, even when the database filesystem cannot allocate
another block or inode. It does not guarantee that the application can publish
another write after Open.

**Size and provision before relying on protection.** Set both
`RecoveryCapacity.MaxUserSequence` and `MaxKeyBytes`. Call `ArenaBytes()` on
those limits to obtain the minimum length. Under exclusive ownership, with
the database closed (or in an otherwise empty database directory), create
one private, single-link `0600` regular file named `.tarp-recovery` on the
database filesystem. Write ordinary bytes through that length and sync the
file. Additional length must be in 64 KiB units. Sparse truncation, unwritten
`fallocate` extents, and a check of free space do not establish capacity.

Open with the chosen recovery limits to enroll, using `OpenExisting` if
the database must already exist. Initialization, or a validated first
Open of an existing database, durably records both limits in `CURRENT`.
Enrollment requires ordinary space for the arena, its metadata, and the
selector publication. A failed enrollment does not certify the database;
if selection is uncertain, reopen with the same settings to resolve it.
Only subsequent, already enrolled reopens get the allocation guarantee.

Use `OpenEnrolledFull(ctx, dir, opts)` when startup must only reuse a
selected enrollment. Unlike `OpenExisting`, it cannot enroll an initialized
database even if a valid arena and ordinary free space are present. It
requires the original directory lock, matching nonzero recovery limits, and
usable arena backing before replay. Missing or mismatched enrollment and
deficient backing are `ErrRecoveryCapacity`; normal open errors such as
`ErrLocked`, `ErrCorrupt`, and `ErrIncompatibleOptions` still apply.

**Limits and platform.** The profile requires amd64 or arm64 Linux and
private local ext4 with 4 KiB blocks, initialized extents, `data=ordered`,
`nodelalloc`, `noatime`, an existing journal, normal barriers, and honest
flushes. Do not use quotas, bigalloc, inline data, DAX, encryption, sharing,
concurrent filesystem edits, filesystem snapshots, or online resize. Tarp
checks the arena's file type, link count, allocation unit, and initialized
extent coverage. The operator is responsible for the mount and device
conditions. This is not a physical-device power-loss qualification, a RAM
or time bound, or a guarantee against DATA damage and other I/O failures.

The sequence cap is a conservative lifetime write limit, not a live-key
limit. Each selected user mutation spends a sequence, including overwrites
of the same key and Deletes; compaction does not reset it. `MaxKeyBytes`
applies to every encoded key still present in selected DATA, including
obsolete history. The arena covers overlapping sort runs, the bulk B+tree
pager and allocation log, and overlapping level streams in 64 KiB units.
The resulting minimum can substantially exceed the scratch observed for a
particular cut. Plan for the intended database lifetime and independently
check ordinary record, value-cache, and B+tree memory options. This profile
is not intended to size an unbounded or high-churn deployment.

**Reopen and maintenance.** An enrolled `Full` Open validates the selected
MANIFEST and entire DATA cut, without loading or inspecting INDEX contents
and without falling back to an earlier frontier. It uses the existing
arena extents and never grows, truncates, or releases them; each new process
starts with no scratch mappings. Recovery may trim an uncommitted active
suffix or retire unreachable ordinary files, but it does not publish a
new `CURRENT`. It leaves same-database INDEX names alone, even if the
objects at those names are missing or unusable.

Ordinary, batch, and staged writes that would exceed the envelope are
refused with `ErrRecoveryCapacity` before selection. Explicit checkpoint,
compaction, backup, parity, normal writes, and staging still need ordinary
capacity; they cannot spend the arena's physical provision. Runtime pager
scratch also uses the arena. Pins or transactions may exhaust its logical
space for the current handle, but cannot reduce the next Open's allowance.
Automatic compaction, parity, and catalog rebasing are off for enrolled
handles. `Close` releases resources without an automatic INDEX checkpoint
or parity pass. Full enrollment alone does not protect a subsequent write.

**Reconfiguration and backups.** Supply the same recorded limits on every
Open, even if the arena is missing. A missing, thin, or incompatible
provision, omitted limits, or different limits refuses the Open explicitly.
Other tuning must remain compatible with `Full`, `IndexBTree`, and the
selected records. Never edit or remove provisioned files while the database
is in use. A deficient arena can be reprovisioned while closed for the
same recorded limits. To change limits or leave the profile, back up and
restore to another directory with ordinary space. A backup carries the
selected DATA and sequence, not the arena or enrollment; provision and
enroll the restored database separately if desired. Unenrolled stores and
portable backups keep their ordinary format. Do not open an enrolled
directory with an older binary that does not implement this profile.

### Capacity-protected publication batches on ext4

`ProvisionPublicationReserve` adds a finite write allowance to an existing,
closed database already enrolled in capacity-protected Full recovery. It
requires ordinary free space and the same ext4 profile, on a kernel that
supports `RENAME_EXCHANGE`. Provisioning does not change selected DATA or
advance the user sequence. It initializes and syncs an active DATA tail, a
second private selector inode (`.tarp-reserved-current`) and a separate
B+tree scratch file (`.tarp-reserved-work`) before selecting the enrollment.
If interrupted before selection, the next validated Full
Open trims the unselected tail and retires the unpublished reserve files.
After an uncertain provision, reopen to establish whether it was selected
before attempting to provision again.

Supply positive `Batches` and nonnegative `ForegroundBytes`. Provisioning keeps
`BatchBytes * Batches` bytes and one publication generation per batch. The
active physical length is
the committed end plus those reserved bytes plus `ForegroundBytes`, rounded
up to a 4 KiB block. It must fit in `TargetSegmentBytes`; provisioning itself
spends one generation. Size `BatchBytes` for the entire batch:
48 header bytes plus key and value bytes for each. All ordinary record,
key, and value limits still apply. Every Open checks the committed headroom,
fixed active extent, writable initialized selectors and scratch under
directory ownership. Missing, invalid, or underfit provisions fail closed;
the unselected selector is never used as a recovery source.

Full replay uses only `.tarp-recovery`, without relying on INDEX, and retains
the initialized active tail. The separate publication workspace becomes
available only after replay. There are two enrollment variants:

- **Existing-key replacements (`BatchRecords: 0`).** `BatchBytes` must be at
  least 98. Provisioning holds two user sequences per batch and 1,245,184
  bytes of B+tree scratch for two copy-on-write paths without splits or
  overflow-key copies. `ApplyReserved` accepts one or two existing-key `Put`
  inputs. Only the first admitted reserved attempt per Open is supported;
  close and reopen before the next, even if no batch was selected.
- **Mixed batches (`BatchRecords: 1` through `65535`).** `BatchBytes` must
  be at least 49. Each remaining batch holds `BatchRecords` user sequences
  within `RecoveryCapacity.MaxUserSequence`. `ApplyReserved` accepts insert,
  overwrite and Delete, with the last operation per encoded key winning as
  in ordinary `Apply`. `BatchRecords` counts all inputs. The reserve byte
  limit charges the coalesced records before eliding absent Deletes. An
  all-absent Delete batch within the envelope selects nothing. Nonempty
  selections each spend one batch, even when they use less than the limits.
  Several batches can select consecutively on one fresh Full handle.

For mixed enrollment, Tarp provisions scratch for the entire finite prefix
(`Batches * BatchRecords` edits). The bound starts with a packed tree sized
by the Full limits and accounts for possible growth in height, splits,
merges, overflow keys, allocator logs, and pages retained across pinned
roots. The provision scales with the declared limits, not just actual
payload bytes or the number of currently live keys. Plans whose worst case
cannot be proved within the pager's depth or size limits are refused before
provisioning. Each Full Open independently verifies enough initialized
scratch for the selected count. The calculation takes no credit for closing
a pin, so reads and pinned snapshots do not consume the allowance.

Use `ApplyReserved` before any ordinary mutation reaches the writer gate.
An admitted mixed attempt that errors after index work begins also ends the
reserved prefix for that handle. Reopen in Full to reconstruct the pager and
resume from the selected allowance, not to increase it. Earlier rejected
inputs do not consume a batch. `ReservedBatchesRemaining` reports the
selected count on a healthy handle; zero still means enrolled. Refusals do
not fall back to ordinary writes.

`CheckMixedReserve(batches, shape)` checks capacity at the selected user
sequence, including on a serving handle whose reserved prefix has ended.
Supply a positive batch count and bounds for each batch: raw input count,
combined encoded DATA bytes before eliding absent Deletes, maximum encoded
key length and maximum encoded key-plus-value payload of any input. The
byte bound can charge all inputs, including duplicates. The key and entry
limits cover all raw inputs even when their records are folded away. A fit
describes the next Full Open with the same effective options and intact
DATA and provisions; `EligibleOnHandle` separately describes the current
handle's mixed prefix. A healthy refusal still reports the selected limits
and count; a closed or fenced handle reports no cut.

The check takes no slot and does not verify media or ordinary free space.
When sizing from a snapshot, match its sequence and keep application
logical writes serialized through the decision that depends on the check.
The report is not a reservation or authorization to use a later cut.
An ordered checkpoint that preserves the user sequence also preserves the
limits and count, and verifies any replacement DATA tail before selection.
The check uses selected metadata even during an index remap. Ordered
maintenance can still end this handle's eligibility; `ApplyReserved`
rechecks eligibility and actual input under the writer gate.

The writer syncs DATA and the unselected selector, atomically exchanges the
selector names, then syncs the directory. One `CURRENT` therefore selects
both the committed DATA cut and the reduced count. The exchange updates
existing directory entries; the two single-block selectors, active tail and
scratch are already allocated and initialized. No new DATA, catalog, INDEX,
block or inode is required for the supported write and protected Close.
This guarantee assumes an intact selected image, no outside edits, and the
mount, journal and device conditions above; process replacement at the
selection boundary is not physical power-loss qualification.

`NotApplied` leaves the preceding cut and allowance selected, although
preselection I/O failures can require reopen. A failed exchange or uncertain
directory sync reports `Unknown` and fences the handle; close and reopen to
see which cut and count were selected, not to assume the attempt rolled back.
Failures after confirmed durable publication report `Committed` for the
batch. Open syncs the directory before reusing the spare.

Ordinary single and batch appends, including typed writes, use the same
selector pair without spending a batch. If the append fits the initialized
bytes not held for remaining batches, it extends the selected prefix in
place. Otherwise it uses ordinary space and inodes to write the entire
append to a new active log and publish its catalog. The append and the
remaining reserve, including alignment, must fit together within
`TargetSegmentBytes`; an underfit append is `NotApplied`. Neither path can
spend the held sequence or generation headroom. Ordinary runtime index
mutations are not capacity-protected and can require reopen.

Ordinary rotation, `ApplyStaged` (including with leases), and `Compact` with
`WithKeyOrder()` can change the layout with ordinary capacity, without
spending a slot. One selector exchange selects both the new MANIFEST and
its active extent. A new active extent is initialized through its committed
end plus the bytes for remaining batches, rounded up to 4 KiB. The original
`ForegroundBytes` is not carried over. In staged apply the last candidate log
and this tail must fit `TargetSegmentBytes`; the DATA lease includes the
tail and alignment overhead. Ordinary and staged appends seal the old
nonempty active log without truncating it, or retire it if it only contains a
header. Any surplus physical bytes in a sealed log remain allocated until the
file retires and do not count as selected DATA. A padded sealed log does not
support parity reconstruction.

An ordered checkpoint can reuse a header-only active extent. Otherwise it copies
the captured prefix and selects a new header-only active with the checkpoint,
without a separate rotation. If another write changes the captured frontier
before selection, the checkpoint refuses `NotApplied`. Old DATA stays
readable through existing snapshot pins. A preselection space or quota
failure creating a private layout leaves the old cut and reserve selected.
An uncertain selection fences the handle and keeps the candidate files for
Full recovery. After an ordinary mutation attempt or a published checkpoint,
reopen before `ApplyReserved`. Mixed enrollment also ends the reserved prefix
on entering an ordered checkpoint under the writer gate. These operations
neither renew the finite allowance nor guarantee ordinary writes or
maintenance under disk pressure.

Source-order `Compact`, explicit INDEX checkpoint/refresh, and explicit
parity publication remain unsupported on a reserved store,
including after exhaustion. Backup needs ordinary destination space and
copies only selected DATA prefixes, clearing both enrollments. There is no
in-place renewal or unenrollment. To resize the allowance or renew it, back
up and restore to another directory and provision again with ordinary
space. A binary that supports only the overwrite-only variant rejects the
mixed variant. v0.20.0 does not read either reserved frontier variant.

A successful new `Open` includes durable directory/lock/catalog initialization.
The owner syncs the immediate parent even if another caller created the empty
directory, so existing-but-not-yet-durable directory creation is not overlooked.
A crash before first successful initialization can leave a nonempty directory
without `CURRENT`; this is an explicit incomplete/corrupt state, not permission
to erase/reinitialize it. Inspect the unused directory before manually removing
anything. A small-options reopen failure leaves existing data unchanged.

## Failure outcomes

Use `errors.Is` for category/underlying causes and `errors.As` for `*OpError`,
`*SizeError`, and `*CompatibilityError`. I/O paths preserve phase and cause;
`ErrNoSpace` includes ENOSPC and EDQUOT.

| Situation | Requested operation outcome | Instance |
| --- | --- | --- |
| Invalid/oversized input or missing delete | `NotApplied`; no file/value/cache-order change | Healthy |
| B+tree setup fails after `Open` publishes the first durable CURRENT | `Committed` for creation of the empty database | Fix the storage error and retry `OpenExisting` |
| Source append/sync or frontier preparation before rename fails | `NotApplied` logically; unreachable bytes may remain | Fail-stop |
| Frontier rename attempted or directory sync uncertain | `Unknown`, matching `ErrCommitUncertain` | Fail-stop |
| All commit syncs finish but another read detects source failure before memory publication | Known `Committed`, unhealthy error | Fail-stop |
| Correctable read/checksum failure in protected sealed DATA | Retry after verified repair | Healthy |
| Uncertain rename or directory sync during online DATA repair | The triggering operation reports `NotApplied`. The DATA replacement matches `ErrCommitUncertain` | Fail-stop |
| Confirmed sealed DATA damage exceeds available parity protection | `ErrDataUnavailable` with the DATA file ID and underlying cause | Remains open for reads and writes |
| Active DATA read failure, invalid live index, or unlocalized source failure | Explicit error including the source cause | Fail-stop |
| Backup or restore finds an existing destination, including an `EEXIST` from the no-replace rename | `NotApplied`, matching `fs.ErrExist` | Choose a new destination to retry |
| Other backup or restore destination rename failures, or a parent directory sync failure after rename | `Unknown`, matching `ErrCommitUncertain` for the destination | Inspect the destination before retry. A backup source can continue serving requests after a destination failure |
| Preliminary log rotation fails during `Compact` | `NotApplied` for the checkpoint, even if the rotation selected a new active log | An I/O failure during publication requires close/reopen |
| Unpublished reserved-store rotation ENOSPC/EDQUOT | `NotApplied`, matching `ErrNoSpace`; selected DATA and allowance unchanged | May retry on the same healthy handle |
| Unpublished checkpoint ENOSPC/EDQUOT | Selected sources retained; cleanup errors joined | May remain healthy |
| Cleanup after a durable checkpoint | Committed maintenance error | Valid logical image; retry cleanup |

Once unhealthy, newly admitted cached and uncached operations both fail with
`ErrUnhealthy` and the retained first cause. A read already linearized before
failure is not revoked. Close/reopen to inspect the authoritative files;
an uncertain operation may appear or not, and errors do not universally roll back.
Never blindly retry an unknown write assuming it did not occur.

Close stops new admission, cancels and joins its worker, waits for admitted
calls including writers and manual maintenance, closes handles and releases ownership last. Concurrent/repeated
calls return the same cached joined close/unhealthy result. `ErrClosed` takes
precedence over unhealthy for newly called methods. Close does not repair
uncertainty or supply the first durability barrier.

## Maintenance, capacity, and backup

On fresh Open and reopen, the worker first considers single-segment cleaning of selected sealed DATA segments.
Per-file live Put and required Delete byte counts estimate replacement size.
For a candidate with source bytes S and estimated bytes to write W (including
metadata), the initial eligibility rule is `W <= S/2`. Among eligible single
segments, the worker ranks estimated bytes available to unlink, less staging
bytes, against the cost to scan, stage DATA and metadata, and read back DATA to
build PARITY. A verified existing sidecar counts toward retirement; an
unverified or missing sidecar does not. A long-lived scan or backup pin
withholds the retirement credit. Live index references can move with the
replacement, and transient read and PARITY pins do not suppress the estimate.
All references still prevent actual unlink. If no candidate offers an
immediate gain, the worker can still clean an eligible segment.

When no single segment qualifies, grouped log cleaning processes consecutive
sealed logs in catalog order with one catalog publication. It considers up to eight catalog entries,
including empty intervals. Each physical input must fit within one segment
target and retain at most half its bytes. The combined replacement DATA must
also fit within one target. The same savings threshold applies to the whole
group, charging metadata once and retaining all tombstones.

When neither cleaning policy qualifies, small-segment repacking looks for four to
eight small segments of the same family (snapshots or sealed logs) in catalog order. Each
may occupy up to one quarter of the effective segment target. Their combined
size including headers must fit within one target, and the largest must be
no larger than all the others combined. This avoids repeatedly rewriting a
larger file as a few tiny ones accumulate. An empty log interval between
inputs contributes its sequence coverage without counting as a physical file.
Fewer than four small files, or small files separated by a large one, can remain.

During Open, the cleaner records the length of the selected catalog in
constant time. After Open starts the worker, each pass seeds at most 128
catalog entries. Rotation adds new sealed DATA directly, so incoming writes
can continue without moving the end of the initial inventory. The worker reads
current live byte counts as it visits each entry and defers queued damage
notifications until the inventory is complete. A full DATA checkpoint starts
a new bounded inventory. Pin changes and obsolete records update candidates.
The worker considers bounded groups in the sealed catalog and
validates and streams their records, including obsolete ones. Under sustained
writes it alternates bounded waits with cleaner work. Backup can defer work
while headroom is healthy. Under space pressure, eligible unpinned inputs
can proceed. The active log remains available for appends.

After copying, the worker reserves a manifest ID and prepares a catalog edit
under the writer gate. It releases the gate while writing and syncing
the unselected manifest. Under the gate again, it publishes against the latest
committed frontier. If a foreground rotation selected a different manifest,
the worker discards its staging manifest and rebuilds it once under the gate.
A repacked log segment covers its inputs' full sequence interval and retains their
Delete records. Each replacement DATA file and its matching PARITY are verified
and synced before catalog publication. The catalog reaches stable storage before the
temporary CURRENT is synced, renamed and directory-synced.
An uncertain publication fail-stops while the writer gate is still held and
retains both layouts for validated reopen. After durable publication, remapping
checks file, offset and sequence so later changes win. Reclamation waits for all
pins. No incremental publication advances the user sequence.

Manual `Compact(ctx)` builds a full DATA checkpoint. It durably captures the
complete DATA history through the checkpoint cutoff sequence `C`, validates
segment headers and records, and rebuilds the captured state outside root locks.
Without options, it reads all captured records in catalog and file-offset
order with one source descriptor open at a time. A whole snapshot segment can
keep its DATA identity, offsets and PARITY if independent replay confirms that
every record remains the winning Put at the cutoff. Only moved records are
written to new snapshot segments, using the same size target as log segments
and preserving their sequences. Reuse does not skip validation of any source,
including records that do not survive the checkpoint.
Tombstones can be dropped only because all earlier history is replaced.
Publication combines the checkpoint with the **entire** committed DATA log
suffix after `C`. Each relocation checks the exact prior address and publishes
the new address and its file accounting together.
For the in-memory index, a batch can move while a foreground write syncs if their
keys are disjoint. A batch that overlaps a staged key waits for the writer to
commit or abort, then checks the addresses again. The B+tree takes the writer gate
for each relocation batch. Later Put/Delete wins. Both manual modes can yield
briefly to foreground writes during bounded DATA and PARITY I/O outside that gate.

`db.Compact(ctx, tarp.WithKeyOrder())` uses the same checkpoint cutoff sequence,
atomic publication, conditional relocation and loss-recovery protocol. It writes
DATA records in encoded-key order across snapshot segments and can carry forward
previously verified immutable snapshot segments and their PARITY under the same
identities. It checks the new DATA log suffix and changed base ranges. Values in
reused files can still have latent damage until checked.
Order certification is process-local. Full Open can derive it if it replays the
selected snapshot records. Digest-only verification of the INDEX-covered
prefix is not a proof of key order. Backup and restore use the existing DATA
and catalog formats.

Old paths remain until they are unselected, have no index references, and have
no reader/backup/compaction pins. The compaction releases its own capture pins
before cleanup; successful unlinks also remove retired registry objects.
Snapshots and value scans share an immutable DATA set while index membership is
unchanged. Capturing the first view after a membership change copies the current
set. Later views reuse it. An idle set does not prevent retirement. A long-lived
view can retain an older set and keep its DATA files on disk until release.
After an unlink, a failed directory sync stays pending. The next manual cleanup
or worker retirement pass retries it, even if there are no more files to remove.
Retired read descriptors close after their final read-handle lease is released. Pin release performs
no disk I/O. The worker revisits its pending retirements, and a full DATA checkpoint
and validated reopen can also clean eligible files. `DB.AutoCompactionStatus`
reports the worker's deferral reason and most recent error. Its
`PinnedRetiredDataBytes` reports the latest completed retirement sweep's
estimate of DATA retained by pins or live index references. Automatic sweeps
limit the number of file inspections and unlinks per pass. `UnlinkedBytes`
counts the logical file bytes unlinked by the worker during this DB lifetime.
`PendingReclaimDataBytes` estimates DATA savings for queued candidates.
`PinnedReclaimDataBytes` measures the portion deferred by pins under space
pressure. `AvailableBytes` and `WriteReserveBytes` report the latest
filesystem-space sample and write-admission reserve.

Provision space for current data, copied live records and tombstones, headers,
catalogs, backup files, pinned generations, concurrent tail growth and allocation
overhead. Free-space inspection is advisory. Insufficient scratch space defers
incremental work. Recoverable staging ENOSPC/EDQUOT leaves selected sources
intact. If discarding the cleaner's unpublished DATA file fails, the worker
retries the unlink and directory sync on a later retirement pass. Maintain
enough free space for concurrent foreground writes. At 1 GiB of selected
DATA the engine begins checking write admission against estimated free space
for a cleaner output, its PARITY and catalog staging. A rejected admission
reports `ErrNoSpace` and `NotApplied`. The estimate is advisory and filesystem
errors during admitted writes still follow the normal durability contract.

Online backup captures metadata bytes and exact committed prefixes at S under
the writer gate, pins them, and copies outside it. The active file can grow;
only its captured prefix is copied. Source CRCs are checked on copied bytes and
each output file is SHA-256 hashed. The copy must match the sealed DATA digests
and the active prefix digest captured from the committed byte stream. The
unversioned `BACKUP` envelope records advisory
source settings. Incremental backup uses the same portable image. It shares
previously verified sealed DATA by digest and length across generations and
checksums the complete captured active prefix. Its atomic rename publishes
a generation after the shared objects and metadata have been synced. Readers
can optionally rehash reused objects during capture. Full verification and
Restore independently check all selected content. Restore rejects an
unsupported outer signature before publishing
a destination. For supported backups it derives live compatibility minima independently.

`BackupWithSnapshot` captures the index view and DATA pins under the same
writer gate. The callback runs after the staged copy has passed validation and
before publication, with the writer gate released. It may read keys and ordered
ranges at S. A callback error discards the stage and releases the view.
The default B+tree adds a pinned root at capture. An in-memory index copies
its key-to-address map during capture. In both modes the captured DATA stays
pinned until the callback has returned and the backup has finished.

Backup/restore use private sibling staging, file syncs, staging-directory sync,
atomic no-replace directory rename, and parent sync. Linux amd64/arm64 use
`renameat2(RENAME_NOREPLACE)`; development Darwin uses
`renameatx_np(RENAME_EXCL)`. Unsupported platform helpers fail explicitly.
There is no check-then-overwrite fallback. Require caller-controlled stable
parents and immutable backup sources.

VerifyBackup checks the exact file set, safe names, hashes, formats,
identities, record semantics and sequences of an immutable backup in place.
It reports the required record and cache limits. BackupInfo.CheckLimits
compares those requirements with a target configuration in memory.
Restore enforces the target limits before staging, then independently validates
the staged image and its size requirements before publishing a new closed
database with a synced LOCK file. Existing destinations remain untouched. Uncertain output rename/parent sync is reported
explicitly and does not poison an otherwise healthy source DB.

`InspectKey` takes exclusive ownership of an existing LOCK with a read-only
file descriptor. It validates committed DATA using bounded replay windows
under that lock. No checkpoints, repairs or cleanup run, and uncommitted
active suffix bytes are left in place. An image without a LOCK file cannot
be inspected through this API.

## Sealed DATA protection and offline recovery

After rotation, a background worker reads the immutable DATA using a 64 KiB
stripe buffer. It builds parity and record anchors, checking the source against
the SHA-256 in the selected catalog. It reads back the staged sidecar to verify
its checksums and length before publication. Its DATA pin survives staging, file
sync, rename and directory sync. Healthy reads and ordinary commits never open
PARITY or wait for its sync. The worker briefly yields between stripe reads
during foreground writes or a backup. Background work still consumes CPU and
disk bandwidth. Restored databases build
missing sidecars on Open. Replaced DATA and its sidecar are retired together.
Compaction protects its private output before it becomes selected. File backups contain committed DATA bytes and the selected catalog with its sealed DATA digests.

Protection starts when the complete sidecar reaches disk. Active DATA and newly
sealed DATA waiting for the worker remain exposed to local media damage. Calling
`ProtectParity(ctx)` explicitly seals a nonempty active tail, validates existing
sidecars and builds missing or damaged ones from healthy DATA. It uses no index
checkpoint. Concurrent writes after the seal can create a new active tail. Healthy Close finishes
outstanding protection of sealed files. A staging space or write failure
can delay protection or be returned by explicit maintenance or Close. Earlier
successful commits retain their original durability contract.

### Automatic repair while serving reads

When a live read finds localized damage in a sealed DATA file, Tarp uses that
file's pinned catalog identity and PARITY sidecar. Concurrent reports for the
same file share a repair. Reconstruction uses a private file in the DB
workspace. Before replacement Tarp verifies the actual staged bytes against
the catalog-selected DATA digest and syncs the file. It publishes the replacement with a
rename and directory sync, and refreshes the pooled read descriptor before
retrying. This leaves the commit frontier, record addresses and sequences
unchanged.

`Get` rechecks concurrent changes to the key through its usual read path.
`GetContext` on a DB or a Snapshot forwards cancellation to the repair path.
A canceled waiter releases its read resources while the leading caller
continues the repair. If the leading caller stops before publication, another
caller can take over. An uncertain DATA replacement still forces close and
reopen, including when the repair fails while its context is canceled.
`BatchGet`, `Scan` and `ScanPrefix` keep their original snapshots. A pinned old segment
can be repaired after compaction while a snapshot still needs its bytes.
Backup, compaction and index checkpoint creation retry private work against
their captured input before publication. Recovery reads and staging do not
hold the DB writer gate. Other files remain available during reconstruction.

Automatic repair is triggered by an actual source read. A repair needs temporary
free space for the entire affected DATA file.

### Serving with unrecoverable sealed DATA

When Tarp confirms local DATA damage and cannot reconstruct the original
file, the request returns `ErrDataUnavailable`. This includes missing or invalid
parity, damage beyond its correction budget, and insufficient temporary space
when the unpublished repair can be safely discarded. The error retains the cause
and the file ID in `*UnavailableDataError`. The selected bytes remain in place.
For subsequent disk reads Tarp checks the affected file's header on the open
descriptor as well as each requested record. An intact record in the same file
can still be read when its file identity is valid. Repeated failures in one
file share a short retry delay to bound the cost of reconstruction.

The live index still identifies the current key versions. A failed read returns
an error for that version. Applications can overwrite or delete the key, and
new writes follow the ordinary commit protocol. A cache hit can return the
current value already held in memory. `BatchGet` keeps its all-or-error result
contract. `Scan` and `ScanPrefix` end with a terminal error if a record they
read is unavailable. `Keys` and `KeysPrefix` can still enumerate the index
without reading DATA. Individual `Get` calls during that enumeration see the
version current at each call.

Backup and `CheckpointIndex` report an error while their captured input contains
unavailable DATA. `RefreshIndex` validates the changed DATA it replays and uses
existing authenticated coverage for unchanged DATA. A successful recovery DATA
checkpoint lets subsequent backups use the new, validated layout. Protection of
other sealed files continues.
`Close` reports known unavailable DATA still in the selected layout and releases the directory lock. Writes
acknowledged during this period retain their ordinary durability contract.

The guarantee of continued service applies to an open DB with a trusted index
and commit frontier. `Full` startup validation still rejects damaged selected
DATA. `Indexed` recovery can reopen when a validated checkpoint covers the
damaged record bytes, covered segment headers and lengths validate, and the remaining log
can be replayed. An uncertain publication, a failure of the active DATA or an
untrusted index retains its existing fail-stop behavior.

### Recovering records during compaction

Manual and automatic compaction first attempt ordinary repair of the original
file. When a valid sidecar confirms multiple lost blocks in a stripe, the
automatic worker can run a full DATA checkpoint even if the damaged file would
normally be too small or too live to clean. The recovery checkpoint must
preserve the complete live key set.
If the current sequence is already checkpointed and there is no known DATA damage,
manual compaction only retries cleanup. It does not scrub the snapshot.

The checkpoint uses the selected file identity, catalog digest, sidecar block
checksums and record anchors. Each stripe checksum includes the selected DATA
identity, so copying an intact stripe from another sidecar fails validation.
The catalog supplies the canonical segment header, so damage limited to that
header can be corrected before applying XOR to another block in the stripe.
Tarp reconstructs correctable stripes, validates
records individually in damaged stripes and preserves verified live records
from the rest of the file. Raw records in a damaged block require a matching
original segment header. Tarp can use a matching live cache value when the
record header confirms the expected payload checksum. The checkpoint may omit
superseded records. A missing or invalid sidecar, a temporary staging failure,
or an unverified source error does not establish record loss. If a
damaged key could belong to an ambiguous update and the captured index cannot
resolve ownership, compaction returns `ErrDataUnavailable` and keeps serving.

If a current live version cannot be recovered, manual and automatic compaction
refuse the checkpoint with `ErrDataUnavailable`. The checkpoint outcome is
`NotApplied`. The selected DATA and the live index retain the key. A service
using that state can use its cursor and its own recovery source to repair the
replica before serving it again. Replace the affected value from a verified
copy or restore the database from backup. Restart with `Full` validation still
requires intact selected DATA.

Compaction rechecks a damaged version against concurrent writes before
refusing publication. A replacement or explicit deletion can make the damaged
version obsolete. File reclamation after a successful checkpoint waits for
existing scans, snapshots and backups to release their pins.

### Offline repair and salvage

`RepairDataFromParity(ctx, dir)` takes the database lock without opening the DB for
queries. Each selected sealed DATA is checked against its catalog length and hash.
For a damaged file it checks the recovery material, reconstructs one bad block per
stripe, verifies the private candidate against the original SHA-256, syncs it,
replaces the DATA atomically and syncs the directory. Files that exceed the
correction budget retain their original bytes. Independent repairable files can
still be restored in the same run. Inspect a returned error even when some files
were repaired. Retry an uncertain publication under the directory lock.
Successful completion includes validation of the committed database. Keep a
backup on independent storage for loss of the volume or the commit metadata.

For an unrepairable sealed file with a valid sidecar, `SalvageData` exports
checked historical records in ascending segment offset order. It reconstructs singly damaged
stripes, drops records touching unreadable blocks, then resumes at a verified
record start. Reported byte ranges identify the remaining gaps. A missing region
can hold a newer Put, Delete or another member of a batch. The callback can also
receive superseded values. Keep this output separate from a live DB and preserve
the error and gap report with the exported records. Stage external output until
the final result is known. The report uses one range per disjoint damaged area.

## Index checkpoints

`CheckpointIndex` seals a nonempty active log under the writer gate and pins
the captured DATA. It shares the maintenance slot with compaction. Foreground
writes and rotation can proceed while a private B+tree is bulk-built from the
validated record stream. The result is a standalone INDEX.

`RefreshIndex` uses the same capture and maintenance slot. With a usable INDEX,
it opens the authenticated pages in a private B+tree, validates and replays the
changed selected DATA, and writes an immutable INDEX overlay with the new page
slots and coverage metadata. Cleaner replacement DATA contributes work even
when the user sequence stays the same. The refresh falls back to a standalone
build when the checkpoint cannot be used or incremental work exceeds its
limits. Those limits include eight overlays and 256 MiB of page slots per
overlay. Both builds leave normal foreground commit synchronization intact.

After syncing the staging file, the publisher renames the INDEX and syncs the
database directory. Under the writer gate, it checks the covered catalog prefix
against the latest catalog. A MANIFEST edit and CURRENT select the INDEX
together with the latest committed tail. A valid selected overlay retains every
INDEX it references, and a new standalone checkpoint can retire the previous
chain.
Incremental cleaner publications retain the descriptor so Indexed B+tree Open
can recover relocations against the saved physical layout. A full DATA
checkpoint clears the descriptor.

The Indexed B+tree fast path admits up to 4 GiB of committed lengths for
newly selected and replacement DATA files, including the active prefix. It
rebuilds from authoritative DATA at the same committed frontier for an unusable
checkpoint or a larger tail. Full and IndexMemory can still import a usable
standalone checkpoint eagerly. A layered INDEX takes the authoritative replay
path in those modes. Sealed DATA digests also protect maintenance reads of
segments opened with Indexed validation. `RecoveryInfo` reports the path and
reason chosen at Open and the checkpoint's coverage. `IndexCheckpointStatus`
compares the selected checkpoint's authenticated layout with the running DB's
captured frontier so an application can schedule refreshes with room for writes
committed during the build. It reads INDEX metadata outside the writer gate
and reports unavailable coverage when it cannot use that metadata. See [refresh
guidance](../README.md#refreshing-the-index-on-long-running-databases).

A failure building the optional index leaves existing acknowledged writes
committed. A failure during selector rename or directory sync has an unknown
publication outcome and requires reopening. Obsolete files are retired after
publication. A healthy B+tree Close waits for admitted operations and the
cleaner, refreshes the checkpoint if needed, and releases the lock even on
error. Memory handles checkpoint explicitly.

## Runtime index and scratch space

The backend is selected per Open. A B+tree stores pointer-free DATA addresses
in process-private scratch files or reuses pages from the selected immutable
INDEX with a private writable overlay. The database reserves `.tarp-work/` for
B+tree pages, replay sort runs, and indexes used by compaction and online
backup. Compaction also uses this directory when its relocation list spills
in either index mode. These files share the database volume.

Tarp unlinks private pager and replay files after opening them. The synced INDEX
staging file retains a temporary name until publication. A process exit between
creation and unlink can leave a name behind. On reopen, Tarp validates the
selected DATA and option limits before removing recognized leftover scratch
files. On close, it also removes the empty workspace before releasing the
database lock. Both operations check every workspace entry before removing any.
Unexpected entries, including symlinks, cause `ErrCorrupt` and are preserved.

Committed DATA determines the state after a crash. Before writing a single
mutation or atomic batch, Tarp stages the new locations in a private index
transaction. The existing DATA and CURRENT syncs
then establish the commit. Publication switches the index, cache and counters
together. A failure preparing scratch leaves the selected frontier intact.
After an uncertain durable publication, reopen to recover the selected state.

During full B+tree replay, the builder sorts bounded runs by exact binary key.
It validates each key’s transitions in the order in which its records were
replayed, then packs its final live address into the tree from the leaves up.
Backup uses the same reducer to validate its captured history.

`VerifyBackup` verifies the immutable directory with bounded key windows. A
large backup can take multiple sequential DATA passes. Use
`VerifyBackupWithScratch(ctx, source, scratchDir)` to sort the key history in
bounded runs using an existing external directory. The reducer verifies that
history and computes the live-record limits directly. Restore validates both
its source and the staged copy before the destination rename. If the source
exceeds the first key window, the stage starts its own replay with fresh scratch.

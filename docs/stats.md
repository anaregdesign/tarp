# Database statistics

Call `db.Stats()` once per scrape. Both `DB` and `TypedDB` return a
`tarp.Stats` value for the underlying open DB. Each metric is a `uint64`.
The `Stats.ValueCache` field has type `tarp.ValueCacheStats` and measures the
value LRU. B+tree page-cache accesses are outside these counters.
The snapshot is coherent across the fields, including concurrent batch and
catalog publications. Taking it uses a short state lock and constant work,
performs no file I/O, and preserves LRU membership, recency and counters.

The [storage terminology](terminology.md) defines byte accounting, segment pins and read-handle leases.

## Gauges

| Field | Suggested Prometheus metric | Measures |
| --- | --- | --- |
| `LiveKeys` | `tarp_live_keys` | Keys in the live index |
| `LiveRecordBytes` | `tarp_live_record_bytes` | Encoded length of the current Put for every live key, including its record header |
| `SelectedSegments` | `tarp_selected_segments` | Physical DATA files in the selected catalog and its active log |
| `SelectedDataBytes` | `tarp_selected_data_bytes` | Sum of selected DATA segment lengths, using the active committed end offset |
| `ObsoletePutBytes` | `tarp_obsolete_put_bytes` | Superseded or deleted Put records still present in selected DATA |
| `TombstoneBytes` | `tarp_tombstone_bytes` | Encoded Delete records retained in selected DATA |
| `ValueCache.UsedBytes` | `tarp_cache_used_bytes` | Logical charges of cached keys, values and entry metadata |
| `ValueCache.LimitBytes` | `tarp_cache_limit_bytes` | Effective logical cache budget after option normalization |

Each selected segment contributes a 64-byte header. The remaining selected
bytes equal `LiveRecordBytes + ObsoletePutBytes + TombstoneBytes`. A newly
created DB has one empty segment and 64 selected bytes. Physical disk use also
includes filesystem allocation, metadata, temporary files and retired files.
Obsolete records can reside in the active log or in segments below the
automatic cleaner's threshold. For the latest completed retirement sweep's
estimate of retired bytes retained by pins or live index references, use
`AutoCompactionStatus().PinnedRetiredDataBytes`. The status also reports pending
reclaim, the portion deferred by pins under pressure, and measured free space
and write reserve.

## Counters

| Field | Suggested Prometheus metric | Counts since Open |
| --- | --- | --- |
| `ValueCache.Hits` | `tarp_cache_hits_total` | Distinct keys per read call found in the LRU |
| `ValueCache.Misses` | `tarp_cache_misses_total` | Distinct keys per read call found only in the live index |
| `MissingKeyLookups` | `tarp_missing_keys_total` | Distinct absent keys per read call, counted again on each call |
| `BatchGetDuplicateInputs` | `tarp_batch_get_duplicate_inputs_total` | Input positions beyond the first for each encoded key in a captured BatchGet |
| `ValueCache.Evictions` | `tarp_cache_evictions_total` | LRU entries evicted to meet the byte limit |
| `WriteCommits` | `tarp_write_commits_total` | Nonempty foreground write calls published to the selected key index |
| `WriteGroups` | `tarp_write_groups_total` | Foreground publications, including standalone calls and staged writes |
| `WrittenRecords` | `tarp_written_records_total` | Put and Delete records published by those calls |

Get counts its first lookup once, including when a concurrent update requires
a retry. At snapshot capture, BatchGet classifies each distinct key once as a
hit, miss or missing key. Every additional occurrence in the same call adds
one to `BatchGetDuplicateInputs`. Keys are compared by their encoded bytes,
including when a TypedDB key codec maps different inputs to the same bytes.

For `BatchGet([A, B, A, C, C])`, suppose A is cached, B is live but cold and
C is absent. The call adds one hit, one miss, one missing key and two duplicate
inputs. It reads B's record once. BatchGet preserves LRU contents and recency,
so a second identical call adds the same counts if the DB is otherwise idle.
For a cold live A, `BatchGet([A, A, A])` adds one miss and two duplicate
inputs. Three separate `Get(A)` calls add one miss and two hits if the first
call caches A and it stays cached.

An empty or invalid batch, a failure before snapshot capture, `Scan`, `ScanPrefix`,
`Keys`, `KeysPrefix`, Backup and Compact contribute zero to these four counters.
A subsequent DATA read or typed value decode error retains the captured counts. The duplicate
counter also covers cached and absent keys, both of which require no DATA read.

Two nonempty calls sharing a publication contribute two to WriteCommits
and one to WriteGroups. For a window with publications, divide the change
in WriteCommits by the change in WriteGroups to measure calls per group.
A group can include many records. Rotations and staged writes use different
numbers of syncs.

BatchPut counts one commit and every input record, including repeated keys.
BatchDelete counts one commit and one record per distinct deleted key.
Empty and rejected writes contribute zero. After a publication error the
snapshot reflects the last state made visible in memory. Recovery establishes
the selected disk state on the next Open. Each Open reconstructs storage
gauges, starts with a cold cache and resets all counters. Close retains the
final numeric snapshot for callers holding that DB handle.

## Commit phase telemetry

Set `Options.CommitTelemetry` when opening a DB and call `db.CommitStats()`
once per scrape. `DB` and `TypedDB` return the same independent snapshot for
the open handle. Counters reset on Open and remain readable after Close.
Collection uses bounded memory and constant scrape work independent of the
data size, with no file I/O or acquisition of the writer gate. Disabled
telemetry returns a zero snapshot. Writes record their phases after leaving
the writer gate.

| Phase | Measured work |
| --- | --- |
| `writer_wait` | Queue and writer gate wait. For joined callers this includes waiting for the group result. |
| `prepare` | Engine input validation and staging outside the measured append and publication work. Typed codec work before engine admission is outside this phase. |
| `data_append` | Encoding and appending DATA to the active segment. On the `staged` path, this includes reading the input spool and staging index changes while building private DATA. |
| `data_sync` | Sync of the appended DATA. For a staged commit, the observation sums sync times across all its private DATA files. |
| `current_publication` | Opening the CURRENT directory, renaming its marker and syncing the directory. On the `staged` path, this includes publishing the catalog that selects the private DATA. |
| `rotation` | Creating and making the new active DATA segment durable and publishing its catalog and CURRENT. An ordinary write on the `rotation` path records one aggregate phase in place of the three separate append, sync and publication observations. |
| `memory_publication` | Preparing cache entries and making the durable changes visible through the in-memory index and counters. |

Physical phases are charged once to the first participating call. Other
callers sharing its result use the `joined` path, including wait time through
the shared publication. `Path` also includes `append`, `rotation`, `staged`,
and `none` for an ordinary call that
ends before choosing an append path. `Outcome` is `committed`, `not_applied`,
`unknown`, or `noop`. A known durable commit can have a committed outcome even
if a later step returns an error. The `noop` outcome identifies a successful
call that has no records to publish. Foreground calls rejected by DB admission
have no phase observations. Backup, checkpoint and compaction work does not
add phase observations, though their use of the writer gate can contribute to
foreground wait. Counts represent calls reaching the phase. A failed attempt
records just the phases it reached, and an enabled collector returns series
after their first observation.

For a Prometheus collector, export one histogram named
`tarp_commit_phase_duration_seconds` with the `phase`, `path`, and `outcome`
labels. Convert each entry in `Bounds` to seconds for its matching cumulative
`Buckets` count, pass `Count` as the observation count, and divide
`TotalNanoseconds` by one billion for the sum. The implicit `+Inf` bucket uses
`Count`. Use `rate(tarp_commit_phase_duration_seconds_sum[5m])` for cumulative
phase work per wall-clock second. The writer-wait series can exceed one
second of work per second when multiple writers are queued.

## Recovery report

Both `DB` and `TypedDB` expose `RecoveryInfo()` as an immutable report of the
last successful Open of that handle. It remains available after Close and can
be logged once to explain startup time. Ongoing writes and index refreshes
leave the report unchanged.

| Field | Measures |
| --- | --- |
| `Path` | New database, authoritative DATA replay, eager checkpoint import and suffix replay, or fast checkpoint replay using authenticated INDEX pages |
| `Reason` | Why fast checkpoint replay was skipped or abandoned, including missing or unusable checkpoint metadata, replay budget, option limits, and the chosen validation or index mode |
| `LastUserSequence`, `CheckpointID`, `CoveredSequence` | The recovered frontier and selected INDEX coverage at Open, even if it rebuilt from DATA |
| `ChangedDataBytes`, `ChangedDataBytesExact` | Logical committed lengths including headers beyond the INDEX's physical coverage. An inexact value is a lower bound, and an inexact zero means Open could not estimate it |
| `ReplayBudgetBytes` | The fast replay byte limit at Open. Zero indicates that Open had no fast replay path configured |

### Running checkpoint status

Use `IndexCheckpointStatus(ctx)` on a raw or typed DB for the current changed
DATA budget. It captures a point-in-time frontier, authenticates the selected
INDEX tip's metadata outside the writer gate, and compares its covered layout
with selected DATA lengths. It performs no DATA reads. `LastUserSequence`,
`CheckpointID`, and `CoveredSequence` identify the captured state.
`ChangedDataBytes` and `ChangedDataBytesExact` report the coverage estimate,
including headers, and `ReplayBudgetBytes` gives the fast replay limit.
`Reason` distinguishes missing or unusable checkpoint metadata from a
reported change set that exceeds the budget. Absent or unusable metadata
reports an inexact zero.

Changed DATA includes cleaner replacements even at an unchanged user sequence.
Use the report to schedule [`RefreshIndex`](../README.md#refreshing-the-index-on-long-running-databases)
with headroom for normal writes and cleaner replacements. Open still checks
the required INDEX ancestors, selected DATA, and configured limits before
choosing fast replay.

## Collecting from a Go server

This collector exposes two of the fields above. Place it in the server module
with imports for `github.com/anaregdesign/tarp` and
`github.com/prometheus/client_golang/prometheus`.

```go
var (
	liveKeys = prometheus.NewDesc("tarp_live_keys", "Keys in the live index.", nil, nil)
	commits  = prometheus.NewDesc("tarp_write_commits_total", "Foreground writes published since Open.", nil, nil)
)

type dbCollector struct{ db *tarp.DB }

func (c dbCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- liveKeys
	ch <- commits
}

func (c dbCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.db.Stats()
	ch <- prometheus.MustNewConstMetric(liveKeys, prometheus.GaugeValue, float64(s.LiveKeys))
	ch <- prometheus.MustNewConstMetric(commits, prometheus.CounterValue, float64(s.WriteCommits))
}
```

Register `dbCollector{db}` with the registry served at `/metrics`.
Emit each cumulative counter directly on every scrape. If a server hosts
multiple databases, identify them with a bounded set of configured names.
Record request latency with a server-side histogram around the operation.

Use `rate(tarp_written_records_total[5m]) / rate(tarp_write_commits_total[5m])`
for records per commit over a five-minute window with writes. For cache hit
ratio, divide the hit rate by the sum of hit and miss rates over a window
with lookups of live keys. Missing keys and duplicate inputs each have their
own counter and contribute to neither side of this ratio. The mixed batch
above has a hit ratio of 50%. A growing
obsolete-byte gauge alongside stable live bytes indicates retained history
from overwrites and deletes.

See the [runnable Stats example](../stats_test.go) and
[Prometheus custom collector documentation](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus#Collector).

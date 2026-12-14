// Package tarp implements a file-backed key-value store. One process owns the
// database directory, and goroutines can share the open [DB]. Single-key
// operations are linearizable. A call that publishes new records syncs the
// DATA and commit frontier before returning success. Concurrent calls can
// share that publication in queue order. A lone writer starts immediately.
//
// # Opening a database and choosing codecs
//
// Use [Open] with Options{} to create or reopen a database with the defaults.
// Use [CreateSorted] or [CreateSortedTyped] to create and open a new B+tree
// database from a single-pass stream of strictly increasing encoded keys.
// Use [OpenContext] to bound startup recovery or [OpenExisting] when a missing
// database should fail startup. The owner calls [DB.Close] to release the
// directory. The default index is a paged B+tree with a 128 MiB working-memory
// budget (or 8 MiB for DB-local dirty write-back when sharing a [CachePool]).
// [IndexMemory] keeps all key locations in an in-memory hash index.
// Pass [NewCachePool] in [Options.CachePool] to share clean cached values and
// clean B+tree pages across multiple DB handles in one process.
//
// The byte API accepts nonempty keys and arbitrary values, including empty
// values. Callers own the returned slices and keep input slices stable until
// each call returns. For Go values, [OpenTyped] returns an owning handle.
// [Bind] lends a typed view of a DB that is already open. Use [NewCodec] to
// store supported Go values such as structs, slices and maps. Use [NewOrderedCodec] for keys
// whose field order should determine range scan order, such as jobs ordered
// by queue and priority. Use the same encodings across reopens and restores.
//
// # Reading consistent data
//
// For one key, use [DB.Get] and check for [ErrNotFound] with [errors.Is].
// Use [DB.GetContext] or [Snapshot.GetContext] when a point read should
// observe the caller's cancellation while waiting for DATA repair.
// For a known list of keys, [DB.BatchGet] returns one result per input at one
// point in time. Check each result's Found field. For a report that combines
// several lookups or scans while writes continue, capture one [DB.Snapshot],
// use it for every read, and close it when finished to release its segment pins.
// Use [Snapshot.GetAppendContext] with dst[:0] to reuse a caller-owned buffer
// across point reads.
//
// To enumerate keys, use [DB.Keys] or [DB.KeysPrefix]. These read the index
// alone. To export values as well, use [DB.Scan] or [DB.ScanPrefix]. For
// sorted results, [DB.KeysRange] and [DB.ScanRange] traverse half-open bounds
// in encoded-key order. Use [PrefixRange] to restrict an ordered scan to a
// prefix and [WithReverse] for descending order. Each iteration on a DB
// captures a fresh view. Check the error yielded by the iterator.
//
// # Writing related changes
//
// [DB.Put] upserts one key and [DB.Delete] removes one existing key. To commit
// several upserts together, use [DB.BatchPut]. [DB.BatchDelete] removes a set
// of keys atomically and fails if any key is missing. To publish a result and
// remove its pending job in one commit, queue both operations in a [WriteBatch]
// and call [DB.Apply]. A delete in this batch succeeds even if the key is absent.
// [DB.WriteBatchSizer] plans an upper bound from encoded lengths before copying
// inputs to a batch.
//
// If a write fails, use [errors.As] to inspect the [OpError] when present.
// An [Unknown] database commit requires closing the handle, reopening the
// database and checking its state before deciding whether to retry.
//
// # Backup and maintenance
//
// Use [DB.Backup] to capture a consistent copy while an application keeps
// writing. [DB.BackupWithSnapshot] provides a read view of the exact backup cut.
// [DB.PrepareBackup] reports that cut's encoded image size before starting
// a destination copy.
// [VerifyBackup] checks the backup and reports its size requirements.
// [Restore] publishes a new, closed database at a fresh destination. During
// v0 each revision reads and writes its current database and backup formats.
// [InspectKey] reads a committed value from a stopped database without changing
// its files.
//
// Open starts an incremental compaction worker. [DB.Stats] reports storage
// and cache activity, and [DB.AutoCompactionStatus] reports the worker's
// progress. For a full DATA checkpoint, call [DB.Compact]. [WithKeyOrder]
// clusters retained records by encoded key. Compaction uses PARITY to recover
// sealed DATA. If a live value cannot be recovered, the checkpoint returns
// [ErrDataUnavailable] and the key stays in the index.
// Allow temporary space for compaction and backups.
//
// [DB.CheckpointIndex] builds a standalone index checkpoint. [DB.RefreshIndex]
// updates a usable checkpoint with changed DATA and an INDEX overlay.
// [Full] validation checks all committed DATA during Open. The default [Indexed]
// with B+tree can reuse authenticated INDEX pages and replay changed DATA
// within its budget. Use [DB.IndexCheckpointStatus] to schedule refreshes and
// [DB.RecoveryInfo] to report the path used at Open. Reads verify covered DATA
// records. [DB.Scrub] checks a pinned cut of committed DATA online.
// See the repository's durability contract for storage assumptions.
package tarp

package tarp_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/anaregdesign/tarp"
)

func ExampleDB_Stats() {
	dir, err := os.MkdirTemp("", "tarp-stats-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	db, err := tarp.OpenTyped(dir, tarp.Options{}, tarp.StringCodec{}, tarp.StringCodec{})
	if err != nil {
		panic(err)
	}
	defer db.Close()
	if err := db.BatchPut([]tarp.TypedEntry[string, string]{
		{Key: "state", Value: "done"}, {Key: "result", Value: "report.pdf"},
	}); err != nil {
		panic(err)
	}
	s := db.Stats()
	fmt.Println(s.LiveKeys, s.WriteCommits, s.WrittenRecords)
	// Output: 2 1 2
}

func TestStatsSnapshotDoesNotAllocate(t *testing.T) {
	db := openPublicDB(t, t.TempDir(), tarp.Options{})
	if allocs := testing.AllocsPerRun(100, func() { _ = db.Stats() }); allocs != 0 {
		t.Fatalf("Stats allocated %v times per snapshot", allocs)
	}
}

func TestOwnerStatsIncludeViewOperationsAndRetainFinalSnapshot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	opts := tarp.Options{ValueCacheBudgetBytes: 130} // one single-byte key and value
	raw, err := tarp.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	db, err := tarp.Bind(raw, tarp.StringCodec{}, tarp.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.BatchPut([]tarp.TypedEntry[string, string]{
		{Key: "a", Value: "1"}, {Key: "b", Value: "2"}, {Key: "a", Value: "3"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.BatchGet([]string{"a", "b", "b", "absent"}); err != nil {
		t.Fatal(err)
	}
	if err := db.BatchDelete([]string{"b", "b"}); err != nil {
		t.Fatal(err)
	}
	want := tarp.Stats{
		LiveKeys: 1, LiveRecordBytes: 50, SelectedSegments: 1, SelectedDataBytes: 263,
		ObsoletePutBytes: 100, TombstoneBytes: 49, MissingKeyLookups: 1,
		BatchGetDuplicateInputs: 1, WriteCommits: 2, WriteGroups: 2, WrittenRecords: 4,
		ValueCache: tarp.ValueCacheStats{UsedBytes: 130, LimitBytes: 130, Hits: 1, Misses: 1, Evictions: 2},
	}
	if s := raw.Stats(); s != want {
		t.Fatalf("raw stats after view operations = %+v, want %+v", s, want)
	}
	// The default B+tree seals the nonempty log for its Close checkpoint.
	afterClose := want
	afterClose.SelectedSegments++
	afterClose.SelectedDataBytes += 64
	// Scrape while Close releases the DB, and once more after shutdown.
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Go(func() {
		close(start)
		for range 1000 {
			if s := raw.Stats(); s != want && s != afterClose {
				t.Errorf("snapshot during Close = %+v", s)
				return
			}
		}
	})
	<-start
	err = raw.Close()
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if s := raw.Stats(); s != afterClose {
		t.Fatalf("final snapshot = %+v, want %+v", s, afterClose)
	}
	next, err := tarp.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	want = afterClose
	want.ValueCache = tarp.ValueCacheStats{LimitBytes: 130}
	want.BatchGetDuplicateInputs, want.WriteGroups = 0, 0
	want.MissingKeyLookups, want.WriteCommits, want.WrittenRecords = 0, 0, 0
	if s := next.Stats(); s != want {
		t.Fatalf("reopened: %+v, want %+v", s, want)
	}
}

func TestCommitStatsTrackForegroundPathsAndSnapshotLifetime(t *testing.T) {
	db := openPublicDB(t, t.TempDir(), tarp.Options{})
	if err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if s := db.CommitStats(); s.Enabled || len(s.Bounds) != 0 || len(s.Series) != 0 {
		t.Fatalf("disabled commit stats = %+v", s)
	}

	options := tarp.Options{
		IndexMode: tarp.IndexMemory, MaxRecordBytes: 1024, TargetSegmentBytes: 1100, CommitTelemetry: true,
	}
	dir := filepath.Join(t.TempDir(), "db")
	owner, err := tarp.OpenTyped(dir, options, tarp.StringCodec{}, tarp.BytesCodec{})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if s := owner.CommitStats(); !s.Enabled || len(s.Bounds) == 0 || len(s.Series) != 0 {
		t.Fatalf("initial commit stats = %+v", s)
	}
	var batch tarp.TypedWriteBatch[string, []byte]
	batch.Put("key", bytes.Repeat([]byte("x"), 700))
	for range 2 {
		if err := owner.Apply(&batch); err != nil {
			t.Fatal(err)
		}
	}
	var noOp tarp.TypedWriteBatch[string, []byte]
	noOp.Delete("absent")
	if err := owner.Apply(&noOp); err != nil {
		t.Fatal(err)
	}
	if err := owner.Delete("absent"); !errors.Is(err, tarp.ErrNotFound) {
		t.Fatalf("Delete returned %v, want ErrNotFound", err)
	}
	if s := owner.Stats(); s.WriteCommits != 2 {
		t.Fatalf("published commits = %d, want 2", s.WriteCommits)
	}
	stats := owner.CommitStats()
	want := map[[3]string]bool{
		{"append", "committed", "writer_wait"}:          true,
		{"append", "committed", "prepare"}:              true,
		{"append", "committed", "data_append"}:          true,
		{"append", "committed", "data_sync"}:            true,
		{"append", "committed", "current_publication"}:  true,
		{"append", "committed", "memory_publication"}:   true,
		{"rotation", "committed", "writer_wait"}:        true,
		{"rotation", "committed", "prepare"}:            true,
		{"rotation", "committed", "rotation"}:           true,
		{"rotation", "committed", "memory_publication"}: true,
		{"none", "noop", "writer_wait"}:                 true,
		{"none", "noop", "prepare"}:                     true,
		{"none", "not_applied", "writer_wait"}:          true,
		{"none", "not_applied", "prepare"}:              true,
	}
	for _, phase := range stats.Series {
		key := [3]string{phase.Path, phase.Outcome, phase.Phase}
		if !want[key] || phase.Count != 1 || len(phase.Buckets) != len(stats.Bounds) || phase.Buckets[len(phase.Buckets)-1] != 1 {
			t.Fatalf("unexpected phase = %+v", phase)
		}
		for i := range phase.Buckets {
			wantCount := uint64(0)
			if phase.TotalNanoseconds <= uint64(stats.Bounds[i]) {
				wantCount = 1
			}
			if phase.Buckets[i] != wantCount {
				t.Fatalf("phase %v bucket %d count = %d, want %d", key, i, phase.Buckets[i], wantCount)
			}
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Fatalf("missing series: %v", want)
	}
	modified := owner.CommitStats()
	modified.Bounds[0] = 0
	modified.Series[0].Phase = "changed"
	modified.Series[0].Buckets[0] = 100
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if got := owner.CommitStats(); !reflect.DeepEqual(got, stats) {
		t.Fatalf("final commit stats changed: %+v", got)
	}
	reopened := openPublicDB(t, dir, options)
	if got := reopened.CommitStats(); !got.Enabled || len(got.Series) != 0 {
		t.Fatalf("reopened stats retained observations: %+v", got)
	}
}

func TestCommitStatsTrackStagedCommit(t *testing.T) {
	db := openPublicDB(t, t.TempDir(), tarp.Options{CommitTelemetry: true})
	if err := db.ApplyStaged(t.Context(), func(yield func(tarp.StagedMutation, error) bool) {
		yield(tarp.StagedMutation{Key: []byte("entry"), Value: []byte("result")}, nil)
	}); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		"writer_wait": true, "prepare": true, "data_append": true, "data_sync": true,
		"current_publication": true, "memory_publication": true,
	}
	for _, phase := range db.CommitStats().Series {
		if phase.Path != "staged" || phase.Outcome != "committed" || phase.Count != 1 || !want[phase.Phase] {
			t.Fatalf("unexpected staged series: %+v", phase)
		}
		delete(want, phase.Phase)
	}
	if len(want) != 0 {
		t.Fatalf("missing staged phases: %v", want)
	}
}

package benchmark

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	rand "math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anaregdesign/tarp"
	"github.com/anaregdesign/tarp/internal/engine"
)

const (
	checkpointComparisonValueBytes = 16 << 10
	checkpointComparisonEpochs     = 2
	checkpointComparisonPuts       = 512
)

type checkpointComparisonTrial struct {
	Revision          string                     `json:"revision"`
	Round             int                        `json:"round"`
	Index             string                     `json:"index"`
	Updates           string                     `json:"updates"`
	KeyBytes          int                        `json:"key_bytes"`
	Arm               string                     `json:"arm"`
	SegmentTarget     int64                      `json:"segment_target_bytes"`
	SelectedDATA      uint64                     `json:"selected_data_bytes"`
	SelectedSegments  uint64                     `json:"selected_segments"`
	MemoryLimit       uint64                     `json:"memory_limit_bytes"`
	CacheFileBefore   uint64                     `json:"cgroup_file_bytes_before"`
	CacheFileAfter    uint64                     `json:"cgroup_file_bytes_after"`
	CacheFileRefaults uint64                     `json:"cgroup_file_refaults"`
	ProcessReadBytes  uint64                     `json:"process_read_bytes"`
	CheckpointNS      int64                      `json:"checkpoint_ns"`
	JoinNS            int64                      `json:"join_ns"`
	ElapsedNS         int64                      `json:"elapsed_ns"`
	PutNS             []int64                    `json:"put_ns"`
	OverlapSlots      []int                      `json:"overlap_slots"`
	VerifiedKeys      uint64                     `json:"verified_keys"`
	VerifiedSequence  uint64                     `json:"verified_sequence"`
	PutSpans          []checkpointComparisonSpan `json:"put_spans,omitempty"`
	CheckpointPhases  []checkpointComparisonSpan `json:"checkpoint_phases,omitempty"`
}

type checkpointComparisonSpan struct {
	Phase   string `json:"phase,omitempty"`
	Epoch   int    `json:"epoch"`
	StartNS int64  `json:"start_ns"`
	EndNS   int64  `json:"end_ns"`
}

type checkpointComparisonTrace struct {
	mu     sync.Mutex
	origin time.Time
	epoch  int
	phases []checkpointComparisonSpan
}

var openCheckpointComparisonTrace func(string, tarp.Options, *checkpointComparisonTrace) (*tarp.DB, error)

func (trace *checkpointComparisonTrace) begin(epoch int, origin time.Time) {
	trace.mu.Lock()
	trace.origin, trace.epoch = origin, epoch
	trace.mu.Unlock()
}

func (trace *checkpointComparisonTrace) observe(phase string, start, end time.Time) {
	trace.mu.Lock()
	defer trace.mu.Unlock()
	if trace.origin.IsZero() || start.Before(trace.origin) {
		return
	}
	trace.phases = append(trace.phases, checkpointComparisonSpan{
		Phase: phase, Epoch: trace.epoch, StartNS: start.Sub(trace.origin).Nanoseconds(), EndNS: end.Sub(trace.origin).Nanoseconds(),
	})
}

func (trace *checkpointComparisonTrace) finish() []checkpointComparisonSpan {
	trace.mu.Lock()
	defer trace.mu.Unlock()
	trace.origin = time.Time{}
	return trace.phases
}

// The driver runs one timed arm per process. The campaign interleaves revisions
// and arms on one runner, cloning one closed seed for every process.
func TestCheckpointComparison(t *testing.T) {
	step := os.Getenv("TARP_CHECKPOINT_STEP")
	if step == "" {
		t.Skip("set TARP_CHECKPOINT_STEP through the checkpoint comparison campaign")
	}
	seed := os.Getenv("TARP_CHECKPOINT_SEED")
	mib, err := strconv.Atoi(os.Getenv("TARP_CHECKPOINT_MIB"))
	if seed == "" || err != nil || (mib != 320 && mib != 768) {
		t.Fatal("checkpoint comparison requires a private seed path and a known fixture size")
	}
	keyCount := (mib << 20) / checkpointComparisonValueBytes
	keyBytes := 8
	if mib == 320 {
		keyBytes = 280
	}
	value := make([]byte, checkpointComparisonValueBytes)
	random := rand.NewPCG(162, 1)
	for offset := 0; offset < len(value); offset += 8 {
		binary.LittleEndian.PutUint64(value[offset:], random.Uint64())
	}
	if step == "seed" {
		seedCheckpointComparison(t, seed, keyCount, keyBytes, value)
		return
	}
	if step != "measure" {
		t.Fatalf("unknown checkpoint comparison step %q", step)
	}
	runCheckpointComparison(t, seed, keyCount, keyBytes, value)
}

func checkpointComparisonRecord(value []byte, key, version, keyBytes int) []byte {
	binary.BigEndian.PutUint64(value, uint64(key))
	binary.BigEndian.PutUint64(value[8:], uint64(version))
	encoded := make([]byte, keyBytes)
	binary.BigEndian.PutUint64(encoded, uint64(key))
	copy(encoded[8:], value[16:])
	return encoded
}

func seedCheckpointComparison(t *testing.T, seed string, keyCount, keyBytes int, value []byte) {
	t.Helper()
	db, err := tarp.Open(seed, tarp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for start := 0; start < keyCount; start += 256 {
		entries := make([]tarp.Entry, 0, 256)
		for key := start; key < min(start+256, keyCount); key++ {
			payload := bytes.Clone(value)
			entries = append(entries, tarp.Entry{Key: checkpointComparisonRecord(payload, key, 0, keyBytes), Value: payload})
		}
		if err := db.BatchPut(entries); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Compact(t.Context(), tarp.WithKeyOrder()); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().LiveKeys; got != uint64(keyCount) {
		t.Fatalf("seed has %d live keys, want %d", got, keyCount)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func runCheckpointComparison(t *testing.T, seed string, keyCount, keyBytes int, value []byte) {
	t.Helper()
	trial := checkpointComparisonTrial{
		Revision: os.Getenv("TARP_CHECKPOINT_REVISION"),
		Index:    os.Getenv("TARP_CHECKPOINT_INDEX"),
		Updates:  os.Getenv("TARP_CHECKPOINT_UPDATES"),
		KeyBytes: keyBytes,
		Arm:      os.Getenv("TARP_CHECKPOINT_ARM"),
	}
	round, err := strconv.Atoi(os.Getenv("TARP_CHECKPOINT_ROUND"))
	if err != nil || round < 1 || round > 3 || trial.Revision == "" {
		t.Fatal("invalid checkpoint comparison revision or round")
	}
	trial.Round = round
	opts := tarp.Options{OpenValidation: tarp.Full}
	switch trial.Index {
	case "btree":
		opts.IndexMode = tarp.IndexBTree
	case "memory":
		opts.IndexMode = tarp.IndexMemory
	default:
		t.Fatalf("unknown index %q", trial.Index)
	}
	if trial.Updates != "first" && trial.Updates != "spread" {
		t.Fatalf("unknown updates %q", trial.Updates)
	}
	if trial.Arm != "foreground" && trial.Arm != "source" && trial.Arm != "ordered" {
		t.Fatalf("unknown checkpoint comparison arm %q", trial.Arm)
	}

	dir := filepath.Join(t.TempDir(), "db")
	measurementCloneClosed(t, seed, dir)
	var db *tarp.DB
	var phaseTrace *checkpointComparisonTrace
	if os.Getenv("TARP_CHECKPOINT_TRACE_OVERLAP") == "1" {
		if trial.Index != "btree" || trial.Arm != "source" || keyCount != (768<<20)/checkpointComparisonValueBytes {
			t.Fatal("overlap trace requires the B+tree source-order pressure arm")
		}
		if openCheckpointComparisonTrace == nil {
			t.Fatal("overlap trace requires the instrumented baseline")
		}
		phaseTrace = &checkpointComparisonTrace{}
		db, err = openCheckpointComparisonTrace(dir, opts, phaseTrace)
	} else {
		db, err = tarp.OpenExisting(t.Context(), dir, opts)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	// Reestablish process-local certification on every arm outside timing.
	if _, err := db.Compact(t.Context(), tarp.WithKeyOrder()); err != nil {
		t.Fatal(err)
	}
	trial.SegmentTarget = engine.Observe((*engine.DB)(db)).Options().TargetSegmentBytes
	base := db.Stats()
	trial.SelectedDATA = base.SelectedDataBytes
	trial.SelectedSegments = base.SelectedSegments
	trial.MemoryLimit = checkpointComparisonNumber(t, "/sys/fs/cgroup/memory.max")
	if trial.SegmentTarget != 256<<20 || base.LiveKeys != uint64(keyCount) || base.SelectedSegments < 3 {
		t.Fatalf("wrong checkpoint fixture: target %d, stats %+v", trial.SegmentTarget, base)
	}
	if base.LiveRecordBytes >= 768<<20 && trial.SelectedDATA <= trial.MemoryLimit {
		t.Fatal("the pressure fixture must exceed the enforced memory limit")
	}

	// Give each checkpoint a nonempty log before capture. Between epochs the
	// preceding epoch supplies this log. Identical calls run in every arm.
	if err := db.Put(checkpointComparisonRecord(value, 0, 1, keyBytes), value); err != nil {
		t.Fatal(err)
	}
	expected := make([]int, keyCount)
	expected[0] = 1
	before := checkpointComparisonMemory(t)
	readBefore := checkpointComparisonReadBytes(t)
	origin := time.Now()
	for epoch := range checkpointComparisonEpochs {
		if phaseTrace != nil {
			phaseTrace.begin(epoch+1, origin)
		}
		done := make(chan checkpointInterval, 1)
		if trial.Arm != "foreground" {
			started := make(chan struct{})
			go func() {
				window := checkpointInterval{start: time.Now()}
				close(started)
				window.err = runKeyCheckpoint(t.Context(), db, trial.Arm)
				window.end = time.Now()
				done <- window
			}()
			<-started
		}
		var calls [checkpointComparisonPuts]repackCall
		for call := range calls {
			slot := epoch*len(calls) + call
			key, update := 0, slot+2
			if trial.Updates == "spread" {
				key = (slot*7919 + round*997) % keyCount
			}
			expected[key] = update
			encoded := checkpointComparisonRecord(value, key, update, keyBytes)
			calls[call].begin = time.Now()
			err = db.Put(encoded, value)
			calls[call].end = time.Now()
			if err != nil {
				break
			}
		}
		var window checkpointInterval
		if trial.Arm != "foreground" {
			window = <-done
			if window.err != nil {
				t.Fatal(window.err)
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		if trial.Arm != "foreground" {
			trial.CheckpointNS += window.end.Sub(window.start).Nanoseconds()
			trial.JoinNS += max(0, window.end.Sub(calls[len(calls)-1].end).Nanoseconds())
		}
		for _, call := range calls {
			if call.begin.Before(window.end) && call.end.After(window.start) {
				trial.OverlapSlots = append(trial.OverlapSlots, len(trial.PutNS))
			}
			trial.PutNS = append(trial.PutNS, call.end.Sub(call.begin).Nanoseconds())
			if phaseTrace != nil {
				trial.PutSpans = append(trial.PutSpans, checkpointComparisonSpan{
					Epoch: epoch + 1, StartNS: call.begin.Sub(origin).Nanoseconds(), EndNS: call.end.Sub(origin).Nanoseconds(),
				})
			}
		}
	}
	trial.ElapsedNS = time.Since(origin).Nanoseconds()
	if phaseTrace != nil {
		trial.CheckpointPhases = phaseTrace.finish()
	}
	trial.ProcessReadBytes = checkpointComparisonReadBytes(t) - readBefore
	after := checkpointComparisonMemory(t)
	trial.CacheFileBefore, trial.CacheFileAfter = before["file"], after["file"]
	trial.CacheFileRefaults = after["workingset_refault_file"] - before["workingset_refault_file"]
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	verifyCheckpointComparison(t, dir, opts, expected, value, &trial)
	data, err := json.Marshal(trial)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("CHECKPOINT_COMPARISON %s\n", data)
}

func verifyCheckpointComparison(t *testing.T, dir string, opts tarp.Options, expected []int, value []byte, trial *checkpointComparisonTrial) {
	t.Helper()
	db, err := tarp.OpenExisting(t.Context(), dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	seen := make([]bool, len(expected))
	for entry, err := range db.Scan(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		if len(entry.Key) != trial.KeyBytes {
			t.Fatalf("unexpected encoded key length %d", len(entry.Key))
		}
		key := binary.BigEndian.Uint64(entry.Key)
		if key >= uint64(len(expected)) || seen[key] {
			t.Fatalf("unexpected or duplicate key %d", key)
		}
		encoded := checkpointComparisonRecord(value, int(key), expected[key], trial.KeyBytes)
		if !bytes.Equal(encoded, entry.Key) || !bytes.Equal(value, entry.Value) {
			t.Fatalf("incorrect value for key %d", key)
		}
		seen[key] = true
		trial.VerifiedKeys++
	}
	trial.VerifiedSequence = engine.Observe((*engine.DB)(db)).Frontier().LastUserSequence
	if trial.VerifiedKeys != uint64(len(expected)) ||
		trial.VerifiedSequence != uint64(len(expected)+1+checkpointComparisonEpochs*checkpointComparisonPuts) {
		t.Fatalf("unexpected reopened state: keys=%d sequence=%d", trial.VerifiedKeys, trial.VerifiedSequence)
	}
}

func checkpointComparisonNumber(t *testing.T, path string) uint64 {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func checkpointComparisonMemory(t *testing.T) map[string]uint64 {
	t.Helper()
	data, err := os.ReadFile("/sys/fs/cgroup/memory.stat")
	if err != nil {
		t.Fatal(err)
	}
	stats := make(map[string]uint64, 2)
	for line := range strings.SplitSeq(string(data), "\n") {
		name, value, found := strings.Cut(line, " ")
		if !found || (name != "file" && name != "workingset_refault_file") {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		stats[name] = n
	}
	if len(stats) != 2 {
		t.Fatal("missing cgroup file or file-refault counters")
	}
	return stats
}

func checkpointComparisonReadBytes(t *testing.T) uint64 {
	t.Helper()
	data, err := os.ReadFile("/proc/self/io")
	if err != nil {
		t.Fatal(err)
	}
	n, err := containerBatchCounter(data, "read_bytes")
	if err != nil {
		t.Fatal(err)
	}
	return n
}

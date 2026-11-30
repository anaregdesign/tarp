package engine

import (
	"bytes"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anaregdesign/tarp/internal/storage"
)

func TestCommitStatsRetainThisAttemptOutcomeAtFaultCuts(t *testing.T) {
	for _, test := range []struct {
		point, path, phase, outcome string
		result                      Outcome
		rotate                      bool
	}{
		{"data.sync:before", "append", "data_sync", "not_applied", NotApplied, false},
		{"current.rename:after", "append", "current_publication", "unknown", Unknown, false},
		{"rotation.close:after", "rotation", "rotation", "committed", Committed, true},
	} {
		t.Run(test.point, func(t *testing.T) {
			var armed atomic.Bool
			injected := errors.New("foreground fault")
			db, err := OpenWithIO(t.TempDir(), Options{
				IndexMode: IndexMemory, MaxRecordBytes: 1024, TargetSegmentBytes: 1100, CommitTelemetry: true,
			}, &storage.IO{Hook: func(point string) error {
				if point == test.point && armed.CompareAndSwap(true, false) {
					return injected
				}
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			value := bytes.Repeat([]byte("x"), 700)
			if test.rotate {
				if err := db.Put([]byte("first"), value); err != nil {
					t.Fatal(err)
				}
			}
			armed.Store(true)
			err = db.ApplyMixed(1, func(int) MixedOp { return MixedOp{Key: []byte("second"), Value: value} })
			op, ok := err.(*OpError)
			if !ok || op.Outcome != test.result || !errors.Is(err, injected) {
				t.Fatalf("ApplyMixed result = %v, want %s", err, test.result)
			}
			afterFault := db.CommitStats()
			if err := db.ApplyMixed(0, func(int) MixedOp { return MixedOp{} }); !errors.Is(err, ErrUnhealthy) {
				t.Fatalf("subsequent Apply = %v, want ErrUnhealthy", err)
			}
			if got := db.CommitStats(); !reflect.DeepEqual(got, afterFault) {
				t.Fatalf("rejected admission changed commit stats: %+v", got)
			}
			var failedPhase, memoryAfterFailedPhase bool
			for _, phase := range afterFault.Series {
				if phase.Path == test.path && phase.Outcome == test.outcome {
					failedPhase = failedPhase || phase.Phase == test.phase && phase.Count == 1
					memoryAfterFailedPhase = memoryAfterFailedPhase || phase.Phase == "memory_publication"
				}
			}
			if !failedPhase || memoryAfterFailedPhase {
				t.Fatalf("unexpected phase set after fault: %+v", afterFault.Series)
			}
		})
	}
}

func TestCommitStatsScrapeDoesNotWaitForWriterGate(t *testing.T) {
	waiting := make(chan struct{})
	db, err := OpenWithHooks(t.TempDir(), Options{CommitTelemetry: true}, nil, &Hooks{
		WriterWait: func(acquired bool) {
			if !acquired {
				close(waiting)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.writer.Lock()
	locked := true
	defer func() {
		if locked {
			db.writer.Unlock()
		}
	}()
	writeDone := make(chan error, 1)
	go func() { writeDone <- db.Put([]byte("key"), []byte("value")) }()
	<-waiting
	scraped := make(chan bool, 1)
	go func() { scraped <- db.CommitStats().Enabled }()
	select {
	case enabled := <-scraped:
		if !enabled {
			t.Fatal("CommitStats disabled")
		}
	case <-time.After(time.Second):
		t.Fatal("CommitStats blocked on the writer gate")
	}
	db.writer.Unlock()
	locked = false
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	for _, phase := range db.CommitStats().Series {
		if phase.Phase == "writer_wait" && phase.Count == 1 && phase.TotalNanoseconds > 0 {
			return
		}
	}
	t.Fatal("CommitStats omitted the writer wait")
}

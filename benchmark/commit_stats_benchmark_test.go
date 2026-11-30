package benchmark

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/anaregdesign/tarp"
)

func BenchmarkCommitTelemetry(b *testing.B) {
	for _, count := range []int{1, 32} {
		for _, enabled := range []bool{false, true} {
			b.Run(fmt.Sprintf("batch=%d/enabled=%t", count, enabled), func(b *testing.B) {
				db, err := tarp.Open(b.TempDir(), tarp.Options{CommitTelemetry: enabled})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() {
					if err := db.Close(); err != nil {
						b.Error(err)
					}
				})
				var batch tarp.WriteBatch
				payload := bytes.Repeat([]byte{'v'}, 1024)
				for i := range count {
					batch.Put(fmt.Appendf(nil, "record-%02d", i), payload)
				}
				b.ReportAllocs()
				for b.Loop() {
					if err := db.Apply(&batch); err != nil {
						b.Fatal(err)
					}
				}
				if s := db.Stats(); s.WriteCommits != uint64(b.N) || s.WrittenRecords != uint64(b.N)*uint64(count) {
					b.Fatalf("committed work = %+v, want %d commits of %d records", s, b.N, count)
				}
				stats := db.CommitStats()
				if stats.Enabled != enabled || (len(stats.Series) != 0) != enabled {
					b.Fatalf("unexpected telemetry state: enabled=%t, series=%d", stats.Enabled, len(stats.Series))
				}
			})
		}
	}
}

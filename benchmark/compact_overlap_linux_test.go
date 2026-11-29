package benchmark

import (
	"github.com/anaregdesign/tarp"
	"github.com/anaregdesign/tarp/internal/engine"
	"github.com/anaregdesign/tarp/internal/storage"
)

func init() {
	openCheckpointComparisonTrace = func(dir string, opts tarp.Options, trace *checkpointComparisonTrace) (*tarp.DB, error) {
		db, err := engine.OpenWithIO(dir, engine.Options(opts), &storage.IO{CheckpointPhase: trace.observe})
		return (*tarp.DB)(db), err
	}
}

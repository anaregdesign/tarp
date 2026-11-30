package engine

import "github.com/anaregdesign/tarp/internal/commitstats"

func (db *DB) CommitStats() commitstats.Stats {
	return db.commitStats.Snapshot()
}

func (db *DB) startCommit(a *commitstats.Attempt) *commitstats.Attempt {
	if db.commitStats == nil {
		return nil
	}
	a.Begin(commitstats.Prepare)
	return a
}

func (db *DB) finishCommit(a *commitstats.Attempt, err error) {
	if a == nil {
		return
	}
	// An unhealthy error can wrap an earlier uncertain write. Only a
	// top-level OpError reports this call's outcome. Staged writes explicitly
	// mark the outcome before joining cleanup errors.
	if a.Outcome == commitstats.NotApplied {
		if op, ok := err.(*OpError); ok {
			a.SetOutcome(commitOutcome(op.Outcome))
		} else if err == nil {
			a.SetOutcome(commitstats.Noop)
		}
	}
	db.commitStats.Record(a)
}

func commitOutcome(outcome Outcome) commitstats.Outcome {
	switch outcome {
	case Committed:
		return commitstats.Committed
	case Unknown:
		return commitstats.Unknown
	default:
		return commitstats.NotApplied
	}
}

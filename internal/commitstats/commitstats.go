// Package commitstats records bounded timing distributions for foreground commits.
package commitstats

import (
	"math"
	"sync"
	"time"
)

type Phase uint8

const (
	WriterWait Phase = iota
	Prepare
	DataAppend
	DataSync
	CurrentPublication
	Rotation
	MemoryPublication
	phaseCount
)

var phaseNames = [...]string{"writer_wait", "prepare", "data_append", "data_sync", "current_publication", "rotation", "memory_publication"}

type Path uint8

const (
	NoPath Path = iota
	AppendPath
	RotationPath
	StagedPath
	JoinedPath
	pathCount
)

var pathNames = [...]string{"none", "append", "rotation", "staged", "joined"}

type Outcome uint8

const (
	NotApplied Outcome = iota
	Committed
	Unknown
	Noop
	outcomeCount
)

var outcomeNames = [...]string{"not_applied", "committed", "unknown", "noop"}

var bounds = [...]time.Duration{
	5 * time.Microsecond, 10 * time.Microsecond, 25 * time.Microsecond, 50 * time.Microsecond,
	100 * time.Microsecond, 250 * time.Microsecond, 500 * time.Microsecond, time.Millisecond,
	2500 * time.Microsecond, 5 * time.Millisecond, 10 * time.Millisecond, 25 * time.Millisecond,
	50 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond,
	time.Second, 2500 * time.Millisecond, 5 * time.Second, 10 * time.Second, 60 * time.Second,
}

// Stats holds the timing distributions for one open DB. Bounds are finite,
// inclusive, and shared by all series within this independent snapshot.
type Stats struct {
	Enabled bool
	Bounds  []time.Duration
	Series  []PhaseStats
}

// PhaseStats contains observations grouped by phase, append path and outcome.
// Buckets match Stats.Bounds and contain cumulative counts. Count also
// includes durations above the last bound, the implicit +Inf bucket.
type PhaseStats struct {
	Phase            string
	Path             string
	Outcome          string
	Count            uint64
	TotalNanoseconds uint64
	Buckets          []uint64
}

type distribution struct {
	count, nanos uint64
	buckets      [len(bounds)]uint64 // Noncumulative, so recording increments one bucket.
}

// Recorder is only allocated for handles that enable commit telemetry.
// It does not use the writer gate or touch files.
type Recorder struct {
	mu     sync.Mutex
	series [pathCount][outcomeCount][phaseCount]distribution
}

// Attempt accumulates timings on the caller's stack. Records from one call
// enter the collector together after the write path releases its locks.
type Attempt struct {
	Path    Path
	Outcome Outcome
	phase   Phase
	started time.Time
	seen    [phaseCount]bool
	elapsed [phaseCount]time.Duration
}

// Begin switches to a new phase without overlapping with the previous phase.
// Passing no attempt keeps the disabled path free of clock reads.
func (a *Attempt) Begin(phase Phase) {
	if a != nil {
		now := time.Now()
		a.stop(now)
		a.started = now
		a.phase = phase
		a.seen[phase] = true
	}
}

func (a *Attempt) Stop() {
	if a != nil && !a.started.IsZero() {
		a.stop(time.Now())
	}
}

func (a *Attempt) stop(now time.Time) {
	if !a.started.IsZero() {
		a.elapsed[a.phase] += now.Sub(a.started)
		a.started = time.Time{}
	}
}

func (a *Attempt) SetPath(path Path) {
	if a != nil {
		a.Path = path
	}
}

func (a *Attempt) SetOutcome(outcome Outcome) {
	if a != nil {
		a.Outcome = outcome
	}
}

func (r *Recorder) Record(a *Attempt) {
	a.Stop()
	r.mu.Lock()
	defer r.mu.Unlock()
	for phase, elapsed := range a.elapsed {
		if !a.seen[phase] {
			continue
		}
		d := &r.series[a.Path][a.Outcome][phase]
		d.count++
		d.nanos += min(uint64(elapsed), math.MaxUint64-d.nanos)
		for i, bound := range bounds {
			if elapsed <= bound {
				d.buckets[i]++
				break
			}
		}
	}
}

func (r *Recorder) Snapshot() Stats {
	if r == nil {
		return Stats{}
	}
	r.mu.Lock()
	series := r.series
	r.mu.Unlock()
	stats := Stats{Enabled: true, Bounds: append([]time.Duration(nil), bounds[:]...)}
	for path := range &series {
		for outcome := range &series[path] {
			for phase := range &series[path][outcome] {
				d := &series[path][outcome][phase]
				if d.count == 0 {
					continue
				}
				buckets := make([]uint64, len(bounds))
				var cumulative uint64
				for i, count := range d.buckets {
					cumulative += count
					buckets[i] = cumulative
				}
				stats.Series = append(stats.Series, PhaseStats{
					Phase: phaseNames[phase], Path: pathNames[path], Outcome: outcomeNames[outcome],
					Count: d.count, TotalNanoseconds: d.nanos, Buckets: buckets,
				})
			}
		}
	}
	return stats
}

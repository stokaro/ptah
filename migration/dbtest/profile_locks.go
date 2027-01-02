package dbtest

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"ptah.run/migration/internal/profiling"
)

// lockKey identifies one lock across samples.
type lockKey struct {
	pid      int
	lockType string
	relation uint32
	object   string
	mode     string
	granted  bool
}

func keyOf(lock profiling.Lock) lockKey {
	return lockKey{lock.PID, lock.LockType, lock.Relation, lock.Object, lock.Mode, lock.Granted}
}

// lockTrace turns lock samples into lock spans, the continuous runs of samples
// that saw one lock, as the samples arrive. It keeps the spans and the times of
// the neighboring samples their bounds need, and no sample, so what it holds
// follows the locks of a step and not the step's length, and a sample costs a
// lookup for each lock in it.
type lockTrace struct {
	// existed and names are the relations the step started with, by ID and by
	// name.
	existed map[uint32]bool
	names   map[string]bool
	// traffic tells the sessions of the step's workload, and is nil for a step
	// without one.
	traffic func(pid int) bool

	taken, failed int
	firstErr      error
	// previous is when the last sample that succeeded was sent, and the zero
	// time before the first.
	previous time.Time
	// order lists the locks as the samples first saw them, which is how the
	// profile lists them, ended the spans of each that are over, and open the
	// span of each lock the last sample saw.
	order []lockKey
	ended map[lockKey][]ObservedLock
	open  map[lockKey]*lockSpan
}

// lockSpan is a span that may still grow.
type lockSpan struct {
	lock ObservedLock
	// seen is the number of the last sample that saw the lock.
	seen int
	// absent is when the last sample before the span, which did not see the
	// lock, was sent, and the zero time where the span starts at the first
	// sample. The span runs from firstReceived to lastSent at least.
	absent, firstReceived, lastSent time.Time
}

func newLockTrace(before []profiling.Relation) *lockTrace {
	trace := &lockTrace{
		existed: make(map[uint32]bool, len(before)), names: make(map[string]bool, len(before)),
		ended: make(map[lockKey][]ObservedLock), open: make(map[lockKey]*lockSpan),
	}
	for _, relation := range before {
		trace.existed[relation.ID] = true
		trace.names[relation.Name] = true
	}
	return trace
}

// add reads one sample. The samples come in the order they were taken. A
// failed one neither ends a span nor bounds one.
func (t *lockTrace) add(sample lockSample) {
	t.taken++
	if sample.err != nil {
		t.failed++
		if t.firstErr == nil {
			t.firstErr = sample.err
		}
		return
	}
	for _, lock := range sample.locks {
		key := keyOf(lock)
		span, found := t.open[key]
		if !found {
			span = t.start(key, lock, sample)
		}
		// A sample may list one lock twice; the first entry speaks for it.
		if span.seen != t.taken {
			span.see(lock, sample, t.taken)
		}
	}
	for key, span := range t.open {
		if span.seen != t.taken {
			t.end(key, span, sample.received)
		}
	}
	t.previous = sample.sent
}

func (t *lockTrace) start(key lockKey, lock profiling.Lock, sample lockSample) *lockSpan {
	if _, known := t.ended[key]; !known {
		t.order = append(t.order, key)
		t.ended[key] = nil
	}
	span := &lockSpan{
		lock: ObservedLock{
			PID: lock.PID, LockType: lock.LockType, Relation: lock.RelationName, Mode: lock.Mode,
			Granted: lock.Granted, BlocksWrites: lock.BlocksWrites,
			Preexisting: lock.Relation != 0 && t.existed[lock.Relation] || lock.Relation == 0 && t.names[lock.RelationName],
			Workload:    t.traffic != nil && t.traffic(lock.PID),
		},
		absent: t.previous, firstReceived: sample.received,
	}
	t.open[key] = span
	return span
}

// see extends the span by a sample that saw the lock.
func (s *lockSpan) see(lock profiling.Lock, sample lockSample, number int) {
	s.seen, s.lastSent = number, sample.sent
	s.lock.Samples++
	if lock.SessionState == profiling.SessionIdleInTransaction || afterStatement(sample.during) {
		s.lock.HeldAfterStatement = true
	}
	for _, pid := range lock.BlockedBy {
		if !slices.Contains(s.lock.BlockedBy, pid) {
			s.lock.BlockedBy = append(s.lock.BlockedBy, pid)
		}
	}
	// Most samples repeat the label of the one before, so it is tried first.
	if last := len(s.lock.SeenDuring) - 1; last < 0 ||
		s.lock.SeenDuring[last] != sample.during && !slices.Contains(s.lock.SeenDuring, sample.during) {
		s.lock.SeenDuring = append(s.lock.SeenDuring, sample.during)
	}
}

// end closes the span with the bounds the samples support and nothing more.
// gone is when the sample that missed the lock was received, and the zero time
// where the samples ran out first.
func (t *lockTrace) end(key lockKey, span *lockSpan, gone time.Time) {
	span.lock.AtLeastNS = max(0, int64(span.lastSent.Sub(span.firstReceived)))
	if !span.absent.IsZero() && !gone.IsZero() {
		span.lock.AtMostNS = new(int64(gone.Sub(span.absent)))
	}
	t.ended[key] = append(t.ended[key], span.lock)
	delete(t.open, key)
}

// finish ends the trace and reports it. interrupted is the error that stopped
// the step, where one did.
func (t *lockTrace) finish(interrupted error) LockProfile {
	if t.failed == t.taken {
		return LockProfile{
			State:  MetricFailed,
			Reason: fmt.Sprintf("every one of %d samples failed: %v", t.taken, t.firstErr),
		}
	}
	for key, span := range t.open {
		t.end(key, span, time.Time{})
	}
	profile := LockProfile{State: MetricMeasured, Locks: make([]ObservedLock, 0)}
	for _, key := range t.order {
		profile.Locks = append(profile.Locks, t.ended[key]...)
	}
	switch {
	case interrupted != nil:
		profile.State = MetricPartial
		profile.Reason = "the run was canceled during the step, and sampling stopped with it"
	case t.failed > 0:
		profile.State = MetricPartial
		profile.Reason = fmt.Sprintf("%d of %d samples failed: %v", t.failed, t.taken, t.firstErr)
	}
	profile.Samples, profile.FailedSamples = new(t.taken), new(t.failed)
	return profile
}

// blocksApplication reports whether the step kept an application from writing to
// a relation it was using.
func (l ObservedLock) blocksApplication() bool {
	return l.BlocksWrites && l.Preexisting && !l.Workload
}

// afterStatement reports whether a sample was sent and answered while the
// runner had finished a statement and not started the next one. A lock seen
// then outlived the statement that ran last; the server's own view of that is
// a session idle in its transaction, which a sample can only catch when the
// migrator happens to be idle too.
func afterStatement(during string) bool {
	return strings.HasPrefix(during, "after ") && !strings.Contains(during, phaseBoundary)
}

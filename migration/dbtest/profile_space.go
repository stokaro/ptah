package dbtest

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/migration/internal/profiling"
)

type byteSample struct {
	bytes int64
	err   error
}

type measurementState struct {
	state  MetricState
	reason string
}

func byteProfileState(profile *ByteProfile) measurementState {
	if profile == nil {
		return measurementState{MetricUnsupported, "the collector does not provide this measurement"}
	}
	return measurementState{profile.State, profile.Reason}
}

// byteTally is the highest of the sizes sampled during a step. It keeps no
// sample.
type byteTally struct {
	taken, observed int
	highest         int64
	firstErr        error
}

func (t *byteTally) add(sample byteSample) {
	t.taken++
	if sample.err != nil {
		if t.firstErr == nil {
			t.firstErr = sample.err
		}
		return
	}
	t.highest = max(t.highest, sample.bytes)
	t.observed++
}

// profile reports the tally. interrupted is the error that stopped the step,
// where one did.
func (t *byteTally) profile(interrupted error) *ByteProfile {
	switch {
	case t.observed == 0 && errors.Is(t.firstErr, profiling.ErrUnsupported):
		return &ByteProfile{State: MetricUnsupported, Reason: t.firstErr.Error()}
	case t.observed == 0:
		return &ByteProfile{State: MetricUnavailable, Reason: fmt.Sprintf("no sample succeeded: %v", t.firstErr)}
	case interrupted != nil:
		return &ByteProfile{State: MetricPartial, Bytes: new(t.highest), Reason: "the step was interrupted"}
	case t.observed < t.taken:
		return &ByteProfile{State: MetricPartial, Bytes: new(t.highest), Reason: fmt.Sprintf("%d samples failed: %v", t.taken-t.observed, t.firstErr)}
	default:
		return &ByteProfile{State: MetricMeasured, Bytes: new(t.highest)}
	}
}

func (p *caseProfiler) enableWAL(ctx context.Context) {
	observer, ok := p.collector.(profiling.WALObserver)
	if !ok {
		p.walState = measurementState{MetricUnsupported, "the collector has no case-attributed WAL counter"}
		return
	}
	installed, err := observer.EnableWAL(ctx)
	if err != nil {
		if errors.Is(err, profiling.ErrUnsupported) {
			p.walState = measurementState{MetricUnsupported, err.Error()}
		} else {
			p.walState = measurementState{MetricUnavailable, err.Error()}
		}
		return
	}
	p.walObserver = observer
	p.profile.Environment.Instrumentation = append(p.profile.Environment.Instrumentation, installed...)
}

func (p *caseProfiler) readWAL(ctx context.Context) (profiling.WALCounter, error) {
	if p.walObserver == nil {
		return profiling.WALCounter{}, nil
	}
	return p.walObserver.WAL(ctx)
}

func (p *caseProfiler) walProfile(ctx context.Context, start profiling.WALCounter, startErr error, outcome string) *ByteProfile {
	if p.walObserver == nil {
		return &ByteProfile{State: p.walState.state, Reason: p.walState.reason}
	}
	end, err := p.readWAL(ctx)
	if err := errors.Join(startErr, err); err != nil {
		return &ByteProfile{State: MetricFailed, Reason: err.Error()}
	}
	if end.Epoch != start.Epoch || end.Evicted != start.Evicted || end.Bytes < start.Bytes {
		return &ByteProfile{State: MetricUnavailable, Reason: "statement statistics were reset or evicted during the step"}
	}
	if outcome != "passed" {
		return &ByteProfile{State: MetricPartial, Reason: "statement statistics may omit a failed or canceled statement"}
	}
	return &ByteProfile{State: MetricMeasured, Bytes: new(end.Bytes - start.Bytes)}
}

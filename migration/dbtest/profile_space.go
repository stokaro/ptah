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

func sampledPeak(samples []lockSample, get func(lockSample) byteSample, interrupted error) *ByteProfile {
	var highest int64
	var firstErr error
	var observed int
	for _, sample := range samples {
		measured := get(sample)
		if measured.err != nil {
			if firstErr == nil {
				firstErr = measured.err
			}
			continue
		}
		highest = max(highest, measured.bytes)
		observed++
	}
	switch {
	case observed == 0 && errors.Is(firstErr, profiling.ErrUnsupported):
		return &ByteProfile{State: MetricUnsupported, Reason: firstErr.Error()}
	case observed == 0:
		return &ByteProfile{State: MetricUnavailable, Reason: fmt.Sprintf("no sample succeeded: %v", firstErr)}
	case interrupted != nil:
		return &ByteProfile{State: MetricPartial, Bytes: new(highest), Reason: "the step was interrupted"}
	case observed < len(samples):
		return &ByteProfile{State: MetricPartial, Bytes: new(highest), Reason: fmt.Sprintf("%d samples failed: %v", len(samples)-observed, firstErr)}
	default:
		return &ByteProfile{State: MetricMeasured, Bytes: new(highest)}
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

package dbtest

// White-box testing required: lockTrace turns the send and receive times of
// lock samples into the bounds a profile claims, and the
// public path takes its samples from a live server at times no test controls,
// so only synthetic samples can pin that arithmetic to the nanosecond. The
// requirement and limit rules in evaluate act on metric states a live server
// does not produce on demand, such as a lock trace whose every sample failed;
// they are reached here with the step profile written out. So is an observer
// session that fails to close, which no server produces on demand either.

import (
	"errors"
	"strconv"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp"

	"ptah.run/migration/internal/profiling"
)

// at is a sample time, in milliseconds after a fixed instant.
func at(ms int) time.Time {
	return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(ms) * time.Millisecond)
}

// tableLock is the lock the span tests follow.
var tableLock = profiling.Lock{
	PID: 7, LockType: "relation", Relation: 100, RelationName: "public.t", Mode: "AccessExclusiveLock",
	Granted: true, SessionState: profiling.SessionActive, BlocksWrites: true,
}

func seen(sent, received int, during string, locks ...profiling.Lock) lockSample {
	return lockSample{sent: at(sent), received: at(received), during: during, locks: locks}
}

func failedSample(sent, received int) lockSample {
	return lockSample{sent: at(sent), received: at(received), during: "step 2", err: errors.New("sample failed")}
}

// traced is the trace of samples in a step that started with before.
func traced(samples []lockSample, before ...profiling.Relation) *lockTrace {
	trace := newLockTrace(before)
	for _, sample := range samples {
		trace.add(sample)
	}
	return trace
}

func idleInTransaction(lock profiling.Lock) profiling.Lock {
	lock.SessionState = profiling.SessionIdleInTransaction
	return lock
}

func span(samples int, atLeast time.Duration, atMost *time.Duration, during ...string) ObservedLock {
	lock := ObservedLock{
		PID: 7, LockType: "relation", Relation: "public.t", Mode: "AccessExclusiveLock", Granted: true,
		Samples: samples, AtLeastNS: int64(atLeast), BlocksWrites: true, Preexisting: true, SeenDuring: during,
	}
	if atMost != nil {
		lock.AtMostNS = new(int64(*atMost))
	}
	return lock
}

// TestLockSpans_HappyPath pins the bounds a span claims. The lower bound runs
// from the latest moment the first sample can have read the lock to the
// earliest the last one can have, and the upper bound from the earliest moment
// the sample before the span can have missed it to the latest the sample after
// it can have. The rows use samples whose round trips differ in length, so a
// bound measured from the wrong end of a round trip changes the number.
func TestLockSpans_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		samples []lockSample
		want    []ObservedLock
	}{
		{
			name: "bounded on both sides",
			samples: []lockSample{
				seen(0, 1, "step 2"),
				seen(10, 12, "step 2", tableLock),
				seen(20, 21, "step 2", tableLock),
				seen(30, 33, "step 2", tableLock),
				seen(40, 42, "step 2"),
			},
			want: []ObservedLock{span(3, 18*time.Millisecond, new(42*time.Millisecond), "step 2")},
		},
		{
			name: "open at the first and last sample",
			samples: []lockSample{
				seen(10, 12, "step 2", tableLock),
				seen(30, 33, "step 2", tableLock),
			},
			want: []ObservedLock{span(2, 18*time.Millisecond, nil, "step 2")},
		},
		{
			name: "a failed sample neither ends a span nor bounds one",
			samples: []lockSample{
				seen(0, 1, "step 2"),
				seen(10, 12, "step 2", tableLock),
				failedSample(20, 21),
				seen(30, 33, "step 2", tableLock),
				failedSample(40, 41),
				seen(50, 55, "step 2"),
			},
			want: []ObservedLock{span(2, 18*time.Millisecond, new(55*time.Millisecond), "step 2")},
		},
		{
			name: "one sample proves no duration",
			samples: []lockSample{
				seen(0, 1, "step 2"),
				seen(10, 15, "step 2", tableLock),
				seen(20, 22, "step 2"),
			},
			want: []ObservedLock{span(1, 0, new(22*time.Millisecond), "step 2")},
		},
		{
			name: "an absence splits two spans",
			samples: []lockSample{
				seen(0, 1, "step 2", tableLock),
				seen(10, 12, "step 2"),
				seen(20, 21, "step 2", tableLock),
				seen(30, 34, "step 2", tableLock),
			},
			want: []ObservedLock{
				span(1, 0, nil, "step 2"),
				span(2, 9*time.Millisecond, nil, "step 2"),
			},
		},
		{
			name: "seen during two statements",
			samples: []lockSample{
				seen(0, 1, "f.sql#1", tableLock),
				seen(10, 12, "f.sql#1 .. f.sql#2", tableLock),
				seen(20, 21, "f.sql#2", tableLock),
			},
			want: []ObservedLock{span(3, 19*time.Millisecond, nil, "f.sql#1", "f.sql#1 .. f.sql#2", "f.sql#2")},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := traced(test.samples, profiling.Relation{ID: 100}).finish(nil).Locks

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestLockSpans_HeldAfterStatement reads when a lock outlived the statement
// that took it: the server showed its session idle in the transaction, or a
// sample was sent and answered while the runner was between statements. A
// sample that straddles the start of the next statement proves neither.
func TestLockSpans_HeldAfterStatement(t *testing.T) {
	tests := []struct {
		name    string
		samples []lockSample
		want    bool
	}{
		{name: "idle in transaction", samples: []lockSample{seen(0, 1, "f.sql#1", idleInTransaction(tableLock))}, want: true},
		{name: "between two statements", samples: []lockSample{seen(0, 1, "after f.sql#1", tableLock)}, want: true},
		{name: "straddling the next statement", samples: []lockSample{seen(0, 1, "after f.sql#1 .. f.sql#2", tableLock)}},
		{name: "during a statement", samples: []lockSample{seen(0, 1, "f.sql#2", tableLock)}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := traced(test.samples).finish(nil).Locks

			c.Assert(got, qt.HasLen, 1)
			c.Assert(got[0].HeldAfterStatement, qt.Equals, test.want)
		})
	}
}

// TestStepSamples_KeepNoSample holds the memory of a long step. Every sample
// holds all the locks the server lists, and a step takes a hundred in a second,
// so a sample that stays behind costs megabytes each second on a table with
// many partitions. A sample that sees the locks the last one saw adds nothing.
func TestStepSamples_KeepNoSample(t *testing.T) {
	c := qt.New(t)
	locks := make([]profiling.Lock, 400)
	for i := range locks {
		locks[i] = tableLock
		locks[i].Relation, locks[i].RelationName = uint32(i+1), "public.p"+strconv.Itoa(i+1)
	}
	samples := newStepSamples(nil)
	samples.add(seen(0, 1, "step 2", locks...))
	next := seen(10, 11, "step 2", locks...)

	allocations := testing.AllocsPerRun(1000, func() { samples.add(next) })

	c.Assert(allocations, qt.Equals, float64(0))
	profile := samples.locks.finish(nil)
	c.Assert(profile.Locks, qt.HasLen, 400)
	c.Assert(profile.Locks[399].Relation, qt.Equals, "public.p400")
	c.Assert(profile.Locks[399].Samples, qt.Equals, 1002)
}

// TestLockTrace_SeparatesAndOrdersLocks lists the locks as the samples first
// saw them, each with its own spans, and counts a lock a sample lists twice
// once.
func TestLockTrace_SeparatesAndOrdersLocks(t *testing.T) {
	c := qt.New(t)
	waiting := tableLock
	waiting.PID, waiting.Granted, waiting.BlockedBy = 8, false, []int{7}

	got := traced([]lockSample{
		seen(0, 1, "step 2", waiting),
		seen(10, 12, "step 2", tableLock, waiting, tableLock),
		seen(20, 21, "step 2", tableLock),
		seen(30, 31, "step 2", waiting),
	}).finish(nil).Locks

	type found struct {
		pid, samples int
		blockedBy    []int
	}
	var locks []found
	for _, lock := range got {
		locks = append(locks, found{pid: lock.PID, samples: lock.Samples, blockedBy: lock.BlockedBy})
	}
	c.Assert(locks, qt.CmpEquals(cmp.AllowUnexported(found{})), []found{
		{pid: 8, samples: 2, blockedBy: []int{7}}, {pid: 8, samples: 1, blockedBy: []int{7}}, {pid: 7, samples: 2},
	})
}

// TestLockProfile_States reads the state a trace earns. A count is present
// only for a trace that measured something; a trace whose every sample failed
// carries none, so it cannot be read as zero locks.
func TestLockProfile_States(t *testing.T) {
	tests := []struct {
		name        string
		samples     []lockSample
		interrupted error
		want        LockProfile
	}{
		{
			name:    "measured",
			samples: []lockSample{seen(0, 1, "step 2"), seen(10, 12, "step 2")},
			want: LockProfile{
				State: MetricMeasured, Samples: new(2), FailedSamples: new(0), Locks: make([]ObservedLock, 0),
			},
		},
		{
			name:    "some samples failed",
			samples: []lockSample{seen(0, 1, "step 2"), failedSample(10, 12)},
			want: LockProfile{
				State: MetricPartial, Reason: "1 of 2 samples failed: sample failed",
				Samples: new(2), FailedSamples: new(1), Locks: make([]ObservedLock, 0),
			},
		},
		{
			name:        "canceled",
			samples:     []lockSample{seen(0, 1, "step 2")},
			interrupted: errors.New("canceled"),
			want: LockProfile{
				State: MetricPartial, Reason: "the run was canceled during the step, and sampling stopped with it",
				Samples: new(1), FailedSamples: new(0), Locks: make([]ObservedLock, 0),
			},
		},
		{
			name:    "every sample failed",
			samples: []lockSample{failedSample(0, 1), failedSample(10, 12)},
			want:    LockProfile{State: MetricFailed, Reason: "every one of 2 samples failed: sample failed"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := traced(test.samples).finish(test.interrupted)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// measuredStep is a profiled step in which every metric measured nothing of
// note, for the evaluation rows to change one metric of.
func measuredStep() StepProfile {
	return StepProfile{
		Index: 2, Name: "change",
		Locks:    LockProfile{State: MetricMeasured, Samples: new(1), FailedSamples: new(0)},
		Rewrites: RewriteProfile{State: MetricMeasured, Count: new(int64(0))},
		Storage:  StorageProfile{State: MetricMeasured},
		Sizes:    SizeProfile{State: MetricMeasured, BeforeBytes: new(int64(0)), AfterBytes: new(int64(0)), GrowthBytes: new(int64(0))},
	}
}

func failedLocks() StepProfile {
	step := measuredStep()
	step.Locks = LockProfile{State: MetricFailed, Reason: "every one of 1 samples failed: x"}
	return step
}

func unavailableRewrites() StepProfile {
	step := measuredStep()
	step.Rewrites = RewriteProfile{State: MetricUnavailable, Reason: "needs a superuser"}
	return step
}

func failedStorage() StepProfile {
	step := measuredStep()
	step.Storage = StorageProfile{State: MetricFailed, Reason: "x"}
	return step
}

func failedSizes() StepProfile {
	step := measuredStep()
	step.Sizes = SizeProfile{State: MetricFailed, Reason: "x"}
	return step
}

func awaitedLock() StepProfile {
	step := measuredStep()
	step.Locks.Locks = []ObservedLock{{
		PID: 7, LockType: "relation", Relation: "public.t", Mode: "AccessExclusiveLock", Granted: false,
		Samples: 3, AtLeastNS: int64(20 * time.Millisecond), BlocksWrites: true, Preexisting: true,
	}}
	return step
}

func workloadLock() StepProfile {
	step := awaitedLock()
	step.Locks.Locks[0].Workload = true
	return step
}

func newStorage() StepProfile {
	step := measuredStep()
	step.Storage.Changed = []string{"public.t", "public.t_pkey (index)"}
	return step
}

// TestEvaluate_LimitsAndRequirements reads what each limit and requirement
// fails. A limit requires the metric it reads, so a limit over a metric that
// was not measured fails the case rather than passing it; the rows without a
// limit are the control that the requirement comes from the limit.
func TestEvaluate_LimitsAndRequirements(t *testing.T) {
	stepLabel := `step 2 "change"`
	tests := []struct {
		name    string
		options ProfileOptions
		step    StepProfile
		want    []ProfileViolation
	}{
		{
			name:    "a blocking limit requires locks",
			options: ProfileOptions{Limits: ProfileLimits{MaxBlocking: new(time.Hour)}},
			step:    failedLocks(),
			want: []ProfileViolation{{Step: stepLabel, Rule: "require locks",
				Cause: "locks is failed: every one of 1 samples failed: x"}},
		},
		{name: "locks are not required without a limit", step: failedLocks()},
		{
			name:    "a rewrite limit requires rewrites",
			options: ProfileOptions{Limits: ProfileLimits{FailOnRewrite: true}},
			step:    unavailableRewrites(),
			want: []ProfileViolation{{Step: stepLabel, Rule: "require rewrites",
				Cause: "rewrites is unavailable: needs a superuser"}},
		},
		{name: "rewrites are not required without a limit", step: unavailableRewrites()},
		{
			name:    "a storage limit requires storage",
			options: ProfileOptions{Limits: ProfileLimits{FailOnStorageChange: true}},
			step:    failedStorage(),
			want:    []ProfileViolation{{Step: stepLabel, Rule: "require storage", Cause: "storage is failed: x"}},
		},
		{name: "storage is not required without a limit", step: failedStorage()},
		{
			name:    "a growth limit requires sizes",
			options: ProfileOptions{Limits: ProfileLimits{MaxGrowthBytes: new(int64(1))}},
			step:    failedSizes(),
			want:    []ProfileViolation{{Step: stepLabel, Rule: "require sizes", Cause: "sizes is failed: x"}},
		},
		{
			name:    "an awaited write-blocking lock counts as blocking",
			options: ProfileOptions{Limits: ProfileLimits{MaxBlocking: new(10 * time.Millisecond)}},
			step:    awaitedLock(),
			want: []ProfileViolation{{Step: stepLabel, Rule: "max blocking 10ms",
				Cause: "AccessExclusiveLock on public.t was observed awaited for at least 20ms"}},
		},
		{
			name:    "an awaited lock within the limit",
			options: ProfileOptions{Limits: ProfileLimits{MaxBlocking: new(time.Second)}},
			step:    awaitedLock(),
		},
		{
			name:    "a lock of the workload blocks nobody on behalf of the step",
			options: ProfileOptions{Limits: ProfileLimits{MaxBlocking: new(time.Duration(0))}},
			step:    workloadLock(),
		},
		{
			name:    "new storage fails the storage limit",
			options: ProfileOptions{Limits: ProfileLimits{FailOnStorageChange: true}},
			step:    newStorage(),
			want: []ProfileViolation{{Step: stepLabel, Rule: "fail on storage change",
				Cause: "new storage for public.t, public.t_pkey (index)"}},
		},
		{
			name:    "new storage is not a rewrite",
			options: ProfileOptions{Limits: ProfileLimits{FailOnRewrite: true}},
			step:    newStorage(),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			profiler := &caseProfiler{options: &test.options, profile: CaseProfile{Steps: []StepProfile{test.step}}}

			got := profiler.evaluate()

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// closeFailure is an observer whose session fails to close. finish calls
// nothing else on it.
type closeFailure struct{ profiling.Collector }

func (closeFailure) Close() error { return errors.New("connection reset by peer") }

func TestCaseProfilerFinish_AFailedCloseKeepsTheProfile(t *testing.T) {
	c := qt.New(t)
	profiler := &caseProfiler{options: &ProfileOptions{}, collector: closeFailure{}}
	result := CaseResult{Name: "case", Passed: true}

	profiler.finish(&result)

	c.Assert(result.Passed, qt.IsTrue)
	c.Assert(result.Profile, qt.Equals, &profiler.profile)
	c.Assert(result.Warnings, qt.DeepEquals, []string{"close the profile observer: connection reset by peer"})
}

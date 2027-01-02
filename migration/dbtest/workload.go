package dbtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dburldisplay"
	"ptah.run/migration/internal/workload"
	"ptah.run/migration/internal/workload/sessions"
)

// ErrWorkloadRefused is returned, wrapped, when a step carries a [Workload] and
// the test database is on an engine a workload does not run on. The run is
// refused before its first case.
var ErrWorkloadRefused = errors.New("workload refused")

const (
	// DefaultWorkloadMargin is how long a workload runs before its step and
	// after it when [Workload.Before] or [Workload.After] is nil.
	DefaultWorkloadMargin = 500 * time.Millisecond
	// MaxWorkloadConnections is the most connections one workload can open.
	MaxWorkloadConnections = 100
	// MinWorkloadRate is the fewest statements a workload can send in a second,
	// which is one in about 17 minutes. The time between two statements has to
	// stay a [time.Duration].
	MinWorkloadRate = 0.001
	// MaxWorkloadRate is the most statements a workload can send in a second.
	MaxWorkloadRate = 10_000
)

// workloadDrain bounds the wait for the statements in flight once a workload
// stops sending. A step that leaves a transaction open blocks them for as long
// as the case holds it, and the case does not go on until they ended.
const workloadDrain = 10 * time.Second

// Workload is traffic that runs beside a migrate_to or exec step, on
// connections of its own, so a test sees what an application would: statements
// that fail because the step changed something they use, and statements that
// wait for its locks.
//
// It runs on PostgreSQL and MySQL. A run that carries one on another engine is
// refused with [ErrWorkloadRefused].
type Workload struct {
	// Connections is how many connections send statements, from 1 to
	// [MaxWorkloadConnections].
	Connections int `yaml:"connections"`
	// Rate is how many statements are sent in a second over all connections
	// together, from [MinWorkloadRate] to [MaxWorkloadRate]. A connection that
	// waits for an answer sends nothing in the meantime.
	Rate float64 `yaml:"rate"`
	// Before and After are how long the workload runs before the step begins
	// and after it ended. Nil selects [DefaultWorkloadMargin], and zero leaves
	// that time out. A statement that the step breaks only once it is finished
	// fails in the time after it.
	Before *time.Duration `yaml:"before"`
	After  *time.Duration `yaml:"after"`
	// Statements are the entries to send, in turn. An entry is one SQL
	// statement, or several that one connection runs in order, such as a
	// transaction; it counts as one statement in the result. Each is sent
	// without a prepared statement, and a transaction it leaves open is rolled
	// back. An entry listed twice is sent twice as often.
	Statements []string `yaml:"statements"`
	// Limits fail the step when the workload passes them. Nil only reports.
	Limits *WorkloadLimits `yaml:"limits"`
}

// WorkloadLimits are what a [Workload] may meet before its step fails. They count
// the whole workload, the time before and after the step included. A nil field
// sets no limit.
type WorkloadLimits struct {
	// MaxErrors is how many statements may fail.
	MaxErrors *int `yaml:"max_errors"`
	// MaxWait is the longest time one statement may take, from sending it to
	// its result or its error.
	MaxWait *time.Duration `yaml:"max_wait"`
}

// WorkloadResult is what a [Workload] met.
type WorkloadResult struct {
	Connections int     `json:"connections"`
	Rate        float64 `json:"rate"`
	// Total covers the whole workload.
	Total WorkloadPhase `json:"total"`
	// Before covers the statements that ended before the step began, and After
	// the ones sent once it had ended. During covers all others, so a statement
	// the step blocked is there whenever it was sent.
	Before WorkloadPhase `json:"before"`
	During WorkloadPhase `json:"during"`
	After  WorkloadPhase `json:"after"`
	// Failures lists the first distinct errors with the statement that met each
	// and how often it did.
	Failures []WorkloadFailure `json:"failures,omitempty"`
	// Violations says which limits the workload passed. The step failed when it
	// is not empty.
	Violations []string `json:"violations,omitempty"`
}

// WorkloadPhase counts the statements of one part of a [WorkloadResult].
type WorkloadPhase struct {
	Statements int `json:"statements"`
	Errors     int `json:"errors"`
	// LongestWaitNS is the longest time one statement took, in nanoseconds,
	// from sending it to its result or its error.
	LongestWaitNS int64 `json:"longest_wait_ns"`
}

// WorkloadFailure is one error a statement of a workload met.
type WorkloadFailure struct {
	Statement string `json:"statement"`
	Error     string `json:"error"`
	Count     int    `json:"count"`
}

func (w *Workload) validate() error {
	if w.Connections < 1 || w.Connections > MaxWorkloadConnections {
		return fmt.Errorf("connections must be between 1 and %d, got %d", MaxWorkloadConnections, w.Connections)
	}
	// Written so that a NaN is refused too.
	if !(w.Rate >= MinWorkloadRate && w.Rate <= MaxWorkloadRate) {
		return fmt.Errorf("rate must be between %v and %d statements a second, got %v", MinWorkloadRate, MaxWorkloadRate, w.Rate)
	}
	for name, margin := range map[string]*time.Duration{"before": w.Before, "after": w.After} {
		if margin != nil && *margin < 0 {
			return fmt.Errorf("%s must not be negative, got %s", name, *margin)
		}
	}
	if len(w.Statements) == 0 {
		return errors.New("statements lists no statement")
	}
	for i, statement := range w.Statements {
		if strings.TrimSpace(statement) == "" {
			return fmt.Errorf("statement %d is empty", i+1)
		}
	}
	if w.Limits == nil {
		return nil
	}
	if limit := w.Limits.MaxErrors; limit != nil && *limit < 0 {
		return fmt.Errorf("limits: max_errors must not be negative, got %d", *limit)
	}
	if limit := w.Limits.MaxWait; limit != nil && *limit <= 0 {
		return fmt.Errorf("limits: max_wait must be above 0, got %s", *limit)
	}
	return nil
}

// margin is a time beside the step, or the default when none is set.
func margin(set *time.Duration) time.Duration {
	if set == nil {
		return DefaultWorkloadMargin
	}
	return *set
}

// refuseUnservedWorkload refuses a run whose cases carry a workload the test
// database cannot run. The URL names the engine of most of them. The server is
// asked too, because one that speaks the protocol of another engine is reached
// through that engine's scheme.
func refuseUnservedWorkload(ctx context.Context, dbURL string, cases []Case) error {
	place, used := firstWorkload(cases)
	if !used {
		return nil
	}
	served := strings.Join(sessions.Dialects(), " and ")
	if strings.TrimSpace(dbURL) == "" {
		return fmt.Errorf("%w: %s: a workload runs on %s, and the default ephemeral test database is SQLite",
			ErrWorkloadRefused, place, served)
	}
	dialect, err := atlasurl.DialectFromURL(dbURL)
	if err != nil {
		return fmt.Errorf("%w: %s: a workload runs on %s, and the test database URL %s names no engine Ptah knows",
			ErrWorkloadRefused, place, served, dburldisplay.Format(dbURL))
	}
	if sessions.Serves(dialect) {
		var pool *sessions.Pool
		if pool, err = sessions.Connect(ctx, dbURL, stepStatements); err == nil {
			return pool.Close(ctx)
		}
		unserved, isUnserved := errors.AsType[*sessions.UnservedError](err)
		if !isUnserved {
			return fmt.Errorf("check the workload's server: %w", err)
		}
		dialect = unserved.Dialect
	}
	return fmt.Errorf("%w: %s: a workload runs on %s, and the test database is %s",
		ErrWorkloadRefused, place, served, dialect)
}

// firstWorkload finds the first step with a workload in the cases that run.
func firstWorkload(cases []Case) (place string, found bool) {
	for i := range cases {
		if cases[i].Skip {
			continue
		}
		for label, step := range cases[i].allSteps() {
			if step.Workload != nil {
				return fmt.Sprintf("test case %q, %s", cases[i].Name, label), true
			}
		}
	}
	return "", false
}

// runWorkload runs a step beside its workload. perform runs the step, and calls
// the two functions it is given around the change itself, so what a profile reads
// before and after the change is not counted to the step.
//
// Every connection is closed, every statement without an answer is ended on the
// server and every sender has ended when it returns, also when the step fails or
// the run is canceled. What could not be ended becomes a warning of the case.
func (r *runner) runWorkload(
	ctx context.Context,
	spec *Workload,
	perform func(started, ended func()) (bool, string),
) (passed bool, detail string, measured *WorkloadResult) {
	pool, err := sessions.Connect(ctx, r.url, stepStatements, spec.Statements...)
	if err != nil {
		return false, fmt.Sprintf("workload failed, and the step did not run: %v", err), nil
	}
	run, err := workload.Start(ctx, workload.Options{
		Connections: spec.Connections, Rate: spec.Rate, Statements: spec.Statements,
		Drain: workloadDrain, Open: pool.Open,
	})
	if err != nil {
		err = errors.Join(err, pool.Close(ctx))
		return false, fmt.Sprintf("workload failed, and the step did not run: %v", err), nil
	}
	if r.profiler != nil {
		r.profiler.traffic = pool.Opened
		defer func() { r.profiler.traffic = nil }()
	}
	// A panic in the step must not leave the senders behind.
	defer func() { _, _ = run.Stop() }()

	passed, detail = false, "the run was canceled before the step"
	if pause(ctx, margin(spec.Before)) {
		passed, detail = perform(run.StepStarted, run.StepEnded)
		pause(ctx, margin(spec.After))
	}
	result, closeErr := run.Stop()
	if closeErr = errors.Join(closeErr, pool.Close(ctx)); closeErr != nil {
		r.warnings = append(r.warnings, closeErr.Error())
	}
	measured = spec.report(result)
	return passed && len(measured.Violations) == 0, detail + "; " + measured.text(), measured
}

// pause waits for d, and reports false when the run is canceled first.
func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

// report converts what the workload measured and holds it to the limits.
func (w *Workload) report(result workload.Result) *WorkloadResult {
	phase := func(measured workload.Phase) WorkloadPhase {
		return WorkloadPhase{
			Statements: measured.Statements, Errors: measured.Errors, LongestWaitNS: int64(measured.LongestWait),
		}
	}
	report := &WorkloadResult{
		Connections: w.Connections, Rate: w.Rate, Total: phase(result.Total),
		Before: phase(result.Before), During: phase(result.During), After: phase(result.After),
	}
	for _, failure := range result.Failures {
		report.Failures = append(report.Failures, WorkloadFailure(failure))
	}
	if w.Limits == nil {
		return report
	}
	if limit := w.Limits.MaxErrors; limit != nil && result.Total.Errors > *limit {
		report.Violations = append(report.Violations,
			fmt.Sprintf("%d error(s) are above the limit of %d", result.Total.Errors, *limit))
	}
	if limit := w.Limits.MaxWait; limit != nil && result.Total.LongestWait > *limit {
		report.Violations = append(report.Violations,
			fmt.Sprintf("a wait of %s is above the limit of %s", durationText(int64(result.Total.LongestWait)), *limit))
	}
	return report
}

// text is the line the report shows beside the step, in every format.
func (w *WorkloadResult) text() string {
	parts := []string{
		fmt.Sprintf("workload on %d connection(s): %s", w.Connections, w.Total.text()),
		"before the step " + w.Before.text(), "during it " + w.During.text(), "after it " + w.After.text(),
	}
	parts = append(parts, w.Violations...)
	if len(w.Failures) > 0 {
		first := w.Failures[0]
		parts = append(parts, fmt.Sprintf("first error: %q: %s", first.Statement, first.Error))
	}
	return strings.Join(parts, "; ")
}

func (p WorkloadPhase) text() string {
	return fmt.Sprintf("%d statement(s), %d error(s), longest wait %s", p.Statements, p.Errors, durationText(p.LongestWaitNS))
}

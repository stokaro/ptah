// Package workload sends statements to a database on connections of their own
// while something else changes it, and measures how many failed and how long the
// slowest one took.
//
// It knows nothing of the engine: the caller opens its sessions, and
// migration/internal/workload/sessions opens them on the engines a workload
// runs on. migration/dbtest runs one beside a step of a test case.
package workload

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Session is one connection of a workload. One goroutine uses it at a time.
type Session interface {
	// Execute runs one entry of the workload to its end.
	Execute(ctx context.Context, statement string) error
	// Settle ends a transaction the last entry left open. An error says the
	// connection is lost, and another one has to take its place.
	Settle(ctx context.Context) error
	// Close ends the connection.
	Close() error
}

// Options describe the traffic.
type Options struct {
	// Connections is how many sessions send statements.
	Connections int
	// Rate is how many statements are due in a second, over all sessions
	// together. A session that still waits for an answer sends nothing, so
	// fewer are sent while something blocks them. The caller keeps
	// Connections/Rate seconds, the time between two statements of a session,
	// within a [time.Duration].
	Rate float64
	// Statements are sent in turn, each by the next session that is due.
	Statements []string
	// Drain bounds how long [Run.Stop] waits for the statements in flight. A
	// statement it cuts off counts as an error.
	Drain time.Duration
	// Open opens one session.
	Open func(context.Context) (Session, error)
}

// Phase is what was measured in one part of a run.
type Phase struct {
	Statements, Errors int
	// LongestWait is the longest time between sending a statement and its
	// result or its error.
	LongestWait time.Duration
}

func (p *Phase) add(wait time.Duration, err error) {
	p.Statements++
	if err != nil {
		p.Errors++
	}
	p.LongestWait = max(p.LongestWait, wait)
}

// Failure is one way a statement failed, and how often it did.
type Failure struct {
	Statement, Error string
	Count            int
}

// maxFailures bounds the distinct failures a result keeps. Every error is
// counted, whether or not its text is kept.
const maxFailures = 10

// Result is what a run measured.
type Result struct {
	Total Phase
	// Before holds the statements that ended before the step began, After the
	// ones sent once it had ended, and During every other one: a statement the
	// step blocked can be sent before it or end after it.
	Before, During, After Phase
	// Failures are the distinct errors in the order they were first met, up
	// to a fixed number of them.
	Failures []Failure
}

// errCutOff replaces the error of a statement that Stop gave up waiting for.
var errCutOff = errors.New("no answer when the workload ended")

// Run is a workload that is sending statements. Every Run ends with
// [Run.Stop].
type Run struct {
	options Options
	// parent is the caller's context. sending is canceled to cut off the
	// statements in flight.
	parent, sending context.Context
	cutOff          context.CancelFunc
	quit            chan struct{}
	stop            sync.Once
	senders         sync.WaitGroup
	next            atomic.Uint64

	mu         sync.Mutex
	started    time.Time
	ended      time.Time
	result     Result
	closeError error
}

// Start opens every session and begins to send statements. When a session
// cannot be opened it closes the ones before it and returns the error.
func Start(ctx context.Context, options Options) (*Run, error) {
	sessions := make([]Session, 0, options.Connections)
	for number := range options.Connections {
		session, err := options.Open(ctx)
		if err != nil {
			for _, opened := range sessions {
				err = errors.Join(err, opened.Close())
			}
			return nil, fmt.Errorf("open workload connection %d of %d: %w", number+1, options.Connections, err)
		}
		sessions = append(sessions, session)
	}
	sending, cutOff := context.WithCancel(ctx)
	run := &Run{options: options, parent: ctx, sending: sending, cutOff: cutOff, quit: make(chan struct{})}
	begin := time.Now()
	for number, session := range sessions {
		// The sessions take turns, so the statements are spread over the
		// second rather than sent together.
		first := begin.Add(run.interval() * time.Duration(number) / time.Duration(options.Connections))
		run.senders.Go(func() { run.send(session, first) })
	}
	return run, nil
}

// interval is the time between two statements of one session.
func (r *Run) interval() time.Duration {
	return time.Duration(float64(r.options.Connections) / r.options.Rate * float64(time.Second))
}

// StepStarted and StepEnded mark the step the workload runs beside.
func (r *Run) StepStarted() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.started = time.Now()
}

// StepEnded marks the end of the step; see [Run.StepStarted].
func (r *Run) StepEnded() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ended = time.Now()
}

// Stop sends nothing more, waits for the statements in flight, closes every
// connection, and returns what the run measured. No goroutine of the run is left
// when it returns. Its error says that a connection did not close. Calling it
// again returns the same answer.
func (r *Run) Stop() (Result, error) {
	r.stop.Do(func() {
		close(r.quit)
		drain := time.AfterFunc(r.options.Drain, r.cutOff)
		r.senders.Wait()
		drain.Stop()
		r.cutOff()
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	result := r.result
	result.Failures = slices.Clone(result.Failures)
	return result, r.closeError
}

// send sends statements on one session, one at a time, until the run stops.
func (r *Run) send(session Session, due time.Time) {
	defer func() {
		if session != nil {
			r.noteClose(session.Close())
		}
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()
	<-timer.C
	for {
		// A statement that is due goes out before the run is asked whether it
		// stopped, so the shortest run still sends the first one.
		if wait := time.Until(due); wait > 0 {
			timer.Reset(wait)
			select {
			case <-r.quit:
				return
			case <-r.sending.Done():
				return
			case <-timer.C:
			}
		}
		session = r.execute(session)
		if r.stopped() {
			return
		}
		// The turns that passed while this session waited are not made up for:
		// a burst after the step would measure the workload, not the step.
		for interval := r.interval(); !due.After(time.Now()); {
			missed := time.Since(due) / interval
			due = due.Add((missed + 1) * interval)
		}
	}
}

func (r *Run) stopped() bool {
	select {
	case <-r.quit:
		return true
	case <-r.sending.Done():
		return true
	default:
		return false
	}
}

// execute sends the next statement and returns the session to use after it,
// which is a new one when the old one was lost, and nil when none could be
// opened.
func (r *Run) execute(session Session) Session {
	number := r.next.Add(1) - 1
	statement := r.options.Statements[number%uint64(len(r.options.Statements))]
	sent := time.Now()
	if session == nil {
		opened, err := r.options.Open(r.sending)
		if err != nil {
			r.record(statement, sent, fmt.Errorf("open a connection in place of a lost one: %w", err))
			return nil
		}
		session = opened
	}
	r.record(statement, sent, session.Execute(r.sending, statement))
	if err := session.Settle(r.sending); err != nil {
		// The connection is gone, and what its close reports is that.
		_ = session.Close()
		return nil
	}
	return session
}

// record counts a statement that ended.
func (r *Run) record(statement string, sent time.Time, err error) {
	now := time.Now()
	if r.parent.Err() != nil {
		// The caller canceled the run. The statement did not fail, and its
		// time says nothing about the step.
		return
	}
	if err != nil && r.sending.Err() != nil {
		err = errCutOff
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	phase := &r.result.During
	switch {
	case r.started.IsZero():
		phase = &r.result.Before
	case !r.ended.IsZero() && !sent.Before(r.ended):
		phase = &r.result.After
	}
	for _, counted := range []*Phase{&r.result.Total, phase} {
		counted.add(now.Sub(sent), err)
	}
	if err == nil {
		return
	}
	for i := range r.result.Failures {
		if failure := &r.result.Failures[i]; failure.Statement == statement && failure.Error == err.Error() {
			failure.Count++
			return
		}
	}
	if len(r.result.Failures) < maxFailures {
		r.result.Failures = append(r.result.Failures, Failure{Statement: statement, Error: err.Error(), Count: 1})
	}
}

func (r *Run) noteClose(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeError = errors.Join(r.closeError, fmt.Errorf("close a workload connection: %w", err))
}

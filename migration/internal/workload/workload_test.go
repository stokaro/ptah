package workload_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/internal/workload"
)

// server stands in for a database. Statements take a millisecond, and while it
// is locked they wait for it to open.
type server struct {
	mu         sync.Mutex
	locked     chan struct{}
	failure    error
	settle     error
	refuse     error
	opened     int
	closed     int
	statements []string
}

func (s *server) open(context.Context) (workload.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refuse != nil {
		return nil, s.refuse
	}
	s.opened++
	return &session{server: s}, nil
}

// set changes the server under its lock.
func (s *server) set(change func(*server)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(s)
}

func (s *server) lock()   { s.set(func(s *server) { s.locked = make(chan struct{}) }) }
func (s *server) unlock() { s.set(func(s *server) { close(s.locked); s.locked = nil }) }

// connections returns how many sessions were opened and how many are closed.
func (s *server) connections() (opened, closed int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opened, s.closed
}

type session struct{ server *server }

func (s *session) Execute(ctx context.Context, statement string) error {
	s.server.mu.Lock()
	s.server.statements = append(s.server.statements, statement)
	locked := s.server.locked
	s.server.mu.Unlock()
	if locked != nil {
		select {
		case <-locked:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	time.Sleep(time.Millisecond)
	s.server.mu.Lock()
	defer s.server.mu.Unlock()
	return s.server.failure
}

func (s *session) Settle(context.Context) error {
	s.server.mu.Lock()
	defer s.server.mu.Unlock()
	return s.server.settle
}

func (s *session) Close() error {
	s.server.mu.Lock()
	defer s.server.mu.Unlock()
	s.server.closed++
	return nil
}

func options(s *server) workload.Options {
	return workload.Options{
		Connections: 2, Rate: 20, Statements: []string{"a", "b", "c"}, Drain: 10 * time.Second, Open: s.open,
	}
}

// The statements are spread over the second, and each connection takes the next
// one of the list.
func TestRun_SendsAtItsRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		s := &server{}
		run, err := workload.Start(t.Context(), options(s))
		c.Assert(err, qt.IsNil)
		time.Sleep(975 * time.Millisecond)

		result, err := run.Stop()

		c.Assert(err, qt.IsNil)
		c.Assert(result.Total, qt.Equals, workload.Phase{Statements: 20, LongestWait: time.Millisecond})
		c.Assert(result.Before, qt.Equals, result.Total)
		c.Assert(s.statements[:4], qt.DeepEquals, []string{"a", "b", "c", "a"})
		opened, closed := s.connections()
		c.Assert(opened, qt.Equals, 2)
		c.Assert(closed, qt.Equals, 2)
	})
}

// A statement the step blocks counts to the step, although it was sent before
// it, and the turns its connection missed are not made up for.
func TestRun_MeasuresWhatTheStepBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		s := &server{}
		run, err := workload.Start(t.Context(), options(s))
		c.Assert(err, qt.IsNil)
		time.Sleep(475 * time.Millisecond)
		s.lock()
		time.Sleep(50 * time.Millisecond)

		run.StepStarted()
		time.Sleep(3 * time.Second)
		s.unlock()
		run.StepEnded()
		time.Sleep(500 * time.Millisecond)
		result, err := run.Stop()

		c.Assert(err, qt.IsNil)
		c.Assert(result.Before, qt.Equals, workload.Phase{Statements: 10, LongestWait: time.Millisecond})
		c.Assert(result.During, qt.Equals, workload.Phase{Statements: 2, LongestWait: 3026 * time.Millisecond})
		c.Assert(result.After, qt.Equals, workload.Phase{Statements: 10, LongestWait: time.Millisecond})
		c.Assert(result.Total, qt.Equals, workload.Phase{Statements: 22, LongestWait: 3026 * time.Millisecond})
	})
}

func TestRun_CountsErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		s := &server{}
		run, err := workload.Start(t.Context(), options(s))
		c.Assert(err, qt.IsNil)
		time.Sleep(475 * time.Millisecond)
		run.StepStarted()
		s.set(func(s *server) { s.failure = errors.New("no such column") })
		run.StepEnded()
		time.Sleep(300 * time.Millisecond)

		result, err := run.Stop()

		c.Assert(err, qt.IsNil)
		c.Assert(result.Total.Errors, qt.Equals, 6)
		c.Assert(result.After.Errors, qt.Equals, 6)
		c.Assert(result.Failures, qt.DeepEquals, []workload.Failure{
			{Statement: "b", Error: "no such column", Count: 2},
			{Statement: "c", Error: "no such column", Count: 2},
			{Statement: "a", Error: "no such column", Count: 2},
		})
	})
}

// A connection the server closed is replaced, as an application's pool does, and
// while none can be opened each turn is an error.
func TestRun_ReplacesALostConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		s := &server{}
		run, err := workload.Start(t.Context(), options(s))
		c.Assert(err, qt.IsNil)
		time.Sleep(75 * time.Millisecond)
		s.set(func(s *server) {
			s.settle, s.refuse = errors.New("connection closed"), errors.New("too many connections")
		})
		time.Sleep(200 * time.Millisecond)
		s.set(func(s *server) { s.settle, s.refuse = nil, nil })
		time.Sleep(200 * time.Millisecond)

		result, err := run.Stop()

		c.Assert(err, qt.IsNil)
		c.Assert(result.Total.Statements, qt.Equals, 10)
		c.Assert(result.Failures[0].Error, qt.Equals, "open a connection in place of a lost one: too many connections")
		c.Assert(result.Total.Errors, qt.Equals, 2)
		opened, closed := s.connections()
		c.Assert(opened, qt.Equals, 4)
		c.Assert(closed, qt.Equals, 4)
	})
}

// A statement nothing releases does not hold the run open. It is cut off and
// counted, and its connection is closed.
func TestRun_StopCutsOffAStatementThatNeverEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		s := &server{}
		s.lock()
		run, err := workload.Start(t.Context(), options(s))
		c.Assert(err, qt.IsNil)
		run.StepStarted()
		time.Sleep(time.Second)
		run.StepEnded()

		result, err := run.Stop()

		c.Assert(err, qt.IsNil)
		c.Assert(result.During.Statements, qt.Equals, 2)
		c.Assert(result.During.Errors, qt.Equals, 2)
		c.Assert(result.During.LongestWait, qt.Equals, 11*time.Second)
		c.Assert(result.Failures[0].Error, qt.Equals, "no answer when the workload ended")
		opened, closed := s.connections()
		c.Assert(closed, qt.Equals, opened)
	})
}

// A canceled run ends at once with no statement counted as failed. synctest
// fails the test when a goroutine of the run is left.
func TestRun_ACanceledRunLeavesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		s := &server{}
		ctx, cancel := context.WithCancel(t.Context())
		run, err := workload.Start(ctx, options(s))
		c.Assert(err, qt.IsNil)
		time.Sleep(75 * time.Millisecond)
		s.lock()
		time.Sleep(time.Second)
		cancel()
		canceled := time.Now()

		result, err := run.Stop()

		c.Assert(err, qt.IsNil)
		c.Assert(time.Since(canceled), qt.Equals, time.Duration(0))
		c.Assert(result.Total, qt.Equals, workload.Phase{Statements: 2, LongestWait: time.Millisecond})
		opened, closed := s.connections()
		c.Assert(closed, qt.Equals, opened)
		again, err := run.Stop()
		c.Assert(err, qt.IsNil)
		c.Assert(again, qt.DeepEquals, result)
	})
}

func TestStart_ClosesWhatItOpened_FailurePath(t *testing.T) {
	c := qt.New(t)
	s := &server{}
	count := 0
	open := func(ctx context.Context) (workload.Session, error) {
		count++
		s.set(func(s *server) { s.refuse = map[int]error{3: errors.New("too many connections")}[count] })
		return s.open(ctx)
	}

	run, err := workload.Start(t.Context(), workload.Options{Connections: 4, Rate: 1, Statements: []string{"a"}, Open: open})

	c.Assert(err, qt.ErrorMatches, "open workload connection 3 of 4: too many connections")
	c.Assert(run, qt.IsNil)
	opened, closed := s.connections()
	c.Assert(opened, qt.Equals, 2)
	c.Assert(closed, qt.Equals, 2)
}

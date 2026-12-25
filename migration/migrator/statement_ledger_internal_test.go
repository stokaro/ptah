package migrator

// White-box testing required: the time a record write is given is a property of
// its context, which no exported function returns, and the ledger's order of
// writes when the migration lock is lost needs a lock that a test can take away
// between two statements.

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	qt "github.com/frankban/quicktest"
)

// A slow write does not end a run that goes on, however long it takes.
func TestDurableRevisionWriteContext_LiveRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		ctx, cancel := durableRevisionWriteContext(t.Context())
		defer cancel()

		time.Sleep(time.Hour)

		c.Assert(ctx.Err(), qt.IsNil)
	})
}

// A canceled run has revisionWriteTimeout to record what it did, counted from
// the cancellation.
func TestDurableRevisionWriteContext_CanceledRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		run, stop := context.WithCancel(t.Context())
		ctx, cancel := durableRevisionWriteContext(run)
		defer cancel()
		time.Sleep(time.Hour)
		stop()

		time.Sleep(revisionWriteTimeout - time.Second)
		synctest.Wait()
		c.Assert(ctx.Err(), qt.IsNil)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		c.Assert(ctx.Err(), qt.IsNotNil)
	})
}

// recordingLedger is a ledger that keeps the names of its writes.
func recordingLedger(written *[]string, checkpointErr error) *statementLedger {
	return &statementLedger{
		mark: func(_ context.Context, event StatementEvent) error {
			*written = append(*written, "mark "+event.Statement)
			return nil
		},
		checkpoint: func(_ context.Context, event StatementEvent) error {
			*written = append(*written, "checkpoint "+event.Statement)
			return checkpointErr
		},
	}
}

func ledgerEvent(index int, statement string) StatementEvent {
	return StatementEvent{Statement: statement, Index: index, Total: 3}
}

// A run that stops after a statement, and records no failure because it lost
// the lock, leaves that statement counted.
func TestStatementLedger_CloseWritesWhatIsOwed(t *testing.T) {
	c := qt.New(t)
	var written []string
	ledger := recordingLedger(&written, nil)
	lost := errors.New("the lock is lost")
	c.Assert(ledger.before(t.Context(), ledgerEvent(1, "a")), qt.IsNil)
	c.Assert(ledger.after(t.Context(), ledgerEvent(1, "a")), qt.IsNil)
	c.Assert(written, qt.DeepEquals, []string{"mark a"})

	c.Assert(ledger.close(t.Context(), lost), qt.Equals, lost)

	c.Assert(written, qt.DeepEquals, []string{"mark a", "checkpoint a"})
}

// A statement that failed is not counted when the run ends.
func TestStatementLedger_CloseAfterAFailedStatement(t *testing.T) {
	c := qt.New(t)
	var written []string
	ledger := recordingLedger(&written, nil)
	refused := errors.New("refused")
	c.Assert(ledger.before(t.Context(), ledgerEvent(1, "a")), qt.IsNil)
	c.Assert(ledger.after(t.Context(), ledgerEvent(1, "a")), qt.IsNil)
	c.Assert(ledger.before(t.Context(), ledgerEvent(2, "b")), qt.IsNil)

	c.Assert(ledger.close(t.Context(), refused), qt.Equals, refused)

	c.Assert(written, qt.DeepEquals, []string{"mark a", "mark b"})
}

// A checkpoint that cannot be written fails a run that had no other failure,
// and says that its statement ran.
func TestStatementLedger_CheckpointFails(t *testing.T) {
	c := qt.New(t)
	var written []string
	ledger := recordingLedger(&written, errors.New("disk full"))
	c.Assert(ledger.before(t.Context(), ledgerEvent(1, "a")), qt.IsNil)
	c.Assert(ledger.after(t.Context(), ledgerEvent(1, "a")), qt.IsNil)

	err := ledger.close(t.Context(), nil)

	c.Assert(err, qt.ErrorMatches, "failed to checkpoint migration progress after statement 1: disk full")
	var progress *statementProgressError
	c.Assert(err, qt.ErrorAs, &progress)
	c.Assert(progress.applied, qt.Equals, 1)
}

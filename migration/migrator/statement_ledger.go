package migrator

import (
	"context"
	"time"
)

// statementLedger records the progress of a body whose statements each commit on
// their own, with one write for each statement. The mark before a statement
// ([Migrator.markMigrationStatementInFlight]) counts every statement before it,
// so it is also the checkpoint of the one that just ran. The checkpoint is
// written on its own only where no mark follows: after the last statement,
// before a unit that commits together with its own checkpoint, before a
// [StatementObserver] is told of the statement, and when the run stops between
// two statements.
//
// A process that dies between a statement and the mark of the next one leaves
// the finished statement marked, so its outcome reads as unknown. That refuses
// a retry which would have been safe, and never repeats a statement.
type statementLedger struct {
	mark       statementProgressRecorder
	checkpoint statementProgressRecorder
	// owed is the statement that ran and that no write counts yet.
	owed *StatementEvent
}

// newStatementLedger returns the ledger of migration's body for direction.
func (m *Migrator) newStatementLedger(
	migration *Migration, startedAt time.Time, direction MigrationDirection,
) *statementLedger {
	marks := m.marksOf(migration, direction)
	return &statementLedger{
		mark: func(ctx context.Context, event StatementEvent) error {
			return m.markMigrationStatementInFlight(ctx, migration, startedAt, recordedAs(event, marks), direction)
		},
		checkpoint: func(ctx context.Context, event StatementEvent) error {
			return m.checkpointMigrationRevision(ctx, migration, startedAt, event, direction)
		},
	}
}

// before marks event's statement in flight, which counts the ones before it.
func (l *statementLedger) before(ctx context.Context, event StatementEvent) error {
	if err := l.mark(ctx, event); err != nil {
		return err
	}
	l.owed = nil
	return nil
}

// after notes that event's statement ran.
func (l *statementLedger) after(ctx context.Context, event StatementEvent) error {
	if event.Index < event.Total {
		l.owed = &event
		return nil
	}
	return l.checkpoint(ctx, event)
}

// settle writes the checkpoint the ledger still owes, if any.
func (l *statementLedger) settle(ctx context.Context) error {
	if l.owed == nil {
		return nil
	}
	event := *l.owed
	if err := l.checkpoint(ctx, event); err != nil {
		return &statementProgressError{err: err, event: event, applied: event.Index, phase: "after"}
	}
	l.owed = nil
	return nil
}

// close settles the ledger at the end of a run that ended with failure, or with
// nil. A run that failed reports its own failure: the record of that failure
// follows, and where a run writes none, because it lost the migration lock, a
// checkpoint that could not be written leaves the statement marked.
func (l *statementLedger) close(ctx context.Context, failure error) error {
	err := l.settle(ctx)
	if failure != nil {
		return failure
	}
	return err
}

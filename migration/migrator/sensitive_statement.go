package migrator

import (
	"cmp"
	"context"
	"errors"

	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/sensitivesql"
	"ptah.run/migration/internal/stmttrace"
)

// hidingSensitive runs body, the statements of a migration that sql holds, and
// takes the values of a statement the migration marks with
// `-- atlas:sensitive` out of every text about the run: the error, which the
// caller records in the revision row as well, a line the engine's writer logs
// under the context, and the diagnostics of the command the context belongs to.
// The statements themselves reach the server as they are written.
//
// It reads sql for the marks once and passes them to body, which shows each
// statement by them.
func hidingSensitive(ctx context.Context, dialect, sql string, body func(context.Context, sensitivesql.Marks) error) error {
	marks := sensitivesql.Of(sql, dialect)
	if marks.None() {
		return body(ctx, marks)
	}
	return hideSensitive(body(dburldisplay.RecordErrorRule(ctx, marks.Text), marks), marks)
}

// hideSensitive takes the values marks hides out of err. The errors that carry
// the statement they are about get it as it is shown, and keep their place in
// the chain, because what reads a failure looks for them by type.
func hideSensitive(err error, marks sensitivesql.Marks) error {
	if err == nil || marks.None() {
		return err
	}
	if failure, ok := errors.AsType[*MigrationExecutionError](err); ok {
		failure.hide(marks)
	}
	if observation, ok := errors.AsType[*StatementObservationError](err); ok {
		observation.Err = marks.Error(observation.Err)
		observation.Event.Statement = marks.Statement(observation.Event.Statement)
	}
	if progress, ok := errors.AsType[*statementProgressError](err); ok {
		progress.event.Statement = marks.Statement(progress.event.Statement)
	}
	return marks.Error(err)
}

// hide shows the failed statement without the values marks hides, and keeps the
// statement that was sent for [FailureCauseOf], which places the server's
// position in it.
func (e *MigrationExecutionError) hide(marks sensitivesql.Marks) {
	shown := marks.Statement(e.Statement)
	if shown != e.Statement {
		e.written, e.Statement = e.Statement, shown
	}
	e.Err = marks.Error(e.Err)
}

// sentText is the failed statement as the server got it, which decides what the
// failure left in the database. It is not for a text about the run.
func (e *MigrationExecutionError) sentText() string { return cmp.Or(e.written, e.Statement) }

// shownStatement is statement of body as the row of a failed run holds it. It
// reads the whole body, so what shows each statement of one keeps its marks.
func (m *Migrator) shownStatement(body, statement string) string {
	return sensitivesql.Of(body, m.connectionDialect()).Statement(statement)
}

// marksOf reads the marked statements of migration's body of direction.
func (m *Migrator) marksOf(migration *Migration, direction MigrationDirection) sensitivesql.Marks {
	return sensitivesql.Of(migration.body(direction).Text, m.connectionDialect())
}

// recordedStatement is a statement as a revision row holds it while the
// statement runs. [recordedAs] is the one way to make it, so a row cannot get
// the statement as it was sent.
type recordedStatement struct {
	shown        string
	index, total int
}

// recordedAs is event for a revision row, without the values marks hides.
func recordedAs(event StatementEvent, marks sensitivesql.Marks) recordedStatement {
	return recordedStatement{shown: marks.Statement(event.Statement), index: event.Index, total: event.Total}
}

// tracedStatement is event as a tracer hears about it, without the values marks
// hides.
func tracedStatement(event StatementEvent, marks sensitivesql.Marks) stmttrace.Statement {
	return stmttrace.Statement{
		File: event.SourcePath, Index: event.Index, Total: event.Total,
		Text: marks.Statement(event.Statement),
	}
}

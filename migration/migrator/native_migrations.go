package migrator

import (
	"context"
	"fmt"
	"io/fs"
	"strings"

	"ptah.run/dbschema"
	"ptah.run/internal/migrationsplit"
	"ptah.run/migration/internal/stmttrace"
)

// A migration of a native migration format is written in a format its
// engine's provider declares, such as a JSON document of commands, rather
// than in SQL. The migrator does not read the file: the provider splits it
// into the units its engine runs, each unit carrying its source text, and the
// migrator runs the units in order through the provider, recording progress
// after each one as it does for the statements of a SQL file. The source of a
// unit is what partial hashes digest, what a failure records and what an
// observer hears; the checksum is over the file's bytes. Nothing on this path
// is SQL, so the migration's UpSQL and DownSQL stay empty and every check
// that reads SQL finds nothing to read.

// nativeMigrationFile builds the half of a migration that the file at
// filename, written in format, holds.
func nativeMigrationFile(fsys fs.FS, filename, format string, hooks statementExecutionHooks) (sqlMigrationFile, string, error) {
	raw, err := fs.ReadFile(fsys, filename)
	if err != nil {
		return sqlMigrationFile{}, "", err
	}
	body := migrationsplit.Body{Text: string(raw), Format: format}
	return sqlMigrationFile{
		fn: func(ctx context.Context, conn *dbschema.DatabaseConnection, _ migrationExecutionMode) error {
			return executeNativeMigrationFile(ctx, conn, filename, body, hooks)
		},
		sourcePath: filename,
		refuseByHooks: func(*dbschema.DatabaseConnection) error {
			return refuseNativeValidator(filename, body, hooks)
		},
	}, body.Text, nil
}

// refuseNativeValidator refuses a file of a native format in a run that
// installs a statement validator: the validator reads SQL statements, and a
// file of a native format holds none, so the run cannot give it what it
// would check.
func refuseNativeValidator(filename string, body migrationsplit.Body, hooks statementExecutionHooks) error {
	if hooks.validator == nil {
		return nil
	}
	return fmt.Errorf("%s is written in migration format %q, and this run checks SQL statements, which the file does not hold",
		filename, body.Format)
}

// executeNativeMigrationFile runs the units the provider splits body into,
// in order. A unit an earlier attempt committed is skipped, as a statement
// of a SQL file is. The statement interceptor reads SQL and is not offered a
// unit; the observer hears each unit that ran, with its source.
func executeNativeMigrationFile(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	filename string,
	body migrationsplit.Body,
	hooks statementExecutionHooks,
) error {
	if err := refuseNativeValidator(filename, body, hooks); err != nil {
		return err
	}
	grammar := grammarFor(conn)
	if err := grammar.refuse(body); err != nil {
		return fmt.Errorf("%s: %w", filename, err)
	}
	units, err := grammar.split(body)
	if err != nil {
		return fmt.Errorf("%s: %w", filename, err)
	}
	for i, unit := range units {
		event := StatementEvent{SourcePath: filename, Statement: strings.TrimSpace(unit.source), Index: i + 1, Total: len(units)}
		if migrationStatementAlreadyApplied(ctx, event.Index) {
			continue
		}
		traced := stmttrace.Statement{File: filename, Index: event.Index, Total: event.Total, Text: event.Statement}
		if err := stmttrace.Run(ctx, traced, func() error {
			return runNativeUnit(ctx, conn, event, unit.native, hooks.observer)
		}); err != nil {
			return err
		}
	}
	return nil
}

// runNativeUnit runs one unit of a native migration file, records that it
// ran and reports it to the observer. A unit the committer claims, one that
// changes data only, runs together with its checkpoint.
func runNativeUnit(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	event StatementEvent,
	unit migrationsplit.Native,
	observer StatementObserver,
) error {
	if err := migrationLockLost(ctx); err != nil {
		return err
	}
	committed, err := commitStatement(ctx, event)
	if err != nil {
		return nativeUnitError(err, event)
	}
	if committed {
		if err := observeExecutedStatement(ctx, event); err != nil {
			return err
		}
		return observeMigrationFileStatement(ctx, observer, event)
	}
	if err := recordStatementProgressBefore(ctx, event); err != nil {
		return err
	}
	if err := executeNativeOn(ctx, conn, unit); err != nil {
		return nativeUnitError(markedStatementFailure(ctx, conn, event.Statement, err), event)
	}
	if err := recordAndObserveExecutedStatement(ctx, event); err != nil {
		return err
	}
	return observeMigrationFileStatement(ctx, observer, event)
}

// nativeUnitError reports that event's unit failed.
func nativeUnitError(err error, event StatementEvent) error {
	failure := sentStatementError(fmt.Errorf("failed to execute migration unit: %w", err), event.Statement, event.Index, event.Total)
	failure.SourcePath = event.SourcePath
	failure.unit = true
	return failure
}

// executeNativeOn runs one native unit on conn's execution handle: the
// session, or the transaction a copy of the connection runs in.
func executeNativeOn(ctx context.Context, conn *dbschema.DatabaseConnection, unit migrationsplit.Native) error {
	executor, ok := conn.Writer().(migrationsplit.NativeExecutor)
	if !ok {
		return fmt.Errorf("the %s connection runs no unit of a native migration format", databaseConnectionDialect(conn))
	}
	return executor.ExecuteNative(ctx, unit)
}

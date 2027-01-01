// Package schematx owns the database/sql transaction a schema writer hands out.
//
// The MySQL, PostgreSQL, SQL Server and SQLite writers each begin one, run
// statements in it and end it. What they share is here: the lock, the answers
// of a dry run and of a closed transaction, and the evidence that a canceled
// context ended the transaction, which the migrator reads to decide whether a
// failed rollback still left the database as it was. What an engine does in its
// own way it supplies as [Steps]: how a statement runs and how its failure is
// explained, and what has to happen on the connection around the end.
package schematx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"log/slog"
	"sync"

	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/sqlrunner"
)

var (
	errNoConnection = errors.New("no database connection")
	errClosed       = errors.New("transaction is closed")
)

// Steps is what an engine does in its own way. Every function runs with the
// transaction locked and open, and none runs in a dry run.
type Steps struct {
	// Execute runs one statement text in the open transaction and explains its
	// failure.
	Execute func(ctx context.Context, open *Open, sqlExpr string, args []any) (sql.Result, error)
	// BeforeCommit runs ahead of the commit, or is nil. Where it returns an
	// error it has rolled tx back, and the transaction ends with that error.
	BeforeCommit func(tx *sql.Tx) error
	// BeforeRollback runs ahead of the rollback, or is nil. Its error is
	// reported beside the rollback's own and does not stop it.
	BeforeRollback func(tx *sql.Tx) error
	// Ended runs once the transaction has committed or rolled back, or is nil.
	Ended func()
}

// Open is the handle of an open transaction. [Steps.Execute] may end Tx and put
// the transaction it began instead there, or nil where it could begin none,
// which leaves the transaction closed.
type Open struct{ Tx *sql.Tx }

// Transaction is one transaction of a schema writer. It implements
// [ptah.run/catalog.CancellationRollback]. Its methods may be called from
// several goroutines.
type Transaction struct {
	beginContext     context.Context
	canceledRollback bool
	mu               sync.Mutex
	open             Open
	dryRun           bool
	steps            Steps
}

// Beginner begins the database/sql transaction. It is nil where the writer has
// no connection.
type Beginner func(ctx context.Context) (*sql.Tx, error)

// On begins transactions on runner. A nil runner is a writer without a
// connection.
func On(runner sqlrunner.Runner) Beginner {
	if runner == nil {
		return nil
	}
	return func(ctx context.Context) (*sql.Tx, error) { return runner.BeginTx(ctx, nil) }
}

// Begin begins a transaction. Canceling ctx rolls it back, which
// [Transaction.RolledBackByCancellation] then reports.
func Begin(ctx context.Context, begin Beginner, steps Steps) (*Transaction, error) {
	if begin == nil {
		return nil, errNoConnection
	}
	tx, err := begin(ctx)
	if err != nil {
		return nil, err
	}
	return &Transaction{beginContext: ctx, open: Open{Tx: tx}, steps: steps}, nil
}

// DryRun is the transaction of a dry run: it holds no connection, reports each
// call in the log and runs nothing. kind is what the log says the run would
// begin.
func DryRun(kind string) *Transaction {
	slog.Info("[DRY RUN] Would begin " + kind)
	return &Transaction{dryRun: true}
}

// LogStatement reports the statement a dry run leaves out.
func LogStatement(ctx context.Context, sqlExpr string, args []any) {
	slog.Info("[DRY RUN] Would execute SQL", "sql", dburldisplay.PlannedStatement(ctx, sqlExpr), "args", args)
}

// ExecuteSQL runs sqlExpr in the transaction.
func (t *Transaction) ExecuteSQL(ctx context.Context, sqlExpr string, args ...any) error {
	_, err := t.execute(ctx, sqlExpr, args)
	return err
}

func (t *Transaction) execute(ctx context.Context, sqlExpr string, args []any) (sql.Result, error) {
	if t.dryRun {
		LogStatement(ctx, sqlExpr, args)
		return driver.RowsAffected(0), nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.open.Tx == nil {
		return nil, errClosed
	}
	return t.steps.Execute(ctx, &t.open, sqlExpr, args)
}

// Do runs use with the open transaction, which stays locked meanwhile. A dry
// run does nothing and returns nil, and a closed transaction returns an error.
func (t *Transaction) Do(use func(tx *sql.Tx) error) error {
	if t.dryRun {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.open.Tx == nil {
		return errClosed
	}
	return use(t.open.Tx)
}

// SchemaQueryRunner binds schema and data reads, and session-state statements
// that must observe the same catalog, to the live transaction. A dry run and a
// closed transaction have no runner.
func (t *Transaction) SchemaQueryRunner() sqlrunner.Runner {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.dryRun || t.open.Tx == nil {
		return nil
	}
	return sqlrunner.NewTx(t.open.Tx)
}

// Commit commits the transaction. A closed transaction returns an error.
func (t *Transaction) Commit() error {
	if t.dryRun {
		slog.Info("[DRY RUN] Would commit transaction")
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.open.Tx == nil {
		return errClosed
	}
	if t.steps.BeforeCommit != nil {
		if err := t.steps.BeforeCommit(t.open.Tx); err != nil {
			t.end()
			return err
		}
	}
	err := t.open.Tx.Commit()
	t.end()
	return err
}

// Rollback rolls the transaction back. A closed transaction returns nil, so a
// deferred rollback after a commit is no error.
func (t *Transaction) Rollback() error {
	if t.dryRun {
		slog.Info("[DRY RUN] Would rollback transaction")
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.open.Tx == nil {
		return nil
	}
	var stepErr error
	if t.steps.BeforeRollback != nil {
		stepErr = t.steps.BeforeRollback(t.open.Tx)
	}
	err := t.open.Tx.Rollback()
	t.canceledRollback = t.beginContext != nil && t.beginContext.Err() != nil
	t.end()
	if stepErr != nil {
		return errors.Join(err, stepErr)
	}
	return err
}

// end closes the transaction for every later call.
func (t *Transaction) end() {
	t.open.Tx = nil
	if t.steps.Ended != nil {
		t.steps.Ended()
	}
}

// IsDryRun reports whether the transaction belongs to a dry run.
func (t *Transaction) IsDryRun() bool { return t.dryRun }

// RolledBackByCancellation reports that the context the transaction began with
// was done once [Transaction.Rollback] had run. The database/sql transaction is
// bound to that context, so it was rolled back whatever Rollback returned. A
// canceled statement context says nothing of the transaction and does not
// count.
func (t *Transaction) RolledBackByCancellation() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.canceledRollback
}

// RowTransaction is a [Transaction] of an engine whose writer also counts and
// reads rows. An engine whose transaction lacks the two methods keeps callers
// from reading a count or a row it does not answer for.
type RowTransaction struct{ *Transaction }

// ExecContext is ExecuteSQL that also returns the driver's result, so a caller
// that writes inside the transaction can count the rows its statement matched.
// A dry run counts zero.
func (t RowTransaction) ExecContext(ctx context.Context, sqlExpr string, args ...any) (sql.Result, error) {
	return t.execute(ctx, sqlExpr, args)
}

// ScanRow reads one row in the transaction into dest, so a caller that writes
// there can read back what it wrote. A query that finds no row returns
// [sql.ErrNoRows], and so does a dry run, which opened no transaction.
func (t RowTransaction) ScanRow(ctx context.Context, dest []any, query string, args ...any) error {
	if t.dryRun {
		return sql.ErrNoRows
	}
	return t.Do(func(tx *sql.Tx) error { return tx.QueryRowContext(ctx, query, args...).Scan(dest...) })
}

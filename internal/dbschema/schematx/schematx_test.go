package schematx_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/schematx"
)

var errStep = errors.New("refused by the step")

// execute runs a statement as an engine without steps of its own does.
func execute(ctx context.Context, open *schematx.Open, sqlExpr string, args []any) (sql.Result, error) {
	return open.Tx.ExecContext(ctx, sqlExpr, args...)
}

// begin opens a transaction on a recording database with steps, whose Execute
// is filled in.
func begin(c *qt.C, steps schematx.Steps) (*dbtest.DB, *schematx.Transaction) {
	c.Helper()
	db := dbtest.OpenWithExec(c, nil, func(string, []driver.NamedValue) (driver.Result, error) {
		return driver.RowsAffected(3), nil
	})
	steps.Execute = execute
	tx, err := schematx.Begin(c.Context(), schematx.On(db.SQL), steps)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = tx.Rollback() })
	return db, tx
}

var _ catalog.CancellationRollback = (*schematx.Transaction)(nil)

func TestTransaction_Commit_HappyPath(t *testing.T) {
	c := qt.New(t)
	var steps []string
	db, tx := begin(c, schematx.Steps{
		BeforeCommit:   func(*sql.Tx) error { steps = append(steps, "before commit"); return nil },
		BeforeRollback: func(*sql.Tx) error { steps = append(steps, "before rollback"); return nil },
		Ended:          func() { steps = append(steps, "ended") },
	})

	c.Assert(tx.ExecuteSQL(c.Context(), "SELECT 1"), qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)

	c.Assert(tx.Rollback(), qt.IsNil)
	c.Assert(tx.RolledBackByCancellation(), qt.IsFalse)
	c.Assert([]int{db.CommitCount(), db.RollbackCount()}, qt.DeepEquals, []int{1, 0})
	c.Assert(steps, qt.DeepEquals, []string{"before commit", "ended"})
}

// A closed transaction refuses every use, and only Rollback takes it for done.
func TestTransaction_Closed_FailurePath(t *testing.T) {
	c := qt.New(t)
	_, tx := begin(c, schematx.Steps{})
	c.Assert(tx.Rollback(), qt.IsNil)
	rows := schematx.RowTransaction{Transaction: tx}

	_, execErr := rows.ExecContext(c.Context(), "SELECT 1")
	for name, err := range map[string]error{
		"execute": tx.ExecuteSQL(c.Context(), "SELECT 1"),
		"result":  execErr,
		"scan":    rows.ScanRow(c.Context(), nil, "SELECT 1"),
		"do":      tx.Do(func(*sql.Tx) error { return nil }),
		"commit":  tx.Commit(),
	} {
		c.Assert(err, qt.ErrorMatches, "transaction is closed", qt.Commentf("%s", name))
	}
	c.Assert(tx.SchemaQueryRunner(), qt.IsNil)
	c.Assert(tx.Rollback(), qt.IsNil)
}

// A step that refuses the commit has rolled back, so the transaction is over
// with the refusal, and the connection gets its settings back.
func TestTransaction_Commit_FailurePathRefusedByTheStep(t *testing.T) {
	c := qt.New(t)
	ended := 0
	db, tx := begin(c, schematx.Steps{
		BeforeCommit: func(tx *sql.Tx) error { return errors.Join(errStep, tx.Rollback()) },
		Ended:        func() { ended++ },
	})

	c.Assert(tx.Commit(), qt.ErrorIs, errStep)

	c.Assert(tx.ExecuteSQL(c.Context(), "SELECT 1"), qt.ErrorMatches, "transaction is closed")
	c.Assert([]int{db.CommitCount(), db.RollbackCount(), ended}, qt.DeepEquals, []int{0, 1, 1})
}

// The failure of a step ahead of the rollback is reported, and the rollback runs
// all the same.
func TestTransaction_Rollback_FailurePathOfTheStep(t *testing.T) {
	c := qt.New(t)
	db, tx := begin(c, schematx.Steps{BeforeRollback: func(*sql.Tx) error { return errStep }})

	c.Assert(tx.Rollback(), qt.ErrorIs, errStep)

	c.Assert(db.RollbackCount(), qt.Equals, 1)
	c.Assert(tx.Rollback(), qt.IsNil)
}

// An engine can begin the transaction again inside a statement, and the
// transaction goes on with the one it put there.
func TestTransaction_Execute_HappyPathBeginsAgain(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenWithExec(c, nil, nil)
	tx, err := schematx.Begin(c.Context(), schematx.On(db.SQL), schematx.Steps{
		Execute: func(ctx context.Context, open *schematx.Open, _ string, _ []any) (sql.Result, error) {
			c.Assert(open.Tx.Rollback(), qt.IsNil)
			var err error
			open.Tx, err = db.SQL.BeginTx(ctx, nil)
			return driver.RowsAffected(0), err
		},
	})
	c.Assert(err, qt.IsNil)

	c.Assert(tx.ExecuteSQL(c.Context(), "PRAGMA foreign_keys = OFF"), qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)

	c.Assert([]int{db.BeginCount(), db.RollbackCount(), db.CommitCount()}, qt.DeepEquals, []int{2, 1, 1})
}

// The context the transaction began with decides the evidence, and a canceled
// statement does not count.
func TestTransaction_RolledBackByCancellation(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenWithExec(c, nil, nil)
	ctx, cancel := context.WithCancel(c.Context())
	defer cancel()
	tx, err := schematx.Begin(ctx, schematx.On(db.SQL), schematx.Steps{Execute: execute})
	c.Assert(err, qt.IsNil)
	statement, cancelStatement := context.WithCancel(ctx)
	cancelStatement()
	c.Assert(tx.ExecuteSQL(statement, "SELECT 1"), qt.ErrorIs, context.Canceled)
	c.Assert(tx.RolledBackByCancellation(), qt.IsFalse)

	cancel()
	_ = tx.Rollback()

	c.Assert(tx.RolledBackByCancellation(), qt.IsTrue)
}

func TestBegin_FailurePathWithoutAConnection(t *testing.T) {
	c := qt.New(t)

	tx, err := schematx.Begin(c.Context(), schematx.On(nil), schematx.Steps{Execute: execute})

	c.Assert(err, qt.ErrorMatches, "no database connection")
	c.Assert(tx, qt.IsNil)
}

// A dry run answers every call and runs nothing. It reads no row, and it holds
// no runner a read could go to.
func TestDryRun(t *testing.T) {
	c := qt.New(t)
	tx := schematx.RowTransaction{Transaction: schematx.DryRun("transaction")}

	result, err := tx.ExecContext(c.Context(), "SELECT 1")
	c.Assert(err, qt.IsNil)
	c.Assert(result, qt.Equals, sql.Result(driver.RowsAffected(0)))
	c.Assert(tx.ExecuteSQL(c.Context(), "SELECT 1"), qt.IsNil)
	c.Assert(tx.ScanRow(c.Context(), nil, "SELECT 1"), qt.ErrorIs, sql.ErrNoRows)
	c.Assert(tx.Do(func(*sql.Tx) error { return errStep }), qt.IsNil)
	c.Assert(tx.SchemaQueryRunner(), qt.IsNil)
	c.Assert(tx.IsDryRun(), qt.IsTrue)
	c.Assert(tx.Commit(), qt.IsNil)
	c.Assert(tx.Rollback(), qt.IsNil)
}

// Only an engine that wraps its transaction in a RowTransaction lets a caller
// count rows. The migrator reads a count of zero off a transaction without the
// method, so an engine must not gain it by accident.
func TestTransaction_CountsRowsOnlyAsARowTransaction(t *testing.T) {
	c := qt.New(t)
	_, tx := begin(c, schematx.Steps{})

	_, counts := any(tx).(interface {
		ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	})
	c.Assert(counts, qt.IsFalse)
	result, err := schematx.RowTransaction{Transaction: tx}.ExecContext(c.Context(), "UPDATE t SET a = 1")
	c.Assert(err, qt.IsNil)
	affected, err := result.RowsAffected()
	c.Assert(err, qt.IsNil)
	c.Assert(affected, qt.Equals, int64(3))
}

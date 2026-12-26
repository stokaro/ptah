package sqlite_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/sqlite"
)

// rebuildStatements is the create-copy-drop-rename sequence SQLite's own ALTER
// TABLE procedure prescribes, between the foreign-key pragmas the planner
// emits around it.
func rebuildStatements(copyPredicate string) []string {
	return []string{
		`PRAGMA foreign_keys = off`,
		`CREATE TABLE "__rebuild_t" ("id" INTEGER PRIMARY KEY, "a" TEXT NOT NULL)`,
		`INSERT INTO "__rebuild_t" ("id", "a") SELECT "id", "a" FROM "t"` + copyPredicate,
		`DROP TABLE "t"`,
		`ALTER TABLE "__rebuild_t" RENAME TO "t"`,
		`PRAGMA foreign_keys = on`,
	}
}

// openRebuildDB opens a file database whose lock waits are bounded. A rebuild
// test that fails mid-transaction leaves that transaction open, and every
// later query on the pool would then block on the file lock until the whole
// test binary timed out -- a hang reads as infrastructure trouble rather than
// as the assertion it is.
func openRebuildDB(t *testing.T) *sql.DB {
	t.Helper()

	path := filepath.Join(t.TempDir(), "rebuild.sqlite")
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(1)&_pragma=busy_timeout(2000)")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// beginRebuild starts the session-scoped transaction and guarantees it is
// closed even when an assertion below it fails.
func beginRebuild(t *testing.T, writer *sqlite.Writer) catalog.SchemaTransaction {
	t.Helper()

	tx, err := writer.BeginTransactionWithoutForeignKeys(boundedContext(t))
	if err != nil {
		t.Fatalf("begin rebuild transaction: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

func seedReferencedTable(t *testing.T, db *sql.DB) {
	t.Helper()
	execSQL(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT)`)
	execSQL(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, t_id INTEGER REFERENCES t(id))`)
	execSQL(t, db, `INSERT INTO t (id, a) VALUES (1, 'x')`)
	execSQL(t, db, `INSERT INTO c (id, t_id) VALUES (1, 1)`)
}

// rebuildTestTimeout bounds every database call these tests make. A rebuild
// that fails mid-transaction can leave that transaction open, and a leaked
// transaction holds its pooled connection forever: the next query would then
// wait for a connection that is never coming back, which database/sql does
// without a deadline of its own. Bounded, that surfaces as a failed assertion
// instead of a hung package.
const rebuildTestTimeout = 5 * time.Second

func boundedContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), rebuildTestTimeout)
	t.Cleanup(cancel)
	return ctx
}

func executeAll(t *testing.T, tx interface {
	ExecuteSQL(context.Context, string, ...any) error
}, statements []string,
) error {
	t.Helper()
	for _, statement := range statements {
		err := tx.ExecuteSQL(boundedContext(t), statement)
		if err != nil {
			return err
		}
	}
	return nil
}

func scalar(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	var value sql.NullString
	if err := db.QueryRowContext(boundedContext(t), query).Scan(&value); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return value.String
}

func TestRebuildTransactionKeepsInboundReferences(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedReferencedTable(t, db)
	writer := sqlite.NewSQLiteWriter(db, "")

	// Without the session, DROP TABLE t fails outright: the child row makes it
	// a foreign-key violation. Measured on SQLite 3.51.
	tx := beginRebuild(t, writer)
	c.Assert(executeAll(t, tx, rebuildStatements("")), qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)

	c.Assert(scalar(t, db, `SELECT count(*) FROM c`), qt.Equals, "1")
	c.Assert(scalar(t, db, `SELECT count(*) FROM t`), qt.Equals, "1")
	c.Assert(scalar(t, db, `SELECT sql FROM sqlite_master WHERE name = 't'`), qt.Contains, "NOT NULL")
	c.Assert(scalar(t, db, `SELECT count(*) FROM pragma_foreign_key_check`), qt.Equals, "0")
}

func TestRebuildTransactionRefusesToOrphanARow(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedReferencedTable(t, db)
	writer := sqlite.NewSQLiteWriter(db, "")

	// Enforcement is off for the whole transaction, so nothing stops a rebuild
	// from leaving a child row pointing at a parent that no longer exists. The
	// check before the commit is what turns that into a refusal instead of a
	// quietly inconsistent database.
	tx := beginRebuild(t, writer)
	c.Assert(executeAll(t, tx, rebuildStatements(` WHERE "id" <> 1`)), qt.IsNil)

	err := tx.Commit()
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "sqlite: the transaction leaves rows that violate a foreign key: 1 row(s) of c violate the foreign key to t")

	// The refusal rolled the rebuild back rather than leaving it half-applied.
	c.Assert(scalar(t, db, `SELECT count(*) FROM t`), qt.Equals, "1")
	c.Assert(scalar(t, db, `SELECT sql FROM sqlite_master WHERE name = 't'`), qt.Not(qt.Contains), "NOT NULL")
	c.Assert(scalar(t, db, `SELECT count(*) FROM pragma_foreign_key_check`), qt.Equals, "0")
}

func TestRefusedRebuildLeavesAPinnedConnectionUsable(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedReferencedTable(t, db)

	// Pinned, because that is where the refusal has to roll back for itself.
	// On a pool the connection goes back when the session releases it and the
	// driver ends the transaction on the way; a pinned connection is never
	// released, so a refusal that only reported the violation would leave the
	// transaction open on it forever.
	conn, err := db.Conn(boundedContext(t))
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(conn.Close(), qt.IsNil) }()

	writer := sqlite.NewSQLiteWriterForConnection(conn, "")
	tx := beginRebuild(t, writer)
	c.Assert(executeAll(t, tx, rebuildStatements(` WHERE "id" <> 1`)), qt.IsNil)

	err = tx.Commit()
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "violate the foreign key to t")

	// The connection answers, which it cannot do with a transaction still open
	// on it, and it answers with the schema the refusal preserved.
	var definition string
	c.Assert(
		conn.QueryRowContext(boundedContext(t), `SELECT sql FROM sqlite_master WHERE name = 't'`).Scan(&definition),
		qt.IsNil,
	)
	c.Assert(definition, qt.Not(qt.Contains), "NOT NULL")
}

func TestRebuildTransactionRestoresEnforcementOnTheConnection(t *testing.T) {
	tests := []struct {
		name   string
		finish func(tx interface {
			Commit() error
			Rollback() error
		}) error
	}{
		{
			name: "after a commit",
			finish: func(tx interface {
				Commit() error
				Rollback() error
			}) error {
				return tx.Commit()
			},
		},
		{
			name: "after a rollback",
			finish: func(tx interface {
				Commit() error
				Rollback() error
			}) error {
				return tx.Rollback()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			seedReferencedTable(t, db)

			// Pinned rather than pooled, so the assertion names the connection
			// the session actually borrowed. On a pool it could read any other.
			conn, err := db.Conn(boundedContext(t))
			c.Assert(err, qt.IsNil)
			defer func() { c.Assert(conn.Close(), qt.IsNil) }()

			writer := sqlite.NewSQLiteWriterForConnection(conn, "")
			tx := beginRebuild(t, writer)
			c.Assert(executeAll(t, tx, rebuildStatements("")), qt.IsNil)
			_ = tt.finish(tx)

			var enforced int
			c.Assert(
				conn.QueryRowContext(boundedContext(t), "PRAGMA foreign_keys").Scan(&enforced),
				qt.IsNil,
			)
			c.Assert(enforced, qt.Equals, 1)
		})
	}
}

// A rebuild plan turns legacy_alter_table on around a rename that a view or a
// trigger names, and off after it. A plan that stops between the two leaves it
// on, and the connection would then rename tables without rewriting what names
// them for whoever borrows it next. The session puts back the value it found,
// whether the transaction commits or rolls back.
func TestRebuildTransactionRestoresTheRenameSettingOnTheConnection(t *testing.T) {
	tests := []struct {
		name   string
		finish func(tx catalog.SchemaTransaction) error
	}{
		{name: "after a commit", finish: catalog.SchemaTransaction.Commit},
		{name: "after a rollback", finish: catalog.SchemaTransaction.Rollback},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			db := openRebuildDB(t)
			seedReferencedTable(t, db)

			conn, err := db.Conn(boundedContext(t))
			c.Assert(err, qt.IsNil)
			defer func() { c.Assert(conn.Close(), qt.IsNil) }()

			writer := sqlite.NewSQLiteWriterForConnection(conn, "")
			tx := beginRebuild(t, writer)
			c.Assert(executeAll(t, tx, []string{"PRAGMA legacy_alter_table = on"}), qt.IsNil)
			c.Assert(tt.finish(tx), qt.IsNil)

			var legacy int
			c.Assert(conn.QueryRowContext(boundedContext(t), "PRAGMA legacy_alter_table").Scan(&legacy), qt.IsNil)
			c.Assert(legacy, qt.Equals, 0)
		})
	}
}

// bracketedRebuild is a rebuild of t as the planner writes it, between the
// pragmas that turn foreign keys off and on again.
func bracketedRebuild() []string {
	statements := append([]string{"PRAGMA foreign_keys = off"}, rebuildStatements("")...)
	return append(statements, "PRAGMA foreign_keys = on")
}

// seedCascadingTable is seedReferencedTable with a reference whose rows go
// with the parent's.
func seedCascadingTable(t *testing.T, db *sql.DB) {
	t.Helper()
	execSQL(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT)`)
	execSQL(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, t_id INTEGER REFERENCES t(id) ON DELETE CASCADE)`)
	execSQL(t, db, `INSERT INTO t (id, a) VALUES (1, 'x')`)
	execSQL(t, db, `INSERT INTO c (id, t_id) VALUES (1, 1)`)
}

// TestTransactionHonorsALeadingForeignKeysPragma runs a planned rebuild through
// BeginTransaction, the call an embedder makes. SQLite ignores the pragma
// inside a transaction, so without the transaction begun again the DROP
// deletes the rows of c and the commit succeeds.
func TestTransactionHonorsALeadingForeignKeysPragma(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedCascadingTable(t, db)
	tx, err := sqlite.NewSQLiteWriter(db, "").BeginTransaction(boundedContext(t))
	c.Assert(err, qt.IsNil)
	t.Cleanup(func() { _ = tx.Rollback() })

	c.Assert(executeAll(t, tx, bracketedRebuild()), qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)

	c.Assert(scalar(t, db, `SELECT count(*) FROM c`), qt.Equals, "1")
	c.Assert(scalar(t, db, `SELECT sql FROM sqlite_master WHERE name = 't'`), qt.Contains, "NOT NULL")
	c.Assert(scalar(t, db, `PRAGMA foreign_keys`), qt.Equals, "1")
}

// TestTransactionRefusesALateForeignKeysPragma refuses the pragma where the
// transaction already ran a statement: it can no longer be begun again, and
// going on would run the rebuild with foreign keys on.
func TestTransactionRefusesALateForeignKeysPragma(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedCascadingTable(t, db)
	tx, err := sqlite.NewSQLiteWriter(db, "").BeginTransaction(boundedContext(t))
	c.Assert(err, qt.IsNil)
	t.Cleanup(func() { _ = tx.Rollback() })
	c.Assert(tx.ExecuteSQL(boundedContext(t), `UPDATE t SET a = 'y'`), qt.IsNil)

	err = tx.ExecuteSQL(boundedContext(t), `PRAGMA foreign_keys = off`)

	c.Assert(err, qt.ErrorMatches, `sqlite: PRAGMA foreign_keys = off has no effect inside a transaction, and foreign keys are enforced in this one: .*`)
	c.Assert(tx.Rollback(), qt.IsNil)
	c.Assert(scalar(t, db, `SELECT count(*) FROM c`), qt.Equals, "1")
	c.Assert(scalar(t, db, `SELECT a FROM t`), qt.Equals, "x")
}

// TestTransactionTakesALateForeignKeysPragmaThatChangesNothing lets the pragma
// through where the connection does not enforce foreign keys.
func TestTransactionTakesALateForeignKeysPragmaThatChangesNothing(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	db.SetMaxOpenConns(1)
	seedCascadingTable(t, db)
	execSQL(t, db, `PRAGMA foreign_keys = 0`)
	tx, err := sqlite.NewSQLiteWriter(db, "").BeginTransaction(boundedContext(t))
	c.Assert(err, qt.IsNil)
	t.Cleanup(func() { _ = tx.Rollback() })
	c.Assert(tx.ExecuteSQL(boundedContext(t), `UPDATE t SET a = 'y'`), qt.IsNil)

	c.Assert(executeAll(t, tx, bracketedRebuild()), qt.IsNil)
	c.Assert(tx.Commit(), qt.IsNil)

	c.Assert(scalar(t, db, `SELECT count(*) FROM c`), qt.Equals, "1")
	c.Assert(scalar(t, db, `SELECT a FROM t`), qt.Equals, "y")
	c.Assert(scalar(t, db, `PRAGMA foreign_keys`), qt.Equals, "0")
}

// TestExecuteCleanup_HappyPath drops a parent before its child and keeps the
// rows of the table that is not dropped.
func TestExecuteCleanup_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedCascadingTable(t, db)
	execSQL(t, db, `CREATE TABLE z (id INTEGER PRIMARY KEY, t_id INTEGER REFERENCES t(id))`)
	execSQL(t, db, `INSERT INTO z (id, t_id) VALUES (1, 1)`)

	err := sqlite.NewSQLiteWriter(db, "").ExecuteCleanup(boundedContext(t), []string{`DROP TABLE IF EXISTS "t"`, `DROP TABLE IF EXISTS "z"`})

	c.Assert(err, qt.IsNil)
	c.Assert(scalar(t, db, `SELECT group_concat(name) FROM sqlite_master WHERE type = 'table'`), qt.Equals, "c")
	c.Assert(scalar(t, db, `SELECT count(*) FROM c`), qt.Equals, "1")
	c.Assert(scalar(t, db, `PRAGMA foreign_keys`), qt.Equals, "1")
}

// TestExecuteCleanup_FailurePath leaves the database as it was when a drop
// fails.
func TestExecuteCleanup_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedCascadingTable(t, db)

	err := sqlite.NewSQLiteWriter(db, "").ExecuteCleanup(boundedContext(t), []string{`DROP TABLE "c"`, `DROP TABLE "missing"`})

	c.Assert(err, qt.ErrorMatches, `(?s)sqlite: clean up: .*no such table: missing.*`)
	c.Assert(scalar(t, db, `SELECT count(*) FROM c`), qt.Equals, "1")
	c.Assert(scalar(t, db, `PRAGMA foreign_keys`), qt.Equals, "1")
}

// TestCleanupReferences lists the kept tables that reference a dropped one,
// under SQLite's case rules, and leaves out a dropped child and a table that
// references itself.
func TestCleanupReferences(t *testing.T) {
	c := qt.New(t)
	db := openRebuildDB(t)
	seedCascadingTable(t, db)
	execSQL(t, db, `CREATE TABLE d (id INTEGER PRIMARY KEY, t_id INTEGER REFERENCES T(id), up INTEGER REFERENCES d(id))`)
	execSQL(t, db, `CREATE TABLE free (id INTEGER PRIMARY KEY)`)
	writer := sqlite.NewSQLiteWriter(db, "")

	kept, err := writer.CleanupReferences(boundedContext(t), db, []string{"t", "free"})
	c.Assert(err, qt.IsNil)
	c.Assert(kept, qt.DeepEquals, []dbreset.Dependent{
		{Source: "t", Kind: "table", Name: "c"},
		{Source: "T", Kind: "table", Name: "d"},
	})

	none, err := writer.CleanupReferences(boundedContext(t), db, []string{"t", "c", "d"})
	c.Assert(err, qt.IsNil)
	c.Assert(none, qt.HasLen, 0)
}

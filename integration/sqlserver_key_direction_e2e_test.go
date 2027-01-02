//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// sys.index_columns says which columns of a primary key are descending, and
// SQL Server has no statement that turns one. A schema that agrees with the
// key is synced, and one that does not is refused with the key the database
// holds, rather than reported as synced.
func TestSQLServerPrimaryKeyDirectionE2E(t *testing.T) {
	const ascending = "CREATE TABLE t (id int NOT NULL, b int NOT NULL, CONSTRAINT t_key PRIMARY KEY (id, b));\n"
	const descending = "CREATE TABLE t (id int NOT NULL, b int NOT NULL, CONSTRAINT t_key PRIMARY KEY (id, b DESC));\n"
	t.Run("the key the database holds", func(t *testing.T) {
		c := qt.New(t)
		database, file := sqlServerKeyRenameDatabase(c, []string{descending}, descending)

		applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")
		inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")

		c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
		c.Assert(applied.Stdout, qt.Contains, "Schema is synced")
		c.Assert(inspected.Stdout, qt.Contains, "PRIMARY KEY CLUSTERED ([id], [b] DESC)", historyComment(inspected))
	})
	t.Run("a new name for it", func(t *testing.T) {
		c := qt.New(t)
		database, file := sqlServerKeyRenameDatabase(c, []string{descending},
			"CREATE TABLE t (id int NOT NULL, b int NOT NULL, CONSTRAINT t_pk PRIMARY KEY (id, b DESC));\n")

		applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

		c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
		c.Assert(applied.Stdout, qt.Contains, "EXEC sp_rename")
		conn := connectDevDialect(c, database)
		var key string
		c.Assert(conn.QueryRowContext(c.Context(), `SELECT STRING_AGG(CONCAT(i.name, ' ', c.name, ' ', ic.is_descending_key), ', ') WITHIN GROUP (ORDER BY ic.key_ordinal)
FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id WHERE i.object_id = OBJECT_ID(N'dbo.t')`).Scan(&key), qt.IsNil)
		c.Assert(key, qt.Equals, "t_pk id 0, t_pk b 1")
	})
	for _, test := range []struct{ name, held, declared, want string }{
		{name: "descending in the schema alone", held: ascending, declared: descending, want: "the database holds PRIMARY KEY (id, b),"},
		{name: "descending in the database alone", held: descending, declared: ascending, want: "the database holds PRIMARY KEY (id, b DESC),"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, file := sqlServerKeyRenameDatabase(c, []string{test.held}, test.declared)

			refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

			c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, test.want)
		})
	}
}

// SQL Server keeps the seed and the increment an identity column was created
// with: ALTER COLUMN has no clause for them, and DBCC CHECKIDENT moves the
// counter alone. A schema that states others is refused by name. One that
// states none takes the column as it is.
func TestSQLServerIdentitySeedE2E(t *testing.T) {
	held := []string{
		"CREATE TABLE dbo.t (id int IDENTITY(10,5) PRIMARY KEY, v int)",
		"INSERT INTO dbo.t (v) VALUES (1), (2)",
		"DBCC CHECKIDENT ('dbo.t', RESEED, 500)",
	}
	for _, test := range []struct{ name, identity string }{
		{name: "the ones the column holds", identity: "IDENTITY(10,5)"},
		{name: "none stated", identity: "IDENTITY"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, file := sqlServerKeyRenameDatabase(c, held, "CREATE TABLE t (id int "+test.identity+" PRIMARY KEY, v int);\n")

			applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, "Schema is synced")
		})
	}
	t.Run("others", func(t *testing.T) {
		c := qt.New(t)
		database, file := sqlServerKeyRenameDatabase(c, held, "CREATE TABLE t (id int IDENTITY(1,1) PRIMARY KEY, v int);\n")

		refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

		c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
		c.Assert(refused.Stderr, qt.Contains, "t.id changes START WITH 10 INCREMENT BY 5 -> START WITH 1 INCREMENT BY 1")
	})
}

// A key takes the name a CHECK of its table gives up only once the CHECK is
// gone: sp_rename answers 15335 before that.
func TestSQLServerKeyTakesADroppedCheckNameE2E(t *testing.T) {
	c := qt.New(t)
	database, file := sqlServerKeyRenameDatabase(c,
		[]string{"CREATE TABLE dbo.t (id int NOT NULL, CONSTRAINT x CHECK (id > 0), CONSTRAINT t_key PRIMARY KEY (id))"},
		"CREATE TABLE t (id int NOT NULL, CONSTRAINT x PRIMARY KEY (id));\n")
	args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, args...)
	again := runPtahIn(c, args...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced", historyComment(again))
}

// SQL Server indexes columns alone and answers an expression with Msg 16216,
// so the render refuses the index before any statement runs, and names the
// computed column to index instead.
func TestSQLServerExpressionIndexIsRefusedE2E(t *testing.T) {
	c := qt.New(t)
	const table = "CREATE TABLE t (id int NOT NULL PRIMARY KEY, s varchar(20));\n"
	database, file := sqlServerKeyRenameDatabase(c, []string{table}, table+"CREATE INDEX i ON t (UPPER(s));\n")
	_, serverErr := connectDevDialect(c, database).ExecContext(c.Context(), "CREATE INDEX i ON dbo.t (UPPER(s))")

	refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

	c.Assert(serverErr, qt.IsNotNil)
	c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, `index "i" has the key UPPER(s), and SQL Server indexes columns alone`)
}

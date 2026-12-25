//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/microsoft/go-mssqldb" // registers the sqlserver driver for database/sql

	"ptah.run/internal/dbtarget"
)

// mixedBodySchema declares a trigger and a procedure whose bodies open with
// another statement than a block and go on past the END of one. SQL Server
// stores the whole batch as the body of each.
const mixedBodySchema = "CREATE TABLE dbo.orders (id INT PRIMARY KEY, n INT);\n" +
	"GO\n" +
	"CREATE TRIGGER dbo.orders_touch ON dbo.orders AFTER INSERT AS\n" +
	"IF @@ROWCOUNT = 0\n" +
	"BEGIN\n" +
	"  RETURN;\n" +
	"END\n" +
	"UPDATE dbo.orders SET n = 1 WHERE id IN (SELECT id FROM inserted);\n" +
	"GO\n" +
	"CREATE PROCEDURE dbo.add_order @id INT AS\n" +
	"SET NOCOUNT ON;\n" +
	"IF @id IS NULL\n" +
	"BEGIN\n" +
	"  SET @id = 0;\n" +
	"END\n" +
	"DELETE FROM dbo.orders WHERE id = @id;\n" +
	"INSERT INTO dbo.orders (id, n) VALUES (@id, 0);\n" +
	"GO\n"

// mixedBodyVerb is one command that applies mixedBodySchema, as the arguments
// it takes for a database.
type mixedBodyVerb struct {
	name  string
	apply func(c *qt.C, databaseURL string) []string
}

// TestSQLServerKeepsTheWholeBodyOfARoutineLiveE2E applies mixedBodySchema
// through `schema apply` and through `migrations up`, then calls the
// procedure: the server holds each body whole, so the procedure inserts the
// row and the trigger it fires sets n.
func TestSQLServerKeepsTheWholeBodyOfARoutineLiveE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.SQLServer)
	for _, test := range []mixedBodyVerb{
		{name: "schema apply", apply: schemaApplyMixedBodyArgs},
		{name: "migrations up", apply: migrationsUpMixedBodyArgs},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			databaseURL, db := newSQLServerMigrationDatabase(c, ctx, dbURL, "")

			out, err := runPtahNativeWithError(test.apply(c, databaseURL)...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			_, err = db.ExecContext(ctx, "EXEC dbo.add_order @id = 7")
			c.Assert(err, qt.IsNil)
			var n int
			c.Assert(db.QueryRowContext(ctx, "SELECT n FROM dbo.orders WHERE id = 7").Scan(&n), qt.IsNil)
			c.Assert(n, qt.Equals, 1)
		})
	}
}

// schemaApplyMixedBodyArgs are the arguments that apply mixedBodySchema as a
// schema file.
func schemaApplyMixedBodyArgs(c *qt.C, databaseURL string) []string {
	c.Helper()
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(mixedBodySchema), 0o600), qt.IsNil)
	return []string{"schema", "apply", "--db-url", databaseURL, "--schema-file", schema, "--auto-approve"}
}

// migrationsUpMixedBodyArgs are the arguments that apply mixedBodySchema as a
// migration.
func migrationsUpMixedBodyArgs(c *qt.C, databaseURL string) []string {
	c.Helper()
	return []string{"migrations", "up", "--db-url", databaseURL,
		"--migrations-dir", writeDelimiterMigration(c, mixedBodySchema)}
}

// TestSQLServerKeepsTheBodyOfAnAlteredRoutineLiveE2E alters a procedure in a
// migration: the statements after the first semicolon of its body are stored
// with it and do not run while the migration applies.
func TestSQLServerKeepsTheBodyOfAnAlteredRoutineLiveE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	databaseURL, db := newSQLServerMigrationDatabase(c, ctx, dbtarget.URL(t, dbtarget.SQLServer), "")
	dir := writeDelimiterMigration(c, "CREATE TABLE dbo.kept (id INT);\n"+
		"GO\n"+
		"INSERT INTO dbo.kept VALUES (1);\n"+
		"GO\n"+
		"CREATE PROCEDURE dbo.empty_kept AS SELECT 1;\n"+
		"GO\n"+
		"ALTER PROCEDURE dbo.empty_kept AS\n"+
		"SET NOCOUNT ON;\n"+
		"DELETE FROM dbo.kept;\n"+
		"GO\n")

	out, err := runPtahNativeWithError("migrations", "up", "--db-url", databaseURL, "--migrations-dir", dir)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	var rows int
	c.Assert(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dbo.kept").Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 1)
	_, err = db.ExecContext(ctx, "EXEC dbo.empty_kept")
	c.Assert(err, qt.IsNil)
	c.Assert(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dbo.kept").Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 0)
}

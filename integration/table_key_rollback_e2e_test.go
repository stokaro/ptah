//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// tableKeyRollbackEngines are the engines whose primary key does not keep a
// column NOT NULL apart from the column's own: the forward plan states the
// NOT NULL ahead of the key, and the rollback has to drop the key before it
// relaxes the column. Measured on PostgreSQL 19, ALTER COLUMN a DROP NOT NULL
// under the key answers `column "a" is in a primary key` (42P16). On MySQL
// 26.10 MODIFY COLUMN a int runs under the key and leaves the column NOT NULL,
// and DROP PRIMARY KEY after it keeps it NOT NULL (stokaro/ptah#7136).
var tableKeyRollbackEngines = []struct {
	name string
	// held creates the table the database starts with, on a connection the
	// function opens on a database of its own, and returns the URL ptah
	// connects with and that connection.
	held func(c *qt.C) (string, *sql.DB)
	// nullability lists the columns of t as name and YES or NO.
	nullability string
}{
	{
		name: "postgres",
		held: func(c *qt.C) (string, *sql.DB) {
			url := postgresScratchDevURL(c, "ptah_table_key_down")
			conn, err := sql.Open("pgx", url)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
			_, err = conn.ExecContext(c.Context(), "CREATE TABLE t (a INTEGER, b INTEGER)")
			c.Assert(err, qt.IsNil)
			return url, conn
		},
		nullability: "SELECT column_name || ' ' || is_nullable FROM information_schema.columns " +
			"WHERE table_schema = 'public' AND table_name = 't' ORDER BY column_name",
	},
	{
		name: "mysql",
		held: func(c *qt.C) (string, *sql.DB) {
			scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
			name, url := scratch.builtAs(c, "table_key_down", "CREATE TABLE t (a INT, b INT)")
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
			return url, conn
		},
		nullability: "SELECT CONCAT(column_name, ' ', is_nullable) FROM information_schema.columns " +
			"WHERE table_schema = DATABASE() AND table_name = 't' ORDER BY column_name",
	},
}

// TestTableKeyRollbackE2E_DownDropsTheKeyFirst generates a migration that adds
// a table-level key over two nullable columns, runs it up and down, and reads
// the columns' nullability back after each: NOT NULL under the key, and
// nullable again once the down migration has dropped the key.
func TestTableKeyRollbackE2E_DownDropsTheKeyFirst(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)

	for _, engine := range tableKeyRollbackEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			dbURL, conn := engine.held(c)
			work := c.TempDir()
			dir := filepath.Join(work, "migrations")
			c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
			schemaPath := filepath.Join(work, "schema.sql")
			c.Assert(os.WriteFile(schemaPath,
				[]byte("CREATE TABLE t (a INTEGER, b INTEGER, CONSTRAINT t_pk PRIMARY KEY (a, b));\n"), 0o600), qt.IsNil)

			generated, stderr, err := runCLIProcess(ctx, work, binary, "migrations", "generate",
				"--db-url", dbURL, "--schema-file", schemaPath, "--migrations-dir", dir, "--name", "keys")
			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated, stderr))
			up, stderr, err := runCLIProcess(ctx, work, binary, "migrations", "up",
				"--db-url", dbURL, "--migrations-dir", dir, "--allow-destructive")
			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", up, stderr))
			c.Assert(sqlNames(c, conn, engine.nullability), qt.DeepEquals, []string{"a NO", "b NO"})

			down, stderr, err := runCLIProcess(ctx, work, binary, "migrations", "down",
				"--db-url", dbURL, "--migrations-dir", dir, "--target", "0", "--confirm")

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", down, stderr))
			c.Assert(sqlNames(c, conn, engine.nullability), qt.DeepEquals, []string{"a YES", "b YES"})
		})
	}
}

// sqlNames runs query on conn and returns the one text column of each row.
func sqlNames(c *qt.C, conn *sql.DB, query string) []string {
	c.Helper()
	rows, err := conn.QueryContext(c.Context(), query)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	names := make([]string, 0)
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}

//go:build integration

package strictlint_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/go-sql-driver/mysql" // registers the mysql driver for database/sql
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// blockRow is a second migration whose words do not show what it runs, and what
// the pinned community binary v1.4.0 prints for it: its diagnostics, one a line,
// and its exit code. ptah-compat prints the same in strict CE mode.
type blockRow struct {
	name, sql string
	exit      int
	want      string
}

const (
	droppedUsers  = "DS102: Dropping table \"users\"\n"
	droppedOrders = "DS102: Dropping table \"orders\"\n"
	droppedColumn = "DS103: Dropping non-virtual column \"old\"\n"
	setNotNull    = "MF104: Modifying nullable column \"email\" to non-nullable might fail in case it contains NULL values\n"
	addedUnique   = "MF101: Adding a unique index \"u\" on table \"users\" might fail in case column \"email\" contains duplicate entries\n"

	// diagnosticLines prints each diagnostic of a report on a line of its own.
	diagnosticLines = "{{ range .Files }}{{ range .Reports }}{{ range .Diagnostics }}{{ .Code }}: {{ .Text }}\n{{ end }}{{ end }}{{ end }}"
)

// lintStrict lints a directory whose first migration is first and whose second
// one is second on the dev database devURL, as the community binary does, and
// checks what it says of the second.
func lintStrict(c *qt.C, devURL, first string, row blockRow) {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "1.sql"), []byte(first), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "2.sql"), []byte(row.sql+"\n"), 0o600), qt.IsNil)
	var environment []string
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "PTAH_") {
			environment = append(environment, entry)
		}
	}
	environment = append(environment, "PTAH_ATLAS_STRICT_COMPAT=1", "PTAH_DEV_SERVER_DISPOSABLE=1", "PTAH_TRUST_REPLAY_SQL=1")

	result := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir(), Env: environment},
		"migrate", "lint", "--dir", "file://"+filepath.ToSlash(dir), "--dev-url", devURL, "--latest", "1", "--format", diagnosticLines)

	c.Check(result.Stdout, qt.Equals, row.want, qt.Commentf("stderr:\n%s", result.Stderr))
	c.Check(result.ExitCode, qt.Equals, row.exit)
}

// devDatabase creates a database for one row and returns its URL, so that what a
// failed run leaves behind reaches no other row. The account of engine may
// create one.
func devDatabase(c *qt.C, engine dbtarget.Engine, driver string) string {
	c.Helper()
	admin, err := sql.Open(driver, dbtarget.DriverDSN(c, engine))
	c.Assert(err, qt.IsNil)
	name := fmt.Sprintf("ptah_strict_blocks_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(c.Context(), "CREATE DATABASE "+name)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		// The test's context is canceled before its cleanups run.
		_, dropErr := admin.ExecContext(context.Background(), "DROP DATABASE "+name)
		c.Check(dropErr, qt.IsNil)
		c.Check(admin.Close(), qt.IsNil)
	})
	// The address may name its host as tcp(host:port), which url.Parse refuses.
	address, query, hasQuery := strings.Cut(dbtarget.URL(c, engine), "?")
	devURL := address[:strings.LastIndex(address, "/")+1] + name
	if hasQuery {
		devURL += "?" + query
	}
	return devURL
}

// TestStrictLint_JudgesABlockByItsChange_PostgreSQL lints statements that run
// others. The community binary compares the dev database before each of them with
// the one after it: a drop that a condition kept from running, or of an object
// that the block made itself, is no diagnostic, and a drop in a text that the
// block built names the object that is gone.
func TestStrictLint_JudgesABlockByItsChange_PostgreSQL(t *testing.T) {
	const (
		first = "CREATE TABLE users (id int NOT NULL, email text, old text, CONSTRAINT c CHECK (id > 0));\nCREATE TABLE orders (id int);\n" +
			"CREATE VIEW v AS SELECT 1 AS a;\nCREATE SCHEMA s;\nCREATE TABLE s.t (id int);\n"
		guard = "IF EXISTS (SELECT 1 FROM pg_tables WHERE tablename = 'legacy') THEN "
	)
	for _, row := range []blockRow{
		{name: "a guarded drop of an absent table", sql: "DO $$ BEGIN " + guard + "DROP TABLE legacy; END IF; END $$;"},
		{name: "a drop of an absent table", sql: "DO $$ BEGIN DROP TABLE IF EXISTS legacy; END $$;"},
		{name: "a guard around a held column", sql: "DO $$ BEGIN " + guard + "ALTER TABLE users DROP COLUMN old; END IF; END $$;"},
		{name: "a drop that does not run", sql: "DO $$ BEGIN IF false THEN DROP TABLE users; END IF; END $$;"},
		{name: "a temporary table", sql: "DO $$ BEGIN CREATE TEMP TABLE tmpx (a int); DROP TABLE tmpx; END $$;"},
		{name: "a constraint that comes back", sql: "DO $$ BEGIN ALTER TABLE users DROP CONSTRAINT IF EXISTS c; " +
			"ALTER TABLE users ADD CONSTRAINT c CHECK (id > 1); END $$;"},
		{name: "a table that the file made", sql: "CREATE TABLE t (a int);\nDO $$ BEGIN DROP TABLE t; END $$;"},
		{name: "a view", sql: "DO $$ BEGIN DROP VIEW v; END $$;"},
		{name: "a drop under a directive", sql: "-- atlas:nolint destructive\nDO $$ BEGIN DROP TABLE users; END $$;"},

		{name: "a drop", sql: "DO $$ BEGIN DROP TABLE users; END $$;", exit: 1, want: droppedUsers},
		{name: "a drop of two tables", sql: "DO $$ BEGIN DROP TABLE users; DROP TABLE orders; END $$;", exit: 1, want: droppedOrders + droppedUsers},
		{name: "a table of another schema", sql: "DO $$ BEGIN DROP TABLE s.t; END $$;", exit: 1, want: "DS102: Dropping table \"t\"\n"},
		{name: "a dropped column", sql: "DO $$ BEGIN ALTER TABLE users DROP COLUMN old; END $$;", exit: 1, want: droppedColumn},
		{name: "a renamed column", sql: "DO $$ BEGIN ALTER TABLE users RENAME COLUMN old TO older; END $$;", exit: 1, want: droppedColumn},
		{name: "a renamed table", sql: "DO $$ BEGIN ALTER TABLE users RENAME TO people; END $$;", exit: 1, want: droppedUsers},
		{name: "a name that format quotes", sql: "DO $$ BEGIN EXECUTE format('DROP TABLE %I', 'users'); END $$;", exit: 1, want: droppedUsers},
		{name: "a name in a variable", sql: "DO $$ DECLARE n text := 'users'; BEGIN EXECUTE 'DROP TABLE ' || n; END $$;", exit: 1, want: droppedUsers},
		{name: "a text that is computed", sql: "DO $$ BEGIN EXECUTE reverse('sresu ELBAT PORD'); END $$;", exit: 1, want: droppedUsers},
		{name: "a table made again with fewer columns", sql: "DO $$ BEGIN DROP TABLE users; CREATE TABLE users (id int, email text); END $$;", exit: 1, want: droppedColumn},
		{name: "a table made again by the next statement", sql: "DO $$ BEGIN DROP TABLE users; END $$;\nCREATE TABLE users (id int);", exit: 1, want: droppedUsers},
		{name: "a function", sql: "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql AS $$ BEGIN DROP TABLE users; END $$;\nSELECT f();", exit: 1, want: droppedUsers},
		{name: "a procedure", sql: "CREATE PROCEDURE p() LANGUAGE plpgsql AS $$ BEGIN DROP TABLE users; END $$;\nCALL p();", exit: 1, want: droppedUsers},

		{name: "a column made NOT NULL", sql: "DO $$ BEGIN ALTER TABLE users ALTER COLUMN email SET NOT NULL; END $$;", want: setNotNull},
		{name: "a unique index", sql: "DO $$ BEGIN CREATE UNIQUE INDEX u ON users (email); END $$;", want: addedUnique},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			lintStrict(c, devDatabase(c, dbtarget.PostgreSQL, "pgx"), first, row)
		})
	}
}

// TestStrictLint_JudgesAPreparedTextByItsChange_MySQL is
// [TestStrictLint_JudgesABlockByItsChange_PostgreSQL] for MySQL, where a
// prepared statement is the form that runs a text the file built. The change is
// the EXECUTE's, so a text that is prepared and never run is no diagnostic.
func TestStrictLint_JudgesAPreparedTextByItsChange_MySQL(t *testing.T) {
	const first = "CREATE TABLE users (id int NOT NULL, email varchar(20), old text);\n"
	for _, row := range []blockRow{
		{name: "a guarded text", sql: "SET @s = IF((SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'legacy') > 0, 'DROP TABLE legacy', 'SELECT 1');\n" +
			"PREPARE x FROM @s;\nEXECUTE x;"},
		{name: "a text that is not run", sql: "PREPARE x FROM 'DROP TABLE users';"},
		{name: "a literal text", sql: "PREPARE x FROM 'DROP TABLE users';\nEXECUTE x;", exit: 1, want: droppedUsers},
		{name: "a text in a variable", sql: "SET @s = 'ALTER TABLE users DROP COLUMN old';\nPREPARE x FROM @s;\nEXECUTE x;", exit: 1, want: droppedColumn},
		{name: "a unique index", sql: "PREPARE x FROM 'CREATE UNIQUE INDEX u ON users (email)';\nEXECUTE x;", want: addedUnique},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			lintStrict(c, devDatabase(c, dbtarget.MySQLAdmin, "mysql"), first, row)
		})
	}
}

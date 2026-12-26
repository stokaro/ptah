//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A SQL file declares a database by placing an object in it, with no CREATE
// DATABASE. These tests compare such a file with a whole MySQL or MariaDB
// server where one database holds a table, and the others hold a view, a
// function or a procedure alone. The other whole-server tests declare every
// database with a schema block or a table, so a database counted by its tables
// passes them all.

// objectDatabasesFixture is one database per kind of object on one server, and
// the file that declares the objects and no database.
type objectDatabasesFixture struct {
	scratch   mysqlScratch
	url       string
	databases []string
	objectSQL []string
	file      string
}

// objectDatabaseKinds is the statement that places one object of each kind,
// for a database in place of %s.
var objectDatabaseKinds = []struct {
	kind, statement string
}{
	{kind: "table", statement: "CREATE TABLE %s.t (id INT NOT NULL PRIMARY KEY);\n"},
	{kind: "view", statement: "CREATE VIEW %s.v AS SELECT 1 AS x;\n"},
	{kind: "function", statement: "CREATE FUNCTION %s.f() RETURNS INT DETERMINISTIC RETURN 1;\n"},
	{kind: "procedure", statement: "CREATE PROCEDURE %s.p() SELECT 1;\n"},
}

// newObjectDatabasesFixture names a database per kind of object and writes the
// file. The server holds none of the databases.
func newObjectDatabasesFixture(c *qt.C, engine dbtarget.Engine) objectDatabasesFixture {
	c.Helper()
	scratch, serverURL := wholeServerScratch(c, engine, 0)
	fixture := objectDatabasesFixture{scratch: scratch, url: serverURL}
	suffix := time.Now().UnixNano()
	for _, object := range objectDatabaseKinds {
		database := fmt.Sprintf("ptah_only_%s_%d", object.kind, suffix)
		c.Cleanup(func() { dropMySQLDatabase(c, context.Background(), scratch.admin, database) })
		fixture.databases = append(fixture.databases, database)
		fixture.objectSQL = append(fixture.objectSQL, fmt.Sprintf(object.statement, database))
	}
	slices.Sort(fixture.databases)
	fixture.file = filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(fixture.file, []byte(strings.Join(fixture.objectSQL, "")), 0o600), qt.IsNil)
	return fixture
}

// builtObjectDatabasesFixture is [newObjectDatabasesFixture] on a server that
// holds the databases, each with its object.
func builtObjectDatabasesFixture(c *qt.C, engine dbtarget.Engine) objectDatabasesFixture {
	c.Helper()
	fixture := newObjectDatabasesFixture(c, engine)
	for _, database := range fixture.databases {
		createMySQLDatabase(c, c.Context(), fixture.scratch.admin, database)
	}
	for _, statement := range fixture.objectSQL {
		_, err := fixture.scratch.admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return fixture
}

// objects is every object the databases hold, as "kind name", in name order.
func (f objectDatabasesFixture) objects(c *qt.C) []string {
	c.Helper()
	var objects []string
	for _, database := range f.databases {
		var object string
		c.Assert(f.scratch.admin.QueryRowContext(c.Context(), `
			SELECT COALESCE((SELECT GROUP_CONCAT(CONCAT(TABLE_TYPE, ' ', TABLE_NAME)) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?),
				(SELECT GROUP_CONCAT(CONCAT(ROUTINE_TYPE, ' ', ROUTINE_NAME)) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ?), 'nothing')`,
			database, database).Scan(&object), qt.IsNil)
		objects = append(objects, object)
	}
	return objects
}

// objectDatabasesHeld is what [objectDatabasesFixture.objects] answers for the
// file, in the order of the database names.
var objectDatabasesHeld = []string{"FUNCTION f", "PROCEDURE p", "BASE TABLE t", "VIEW v"}

// includes is an --include for everything in each database.
func (f objectDatabasesFixture) includes() []string {
	var flags []string
	for _, database := range f.databases {
		flags = append(flags, "--include", database+".*")
	}
	return flags
}

// TestWholeServerKeepsTheDatabaseOfEveryObjectE2E applies the file to the
// server that holds just what it declares, and compares the two: nothing
// changes, and every database and object is still there.
func TestWholeServerKeepsTheDatabaseOfEveryObjectE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := builtObjectDatabasesFixture(c, engine.admin)
			schemas := strings.Join(fixture.databases, ",")

			applied := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", fixture.file,
				"--schemas", schemas, "--auto-approve")
			included := runPtahIn(c, append([]string{"schema", "apply", "--db-url", fixture.url, "--schema-file", fixture.file,
				"--auto-approve"}, fixture.includes()...)...)
			drifted := runPtahIn(c, "schema", "drift", "--db-url", fixture.url, "--schema-file", fixture.file, "--schemas", schemas)
			compared := runPtahIn(c, "schema", "compare", "--db-url", fixture.url, "--schema-file", fixture.file, "--schemas", schemas, "--exit-code")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(included.ExitCode, qt.Equals, 0, historyComment(included))
			c.Assert(included.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(drifted.ExitCode, qt.Equals, 0, historyComment(drifted))
			c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
			c.Assert(heldDatabases(c, fixture.scratch, fixture.databases...), qt.DeepEquals, fixture.databases)
			c.Assert(fixture.objects(c), qt.DeepEquals, objectDatabasesHeld)
		})
	}
}

// TestCompatWholeServerKeepsTheDatabaseOfEveryObjectE2E is the same file
// through the compatibility binary, which reads it back from a dev server: as
// the target of an apply, and as the desired side of a diff.
func TestCompatWholeServerKeepsTheDatabaseOfEveryObjectE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := builtObjectDatabasesFixture(c, engine.admin)
			options := clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")}
			dev := dbtarget.URL(c, engine.dev)

			diffed := clirun.Run(c, clirun.Compat, options, append([]string{"schema", "diff", "--from", fixture.url,
				"--to", "file://" + fixture.file, "--dev-url", dev}, schemaFlags(fixture.databases)...)...)
			applied := clirun.Run(c, clirun.Compat, options, append([]string{"schema", "apply", "--url", fixture.url,
				"--to", "file://" + fixture.file, "--dev-url", dev, "--auto-approve"}, schemaFlags(fixture.databases)...)...)

			c.Assert(diffed.ExitCode, qt.Equals, 0, historyComment(diffed))
			c.Assert(diffed.Stdout, qt.Contains, "No changes found in the visible scope.")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made")
			c.Assert(fixture.objects(c), qt.DeepEquals, objectDatabasesHeld)
		})
	}
}

// TestWholeServerCreatesTheDatabaseOfEveryObjectE2E applies the file to a
// server that holds none of its databases. Without the database, the server
// refuses the object with Error 1049.
func TestWholeServerCreatesTheDatabaseOfEveryObjectE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newObjectDatabasesFixture(c, engine.admin)

			applied := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", fixture.file,
				"--schemas", strings.Join(fixture.databases, ","), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(heldDatabases(c, fixture.scratch, fixture.databases...), qt.DeepEquals, fixture.databases)
			c.Assert(fixture.objects(c), qt.DeepEquals, objectDatabasesHeld)
		})
	}
}

// TestWholeServerRefusesAnObjectWithoutADatabaseE2E applies a file that leaves
// the database out of one name, and compares the server with it. --schemas
// selects the object's database, so a selection made before the refusal drops
// the object from the file, and the plan then drops it from the server.
func TestWholeServerRefusesAnObjectWithoutADatabaseE2E(t *testing.T) {
	files := []struct {
		name, statement, wantErr string
	}{
		{name: "table", statement: "CREATE TABLE t (id INT NOT NULL PRIMARY KEY);\n", wantErr: `the desired table "t" names no database`},
		{name: "view", statement: "CREATE VIEW v AS SELECT 1 AS x;\n", wantErr: `the desired view "v" names no database`},
		{name: "function", statement: "CREATE FUNCTION f() RETURNS INT DETERMINISTIC RETURN 1;\n", wantErr: `the desired function "f" names no database`},
		{name: "procedure", statement: "CREATE PROCEDURE p() SELECT 1;\n", wantErr: `the desired procedure "p" names no database`},
	}
	for _, engine := range mysqlServerEngines {
		for _, file := range files {
			t.Run(engine.name+"/"+file.name, func(t *testing.T) {
				c := qt.New(t)
				fixture := builtObjectDatabasesFixture(c, engine.admin)
				c.Assert(os.WriteFile(fixture.file, []byte(file.statement), 0o600), qt.IsNil)

				applied := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", fixture.file,
					"--schemas", strings.Join(fixture.databases, ","), "--auto-approve")

				compared := runPtahIn(c, "schema", "diff", "--from", fixture.url, "--to", "file://"+filepath.ToSlash(fixture.file),
					"--schemas", strings.Join(fixture.databases, ","))

				c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, historyComment(applied))
				c.Assert(applied.Stderr, qt.Contains, file.wantErr)
				c.Assert(fixture.objects(c), qt.DeepEquals, objectDatabasesHeld)
				c.Assert(compared.ExitCode, qt.Not(qt.Equals), 0, historyComment(compared))
				c.Assert(compared.Stdout, qt.Equals, "")
				c.Assert(compared.Stderr, qt.Contains, file.wantErr)
			})
		}
	}
}

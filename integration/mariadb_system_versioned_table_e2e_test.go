//go:build integration

package integration_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// systemVersionedRefusal is the refusal a read of a database holding the
// system-versioned table sv gives, after the database name.
const systemVersionedRefusal = `.sv" is system-versioned (WITH SYSTEM VERSIONING), which Ptah does not model; ` +
	"leave it out of the run with --exclude 'sv'"

// systemVersionedDatabase holds the system-versioned table sv, whose one row
// was updated once so its history holds two versions, beside the ordinary
// table plain.
const systemVersionedDatabase = "CREATE TABLE sv (id int PRIMARY KEY, n int) WITH SYSTEM VERSIONING;\n" +
	"INSERT INTO sv VALUES (1, 1);\nUPDATE sv SET n = 2;\n" +
	"CREATE TABLE plain (id int PRIMARY KEY);\n"

// systemVersionedDeclaration declares plain and a new table extra, and says
// nothing of sv.
const systemVersionedDeclaration = "CREATE TABLE plain (id int PRIMARY KEY);\nCREATE TABLE extra (id int PRIMARY KEY);\n"

// versionedState reads back what database holds: its tables with their
// types, and how many versions of sv's rows its history keeps.
func (s mysqlScratch) versionedState(c *qt.C, database string) (tables string, versions int) {
	c.Helper()
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT GROUP_CONCAT(CONCAT(TABLE_NAME, ':', TABLE_TYPE) ORDER BY TABLE_NAME SEPARATOR ' ') "+
			"FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?", database,
	).Scan(&tables), qt.IsNil)
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT COUNT(*) FROM `"+database+"`.sv FOR SYSTEM_TIME ALL",
	).Scan(&versions), qt.IsNil)
	return tables, versions
}

// TestReadingAMariaDBSystemVersionedTable_FailurePath reads a MariaDB
// database holding a system-versioned table, which Ptah does not model. Each
// read refuses the table by name and attribute, rather than failing on a key
// the read kept for a table it had not listed, and the database stays as it
// was.
func TestReadingAMariaDBSystemVersionedTable_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		target clirun.Target
		args   []string
	}{
		{name: "db read", target: clirun.Ptah, args: []string{"db", "read", "--db-url", "{url}"}},
		{name: "schema plan", target: clirun.Ptah, args: []string{"schema", "plan", "--db-url", "{url}", "--schema-file", "{file}", "--dry-run"}},
		{name: "schema apply", target: clirun.Ptah, args: []string{"schema", "apply", "--db-url", "{url}", "--schema-file", "{file}", "--auto-approve"}},
		{name: "compat schema inspect", target: clirun.Compat, args: []string{"schema", "inspect", "-u", "{url}"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
			name, database := scratch.builtAs(c, "sv", systemVersionedDatabase)
			file := writeDeclaredSchemaFile(c, "schema.sql", systemVersionedDeclaration)

			places := strings.NewReplacer("{url}", database, "{file}", file)
			args := make([]string, 0, len(test.args))
			for _, arg := range test.args {
				args = append(args, places.Replace(arg))
			}

			got := clirun.Run(c, test.target, clirun.Options{Dir: c.TempDir()}, args...)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Contains, `table "`+name+systemVersionedRefusal, historyComment(got))
			c.Assert(got.Stderr, qt.Not(qt.Contains), "feature facets", historyComment(got))
			tables, versions := scratch.versionedState(c, name)
			c.Assert(tables, qt.Equals, "plain:BASE TABLE sv:SYSTEM VERSIONED")
			c.Assert(versions, qt.Equals, 2)
		})
	}
}

// TestReadingAMariaDBSystemVersionedTable_HappyPath leaves the
// system-versioned table out with --exclude. The rest of the database reads,
// an apply creates the declared table, and sv stays system-versioned with its
// history; the plan that follows is empty.
func TestReadingAMariaDBSystemVersionedTable_HappyPath(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
	name, database := scratch.builtAs(c, "sv", systemVersionedDatabase)
	file := writeDeclaredSchemaFile(c, "schema.sql", systemVersionedDeclaration)

	inspected := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "schema", "inspect", "-u", database, "--exclude", "sv")
	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--exclude", "sv", "--auto-approve")
	planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--exclude", "sv", "--dry-run")

	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, `table "plain"`, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), `table "sv"`, historyComment(inspected))
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
	tables, versions := scratch.versionedState(c, name)
	c.Assert(tables, qt.Equals, "extra:BASE TABLE plain:BASE TABLE ptah_schema_apply_log:BASE TABLE sv:SYSTEM VERSIONED")
	c.Assert(versions, qt.Equals, 2)
}

// TestCleaningAMariaDBSystemVersionedTable_FailurePath refuses a cleanup of a
// database that holds the table. The list of what a cleanup drops has no place for
// it, and dropped without a word, it takes its history along.
func TestCleaningAMariaDBSystemVersionedTable_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		target clirun.Target
		args   []string
	}{
		{name: "db drop-all", target: clirun.Ptah, args: []string{"db", "drop-all", "--db-url", "{url}", "--auto-approve"}},
		{name: "compat schema clean", target: clirun.Compat, args: []string{"schema", "clean", "-u", "{url}", "--auto-approve"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
			name, database := scratch.builtAs(c, "sv", systemVersionedDatabase)
			args := slices.Clone(test.args)
			args[3] = database

			got := clirun.Run(c, test.target, clirun.Options{Dir: c.TempDir()}, args...)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Contains, `.sv" is system-versioned (WITH SYSTEM VERSIONING), which Ptah does not model`)
			c.Assert(got.Stderr, qt.Not(qt.Contains), "--exclude")
			tables, versions := scratch.versionedState(c, name)
			c.Assert(tables, qt.Equals, "plain:BASE TABLE sv:SYSTEM VERSIONED")
			c.Assert(versions, qt.Equals, 2)
		})
	}
}

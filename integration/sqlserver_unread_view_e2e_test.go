//go:build integration

package integration_test

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/schemalineage"
)

// sqlServerEncryptedViewSetup is a table and a view created WITH ENCRYPTION
// over it, whose definition SQL Server answers to no connection.
var sqlServerEncryptedViewSetup = []string{
	"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL)",
	"CREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, n FROM dbo.t",
}

// TestSchemaApplySQLServerBesideAnEncryptedView_FailurePath widens dbo.t.n
// in a database that also holds an encrypted view. The comparison cannot tell
// whether the view matches the desired schema, so the run is refused before
// any statement, names the view, and n keeps its 20 bytes.
func TestSchemaApplySQLServerBesideAnEncryptedView_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL);\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, "the read holds no definition of view dbo.ve: it is created WITH ENCRYPTION, and the server "+
		"answers no definition of it. A comparison cannot tell whether the view matches the desired schema, and a schema, checkpoint "+
		"or model made from the read would leave it out, so the command refuses the read; exclude it from the run where the command "+
		"takes a selection")
	c.Assert(sqlServerNVarcharLength(c, database), qt.Equals, 20)
}

// TestSchemaApplySQLServerBesideAnExcludedEncryptedView_HappyPath is the same
// change with the view left out of the run, by name and by pattern. The run
// is then not about the view, and the column is widened to 40 bytes. Refused in the
// reader, the view failed the run before any exclusion applied.
func TestSchemaApplySQLServerBesideAnExcludedEncryptedView_HappyPath(t *testing.T) {
	for _, exclude := range []string{"dbo.ve", "*.ve"} {
		t.Run(exclude, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)
			document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL);\n")

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document,
				"--exclude", exclude, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(sqlServerNVarcharLength(c, database), qt.Equals, 40)
		})
	}
}

// TestCompatSchemaInspectSQLServerBesideAnEncryptedView_HappyPath inspects a
// database holding an encrypted view. Inspection only reports, so it goes on:
// the document carries no statement for the view, which would describe an
// empty one, and a note names it, unless an exclusion leaves it out of the run.
func TestCompatSchemaInspectSQLServerBesideAnEncryptedView_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		args  []string
		noted bool
	}{
		{name: "the whole database", noted: true},
		{name: "the view left out", args: []string{"--exclude", "dbo.ve"}, noted: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)

			inspected := clirun.Run(c, clirun.Compat, clirun.Options{},
				append([]string{"schema", "inspect", "--url", database, "--format", "{{ sql . }}"}, test.args...)...)

			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inspected.Stdout, inspected.Stderr))
			c.Assert(inspected.Stdout, qt.Contains, "CREATE TABLE")
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), "VIEW")
			c.Assert(strings.Contains(inspected.Stderr, "dbo.ve: it is created WITH ENCRYPTION"), qt.Equals, test.noted)
		})
	}
}

// TestDropAllSQLServerBesideAnEncryptedView_HappyPath drops the tables of a
// database holding an encrypted view. A drop needs no view definition, so it
// goes on, and the table is gone. Refused in the reader, the view failed the
// drop before it read anything else.
func TestDropAllSQLServerBesideAnEncryptedView_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)

	dropped := runPtahIn(c, "db", "drop-all", "--db-url", database, "--auto-approve")

	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(readCaseOnlyFact(c, database, "SELECT CONVERT(nvarchar(10), COUNT(*)) FROM sys.tables WHERE name = N't'"), qt.Equals, "0")
}

// TestDBReadSQLServerRefusesAFunctionItCannotRead_FailurePath reads a
// database as a principal that may execute a function and holds no VIEW
// DEFINITION on it. sys.sql_modules answers no definition, and the read names
// the permission it needs rather than reporting the function as encrypted.
func TestDBReadSQLServerRefusesAFunctionItCannotRead_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE FUNCTION dbo.f() RETURNS int AS BEGIN RETURN 1; END")
	reader := sqlServerLogin(c, database, "", "GRANT EXECUTE ON dbo.f TO [%[1]s]")

	read := runPtahIn(c, "db", "read", "--db-url", reader)

	c.Assert(read.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", read.Stdout, read.Stderr))
	c.Assert(read.Stderr, qt.Contains, "sqlserver function dbo.f: the connection lacks VIEW DEFINITION on it, so the server "+
		"answers no definition of it; grant VIEW DEFINITION on it to read the schema")
	c.Assert(read.Stderr, qt.Not(qt.Contains), "ENCRYPTION")
}

// sqlServerPlainViewSetup is the table of sqlServerEncryptedViewSetup with ve
// as a view whose definition every connection reads.
var sqlServerPlainViewSetup = []string{
	"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL)",
	"CREATE VIEW dbo.ve AS SELECT id, n FROM dbo.t",
}

// sqlServerViewCount answers how many views named name the database holds.
func sqlServerViewCount(c *qt.C, database, name string) string {
	c.Helper()
	return readCaseOnlyFact(c, database, "SELECT CONVERT(nvarchar(10), COUNT(*)) FROM sys.views WHERE name = N'"+name+"'")
}

// sqlServerEncryptedViewHistory writes a migration directory whose one file
// creates dbo.t and the encrypted view over it, hashed, and answers its path.
func sqlServerEncryptedViewHistory(c *qt.C) string {
	c.Helper()
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_init.sql"), []byte(
		"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL);\nGO\n"+
			"CREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, n FROM dbo.t;\nGO\n"), 0o600), qt.IsNil)
	hashed := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "hash", "--dir", "file://"+filepath.ToSlash(dir))
	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hashed.Stdout, hashed.Stderr))
	return dir
}

// unreadViewSides are the databases and directories one run of
// TestSQLServerEncryptedViewOnTheSideToReach_FailurePath is given: the
// database it changes, holding ve as a plain view; the database holding the
// encrypted ve; an empty dev database; an empty directory for a migration;
// and a history that creates the encrypted ve.
type unreadViewSides struct {
	current, desired, dev, out, history string
}

// TestSQLServerEncryptedViewOnTheSideToReach_FailurePath takes a database
// holding ve as a plain view to one holding it WITH ENCRYPTION, or to a
// history that creates it so, by every command that reads the side to reach
// from a server. That read holds no definition of ve, and the schema made from
// it would leave ve out, so the plan would drop the view: each command refuses
// before it plans, names the view, writes no migration, and the database
// keeps ve. Converted without the refusal, the read plans DROP VIEW [ve]
// and exits 0.
func TestSQLServerEncryptedViewOnTheSideToReach_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		target clirun.Target
		args   func(sides unreadViewSides) []string
		exit   int
	}{
		{name: "compat schema apply to a database", target: clirun.Compat, exit: 1, args: func(sides unreadViewSides) []string {
			return []string{"schema", "apply", "--url", sides.current, "--to", sides.desired, "--dev-url", sides.dev, "--auto-approve"}
		}},
		{name: "compat schema apply to a history", target: clirun.Compat, exit: 1, args: func(sides unreadViewSides) []string {
			return []string{"schema", "apply", "--url", sides.current, "--to", "file://" + filepath.ToSlash(sides.history),
				"--dev-url", sides.dev, "--auto-approve"}
		}},
		{name: "compat schema diff", target: clirun.Compat, exit: 1, args: func(sides unreadViewSides) []string {
			return []string{"schema", "diff", "--from", sides.current, "--to", sides.desired, "--dev-url", sides.dev}
		}},
		{name: "compat migrate diff", target: clirun.Compat, exit: 1, args: func(sides unreadViewSides) []string {
			return []string{"migrate", "diff", "next", "--dir", "file://" + filepath.ToSlash(sides.out), "--to", sides.desired,
				"--dev-url", sides.dev}
		}},
		{name: "schema apply", target: clirun.Ptah, exit: 2, args: func(sides unreadViewSides) []string {
			return []string{"schema", "apply", "--db-url", sides.current, "--to", sides.desired, "--auto-approve"}
		}},
		{name: "schema diff", target: clirun.Ptah, exit: 2, args: func(sides unreadViewSides) []string {
			return []string{"schema", "diff", "--from", sides.current, "--to", sides.desired}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sides := unreadViewSides{
				current: sqlServerTableOf(c, sqlServerPlainViewSetup...),
				desired: sqlServerTableOf(c, sqlServerEncryptedViewSetup...),
				dev:     sqlServerTableOf(c),
				out:     c.TempDir(),
				history: sqlServerEncryptedViewHistory(c),
			}

			run := clirun.Run(c, test.target, clirun.Options{}, test.args(sides)...)

			c.Assert(run.ExitCode, qt.Equals, test.exit, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, "the read holds no definition of view dbo.ve: it is created WITH ENCRYPTION")
			c.Assert(sqlServerViewCount(c, sides.current, "ve"), qt.Equals, "1")
			written, err := os.ReadDir(sides.out)
			c.Assert(err, qt.IsNil)
			c.Assert(written, qt.HasLen, 0)
		})
	}
}

// TestSQLServerExcludedEncryptedViewOnTheSideToReach_HappyPath is the control:
// the same runs with ve left out of the selection. The run is then not about
// the view, the two databases agree on everything else, and nothing is
// planned.
func TestSQLServerExcludedEncryptedViewOnTheSideToReach_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		target clirun.Target
		args   func(sides unreadViewSides) []string
		synced string
	}{
		{name: "compat schema apply", target: clirun.Compat, synced: "Schema is synced, no changes to be made",
			args: func(sides unreadViewSides) []string {
				return []string{"schema", "apply", "--url", sides.current, "--to", sides.desired, "--dev-url", sides.dev,
					"--exclude", "dbo.ve", "--auto-approve"}
			}},
		{name: "schema diff", target: clirun.Ptah, synced: "Schemas are synced, no changes to be made.",
			args: func(sides unreadViewSides) []string {
				return []string{"schema", "diff", "--from", sides.current, "--to", sides.desired, "--exclude", "*[type=view]"}
			}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sides := unreadViewSides{
				current: sqlServerTableOf(c, sqlServerPlainViewSetup...),
				desired: sqlServerTableOf(c, sqlServerEncryptedViewSetup...),
				dev:     sqlServerTableOf(c),
			}

			run := clirun.Run(c, test.target, clirun.Options{}, test.args(sides)...)

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stdout+run.Stderr, qt.Contains, test.synced)
			c.Assert(sqlServerViewCount(c, sides.current, "ve"), qt.Equals, "1")
		})
	}
}

// TestCompatSchemaApplySQLServerExcludedEncryptedViewOnTheCurrentSide_HappyPath
// widens dbo.t.n in a database that holds the encrypted ve, with ve left out
// of the run by name and by kind. The run is not about the view, so the column
// is widened to 40 bytes and ve stays. The policy check of the current side
// converts the read before the selection, so it must leave the view to the
// comparison: holding it, the check refuses and the exclusion is never
// honored. Strict mode refuses a SQL Server URL before it reads, so only the
// default policy reaches this.
func TestCompatSchemaApplySQLServerExcludedEncryptedViewOnTheCurrentSide_HappyPath(t *testing.T) {
	for _, exclude := range []string{"dbo.ve", "*[type=view]"} {
		t.Run(exclude, func(t *testing.T) {
			c := qt.New(t)
			current := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)
			desired := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL)")

			run := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", current, "--to", desired,
				"--dev-url", sqlServerTableOf(c), "--exclude", exclude, "--auto-approve")

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(sqlServerNVarcharLength(c, current), qt.Equals, 40)
			c.Assert(sqlServerViewCount(c, current, "ve"), qt.Equals, "1")
		})
	}
}

// TestCompatSchemaApplySQLServerEncryptedViewOnTheCurrentSide_FailurePath is
// the same change with ve in the run. The comparison cannot tell whether the
// view matches the desired schema, so the run is refused before any
// statement, names the view, and n keeps its 20 bytes.
func TestCompatSchemaApplySQLServerEncryptedViewOnTheCurrentSide_FailurePath(t *testing.T) {
	c := qt.New(t)
	current := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)
	desired := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL)")

	run := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", current, "--to", desired,
		"--dev-url", sqlServerTableOf(c), "--auto-approve")

	c.Assert(run.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stderr, qt.Contains, "the read holds no definition of view dbo.ve: it is created WITH ENCRYPTION")
	c.Assert(sqlServerNVarcharLength(c, current), qt.Equals, 20)
}

// TestSchemaReportsSQLServerBesideAnEncryptedView_HappyPath runs each native
// verb that only reports on a database holding the encrypted ve. No grant
// makes the view readable and none of the verbs takes a selection, so each
// goes on: it exits 0, writes its report, and a note names the view and says
// what the report lacks for it. Refused, each exits 2 on any database that
// holds an encrypted view.
//
// The view is granted to public. The grant is read from the catalog, so the
// security report judges it as for any view, and only the body goes unread.
// The lineage reports the view as not fully resolved, beside the edges: left
// out, the view that reads t.n would look like no view at all, and t.n like a
// column nothing reads.
func TestSchemaReportsSQLServerBesideAnEncryptedView_HappyPath(t *testing.T) {
	tests := []struct {
		verb   string
		lacks  string
		report string
	}{
		{verb: "stats", lacks: "which the counts below leave out", report: "ptah_schema_"},
		{verb: "security", lacks: "whose body this report does not analyze",
			report: "privileges on table dbo.ve are granted to PUBLIC, which every role holds"},
		{verb: "lineage", lacks: "whose columns this lineage does not trace",
			report: "1 view(s) not fully resolved:\n  ve: it is created WITH ENCRYPTION, and the server answers no definition of it\n"},
	}
	for _, test := range tests {
		t.Run(test.verb, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, append(slices.Clone(sqlServerEncryptedViewSetup), "GRANT SELECT ON dbo.ve TO public")...)

			run := runPtahIn(c, "schema", test.verb, "--db-url", database)

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, "note: 1 view this read holds no definition of, "+test.lacks+
				": dbo.ve: it is created WITH ENCRYPTION")
			c.Assert(run.Stdout, qt.Contains, test.report)
		})
	}
}

// TestSchemaLineageSQLServerEncryptedViewIsUndecided_HappyPath reads the JSON
// lineage of the database holding the encrypted ve over t.n. The document a
// consumer parses carries the view as undecided, so the answer to "what reads
// t.n" is not an empty list; the note on stderr alone never reaches it.
func TestSchemaLineageSQLServerEncryptedViewIsUndecided_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)

	run := runPtahIn(c, "schema", "lineage", "--db-url", database, "--format", "json")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	var document struct {
		Edges     []schemalineage.Edge      `json:"edges"`
		Undecided []schemalineage.Undecided `json:"undecided"`
	}
	c.Assert(json.Unmarshal([]byte(run.Stdout), &document), qt.IsNil)
	c.Assert(document.Edges, qt.HasLen, 0)
	c.Assert(document.Undecided, qt.DeepEquals, []schemalineage.Undecided{
		{View: "ve", Reason: "it is created WITH ENCRYPTION, and the server answers no definition of it"},
	})
}

// TestSchemaLineageSQLServerSpellsEveryViewAlike_HappyPath traces a database
// holding the readable vr and the encrypted ve, both in dbo. The read leaves
// dbo out of the names of the views it resolves, and the lineage names the
// unread view the same way in the table and in DOT, so one answer does not spell
// views of one schema two ways. Named as the server names it, ve read as
// dbo.ve beside vr.
func TestSchemaLineageSQLServerSpellsEveryViewAlike_HappyPath(t *testing.T) {
	tests := []struct {
		format string
		want   []string
	}{
		{format: "table", want: []string{"vr.id", "\n  ve: it is created WITH ENCRYPTION"}},
		{format: "dot", want: []string{`"vr"`, `"ve"`}},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, append(slices.Clone(sqlServerEncryptedViewSetup), "CREATE VIEW dbo.vr AS SELECT id FROM dbo.t")...)

			run := runPtahIn(c, "schema", "lineage", "--db-url", database, "--format", test.format)

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			for _, want := range test.want {
				c.Assert(run.Stdout, qt.Contains, want)
			}
			c.Assert(run.Stdout, qt.Not(qt.Contains), "dbo.")
		})
	}
}

// TestSQLServerCheckpointOfAnEncryptedView_FailurePath writes a checkpoint of
// a history that creates an encrypted view, with each binary. The replayed
// read holds no definition of the view, and a checkpoint made from it would
// leave the view out, so the command refuses, names the view, and writes no
// file. Converted without the refusal, the checkpoint left the view out and
// exited 0.
func TestSQLServerCheckpointOfAnEncryptedView_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		target clirun.Target
		args   func(history, dev string) []string
		exit   int
	}{
		{name: "compat migrate checkpoint", target: clirun.Compat, exit: 1, args: func(history, dev string) []string {
			return []string{"migrate", "checkpoint", "--dir", "file://" + filepath.ToSlash(history), "--dev-url", dev}
		}},
		{name: "migrations checkpoint", target: clirun.Ptah, exit: 2, args: func(history, dev string) []string {
			return []string{"migrations", "checkpoint", "--migrations-dir", history, "--dir-format", "atlas", "--shadow-db", dev}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			history := sqlServerEncryptedViewHistory(c)

			run := clirun.Run(c, test.target, clirun.Options{}, test.args(history, sqlServerTableOf(c))...)

			c.Assert(run.ExitCode, qt.Equals, test.exit, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, "the read holds no definition of view dbo.ve: it is created WITH ENCRYPTION")
			files, err := os.ReadDir(history)
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 2)
		})
	}
}

// TestIntrospectSQLServerBesideAnEncryptedView_FailurePath generates models
// from a database holding an encrypted view. The models would leave the view
// out, so the command refuses, names the view, and writes no model.
// Converted without the refusal, the models left the view out and the command
// exited 0.
func TestIntrospectSQLServerBesideAnEncryptedView_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)
	out := filepath.Join(c.TempDir(), "models")

	run := runPtahIn(c, "introspect", "--db-url", database, "--output", out)

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stderr, qt.Contains, "the read holds no definition of view dbo.ve: it is created WITH ENCRYPTION")
	_, err := os.Stat(out)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

// sqlServerExcludedViewChildrenSetup is a table with an encrypted view over
// it that carries an INSTEAD OF trigger, and a second table with a view
// created WITH SCHEMABINDING over it that carries a clustered index.
var sqlServerExcludedViewChildrenSetup = []string{
	"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL)",
	"CREATE TABLE dbo.t2 (id int NOT NULL PRIMARY KEY)",
	"CREATE VIEW dbo.vt WITH ENCRYPTION AS SELECT id, n FROM dbo.t",
	"CREATE TRIGGER dbo.tr_vt ON dbo.vt INSTEAD OF INSERT AS BEGIN SET NOCOUNT ON; END",
	"CREATE VIEW dbo.vr WITH SCHEMABINDING AS SELECT id FROM dbo.t2",
	"CREATE UNIQUE CLUSTERED INDEX ix_vr ON dbo.vr (id)",
}

// sqlServerObjectCount answers how many objects named name the database holds.
func sqlServerObjectCount(c *qt.C, database, name string) string {
	c.Helper()
	return readCaseOnlyFact(c, database, "SELECT CONVERT(nvarchar(10), COUNT(*)) FROM sys.objects WHERE name = N'"+name+"'")
}

// sqlServerIndexCount answers how many indexes named name the database holds.
func sqlServerIndexCount(c *qt.C, database, name string) string {
	c.Helper()
	return readCaseOnlyFact(c, database, "SELECT CONVERT(nvarchar(10), COUNT(*)) FROM sys.indexes WHERE name = N'"+name+"'")
}

// TestSchemaApplySQLServerExcludedViewsKeepTheirChildren_HappyPath applies a
// schema declaring both tables and no view, with the views left out by name
// and by kind. The run is not about the views, so their trigger and their
// index stay, and nothing is planned. Filtered after the indexes and the
// triggers, the views leave them behind, and the plan drops both.
func TestSchemaApplySQLServerExcludedViewsKeepTheirChildren_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		exclude []string
	}{
		{name: "by name", exclude: []string{"--exclude", "dbo.vt", "--exclude", "dbo.vr"}},
		{name: "by kind", exclude: []string{"--exclude", "*[type=view]"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, sqlServerExcludedViewChildrenSetup...)
			document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL);\n"+
				"CREATE TABLE dbo.t2 (id int NOT NULL PRIMARY KEY);\n")

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{},
				append([]string{"schema", "apply", "--db-url", database, "--to", document, "--auto-approve"}, test.exclude...)...)

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
			c.Assert(sqlServerObjectCount(c, database, "tr_vt"), qt.Equals, "1")
			c.Assert(sqlServerIndexCount(c, database, "ix_vr"), qt.Equals, "1")
		})
	}
}

// TestSchemaApplySQLServerDropUnderAnExcludedBoundView_FailurePath applies a
// schema that leaves out dbo.t2, with the view created WITH SCHEMABINDING
// over it left out of the run. The server refuses to drop a table such a view
// binds, and the run does not drop the view, so the plan is refused before
// any statement, names the view, and t2 stays. Planned, the drop failed on
// the server with Msg 3729.
func TestSchemaApplySQLServerDropUnderAnExcludedBoundView_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerExcludedViewChildrenSetup...)
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL);\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document,
		"--exclude", "dbo.vt", "--exclude", "dbo.vr", "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, `cannot drop table "dbo.t2": view dbo.vr, which the selection leaves out, is created `+
		`WITH SCHEMABINDING over it, so the server refuses the drop while the view exists`)
	c.Assert(sqlServerObjectCount(c, database, "t2"), qt.Equals, "1")
}

// TestMigrationsLintSQLServerDropOfAColumnAnEncryptedViewReads_FailurePath
// lints a history whose first version creates dbo.t and the view ve over
// t.id and t.n, and whose second drops n. Lint replays the first version on
// the dev database and reads what reads each column there. The view's body
// answers that for a readable view; for an encrypted one the server's
// dependency records do, since no grant makes the body readable. Either way
// the drop is the error that ve reads n, on the finding channel, and the run
// exits 1.
func TestMigrationsLintSQLServerDropOfAColumnAnEncryptedViewReads_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		view string
	}{
		{name: "a readable view", view: "CREATE VIEW dbo.ve AS SELECT id, n FROM dbo.t;"},
		{name: "an encrypted view", view: "CREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, n FROM dbo.t;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			for name, body := range map[string]string{
				"0000000001_init.up.sql": "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL);\nGO\n" +
					test.view + "\nGO\n",
				"0000000001_init.down.sql": "DROP VIEW dbo.ve;\nGO\nDROP TABLE dbo.t;\n",
				"0000000002_drop.up.sql":   "ALTER TABLE dbo.t DROP COLUMN n;\n",
				"0000000002_drop.down.sql": "ALTER TABLE dbo.t ADD n nvarchar(10) NULL;\n",
			} {
				c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
			}

			lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir, "--dev-url", sqlServerTableOf(c))

			c.Assert(lint.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", lint.Stdout, lint.Stderr))
			c.Assert(lint.Stdout, qt.Contains, "dependency/drop-column-in-use")
			c.Assert(lint.Stdout, qt.Contains, "dropping n breaks view ")
			c.Assert(lint.Stdout, qt.Not(qt.Contains), "cannot judge")
		})
	}
}

// TestMigrationsLintSQLServerDropBesideABrokenEncryptedView_FailurePath lints
// a history whose encrypted view ve reads t.m, whose second version drops m,
// and whose third drops n. Before the third version the view reads a column
// gone from its table, so the server refuses to answer its dependency records
// (Msg 207), and its body is encrypted: what it reads is not known. The drop
// of n is then the error that the rule cannot judge ve, never a pass, and the
// drop of m is the error that ve reads it.
func TestMigrationsLintSQLServerDropBesideABrokenEncryptedView_FailurePath(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	for name, body := range map[string]string{
		"0000000001_init.up.sql": "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL, m int NULL);\nGO\n" +
			"CREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, m FROM dbo.t;\nGO\n",
		"0000000001_init.down.sql": "DROP VIEW dbo.ve;\nGO\nDROP TABLE dbo.t;\n",
		"0000000002_m.up.sql":      "ALTER TABLE dbo.t DROP COLUMN m;\n",
		"0000000002_m.down.sql":    "ALTER TABLE dbo.t ADD m int NULL;\n",
		"0000000003_n.up.sql":      "ALTER TABLE dbo.t DROP COLUMN n;\n",
		"0000000003_n.down.sql":    "ALTER TABLE dbo.t ADD n nvarchar(10) NULL;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}

	lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir, "--dev-url", sqlServerTableOf(c))

	c.Assert(lint.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", lint.Stdout, lint.Stderr))
	c.Assert(lint.Stdout, qt.Contains, "dropping m breaks view ve")
	c.Assert(lint.Stdout, qt.Contains, "[error] dependency/drop-column-in-use: cannot judge whether dropping n breaks view ve: "+
		"it is created WITH ENCRYPTION, and the server answers no definition of it, and what it reads could not be read either")
}

// lintSQLServerHistory lints a history of two versions, init and change, with
// a dev database, in the environment env (nil inherits the test's). Each
// {database} in init is the dev database's name.
func lintSQLServerHistory(c *qt.C, env []string, init, change string) clirun.Result {
	c.Helper()
	dev := sqlServerTableOf(c)
	parsed, err := url.Parse(dev)
	c.Assert(err, qt.IsNil)
	init = strings.ReplaceAll(init, "{database}", parsed.Query().Get("database"))
	dir := c.TempDir()
	for name, body := range map[string]string{
		"0000000001_init.up.sql":     init,
		"0000000001_init.down.sql":   "SELECT 1;\n",
		"0000000002_change.up.sql":   change,
		"0000000002_change.down.sql": "SELECT 1;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	return clirun.Run(c, clirun.Ptah, clirun.Options{Env: env}, "migrations", "lint", "--migrations-dir", dir, "--dev-url", dev)
}

// TestMigrationsLintSQLServerDropOfAColumnReadThroughAnotherObject_FailurePath
// drops dbo.t.n beside a view that reads it through a synonym or through
// another view. A readable view's body names the synonym, which lint follows
// to its table, also where the target names this database by its own name, so
// the drop is the error that the view reads n. For an
// encrypted view the server's records name the synonym with no columns, or
// the inner view's columns rather than its table's, so what the view reads is
// not known and the drop is the error that the rule cannot judge it. Reading
// only the records that name a table, the encrypted view through a synonym
// read as one that reads nothing, and the drop passed. The replay refuses
// CREATE SYNONYM unless PTAH_TRUST_REPLAY_SQL=1 trusts it.
func TestMigrationsLintSQLServerDropOfAColumnReadThroughAnotherObject_FailurePath(t *testing.T) {
	const unknown = "cannot judge whether dropping n breaks view ve: it is created WITH ENCRYPTION, " +
		"and the server answers no definition of it, and what it reads could not be read either"
	trusted := append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")
	tests := []struct {
		name, objects, want string
		env                 []string
	}{
		{name: "a readable view through a synonym", want: "dropping n breaks view ve", env: trusted,
			objects: "CREATE SYNONYM dbo.s FOR dbo.t;\nGO\nCREATE VIEW dbo.ve AS SELECT id, n FROM dbo.s;\nGO\n"},
		{name: "a readable view through a synonym naming this database", want: "dropping n breaks view ve", env: trusted,
			objects: "CREATE SYNONYM dbo.s FOR [{database}].dbo.t;\nGO\nCREATE VIEW dbo.ve AS SELECT id, n FROM dbo.s;\nGO\n"},
		{name: "an encrypted view through a synonym", want: unknown, env: trusted,
			objects: "CREATE SYNONYM dbo.s FOR dbo.t;\nGO\nCREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, n FROM dbo.s;\nGO\n"},
		{name: "an encrypted view through a view", want: unknown,
			objects: "CREATE VIEW dbo.vi AS SELECT id, n FROM dbo.t;\nGO\nCREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, n FROM dbo.vi;\nGO\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			lint := lintSQLServerHistory(c, test.env,
				"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL);\nGO\n"+test.objects,
				"ALTER TABLE dbo.t DROP COLUMN n;\n")

			c.Assert(lint.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", lint.Stdout, lint.Stderr))
			c.Assert(lint.Stdout, qt.Contains, "[error] dependency/drop-column-in-use: "+test.want)
		})
	}
}

// TestMigrationsLintSQLServerDropAfterItsViewIsDropped_FailurePath drops the
// view ve and then the column n it reads, naming the view with dbo or without
// it. The read names both views ve, leaving dbo out. The view is gone when n
// is dropped, so no dependency finding names it: the run fails on the
// destructive drop of n alone. Compared as written, DROP VIEW dbo.ve left ve
// standing and the drop was the error that it reads n.
func TestMigrationsLintSQLServerDropAfterItsViewIsDropped_FailurePath(t *testing.T) {
	tests := []struct {
		name, view, change string
	}{
		{name: "an encrypted view dropped without its schema",
			view:   "CREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, n FROM dbo.t;",
			change: "DROP VIEW ve;\nALTER TABLE dbo.t DROP COLUMN n;\n"},
		{name: "an encrypted view dropped with its schema",
			view:   "CREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, n FROM dbo.t;",
			change: "DROP VIEW dbo.ve;\nALTER TABLE dbo.t DROP COLUMN n;\n"},
		{name: "a readable view dropped with its schema",
			view:   "CREATE VIEW dbo.ve AS SELECT id, n FROM dbo.t;",
			change: "DROP VIEW dbo.ve;\nALTER TABLE dbo.t DROP COLUMN n;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			lint := lintSQLServerHistory(c, nil,
				"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL);\nGO\n"+test.view+"\nGO\n",
				test.change)

			c.Assert(lint.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", lint.Stdout, lint.Stderr))
			c.Assert(lint.Stdout, qt.Contains, "[error] destructive/drop-column")
			c.Assert(lint.Stdout, qt.Not(qt.Contains), "dependency/drop-column-in-use")
		})
	}
}

package root_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/root"
	"ptah.run/migration/migrator"
)

// addressWord is what the tests below put in the address of a database and in
// the statements of a migration, as a user mapping repeats the password its
// role connects with. Its characters need escaping in an address.
const addressWord = "Zq7%x/k9 L@w#v"

// reportRun is one command run through the shipped root.
type reportRun struct {
	stdout, stderr string
	code           int
}

func runReport(c *qt.C, args ...string) reportRun {
	c.Helper()
	cmd := root.NewRootCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	code := root.RunContext(c.Context(), cmd, args...)
	return reportRun{stdout: stdout.String(), stderr: stderr.String(), code: code}
}

// assertHidden asserts that neither stream repeats [addressWord], whole or in
// one of the parts a wrong cut would leave.
func (r reportRun) assertHidden(c *qt.C) {
	c.Helper()
	for _, part := range []string{addressWord, "Zq7", "k9 L", "w#v", url.QueryEscape(addressWord)} {
		c.Assert(r.stdout, qt.Not(qt.Contains), part)
		c.Assert(r.stderr, qt.Not(qt.Contains), part)
	}
}

// reportProject is a migration directory and the address of a database.
type reportProject struct {
	dir     string
	address string
}

func newReportProject(c *qt.C, files map[string]string) reportProject {
	c.Helper()
	dir := c.TempDir()
	for name, text := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600), qt.IsNil)
	}
	database := filepath.ToSlash(filepath.Join(c.TempDir(), "app.db"))
	return reportProject{dir: dir, address: "sqlite://" + database + "?password=" + url.QueryEscape(addressWord)}
}

func (p reportProject) args(verb string, more ...string) []string {
	return append([]string{"migrations", verb, "--db-url", p.address, "--migrations-dir", p.dir}, more...)
}

func (p reportProject) exec(c *qt.C, statement string) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), p.address)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(context.Background(), statement)
	c.Assert(err, qt.IsNil)
}

// failingUp is a directory whose second migration commits one statement and
// stops at one that repeats the password.
func failingUp() map[string]string {
	return map[string]string{
		"0000000001_a.up.sql":   "CREATE TABLE a (id INTEGER PRIMARY KEY);\n",
		"0000000001_a.down.sql": "INSERT INTO nope VALUES ('" + addressWord + "');\n",
		"0000000002_b.up.sql": "-- +ptah no_transaction\nCREATE TABLE b (id INTEGER PRIMARY KEY);\n" +
			"INSERT INTO nope VALUES ('" + addressWord + "');\n",
		"0000000002_b.down.sql": "DROP TABLE b;\n",
	}
}

const (
	stoppedAt     = "INSERT INTO nope VALUES ('***')"
	serverMessage = "no such table: nope"
)

// The run document carries the error of the error line, with the same text
// hidden, and the statement the revision table recorded.
func TestMigrationsUp_TheDocumentHidesWhatTheErrorLineHides(t *testing.T) {
	c := qt.New(t)
	project := newReportProject(c, failingUp())

	run := runReport(c, project.args("up", "--format=json")...)

	run.assertHidden(c)
	c.Assert(run.code, qt.Equals, 2)
	var document migrator.RunResult
	c.Assert(json.Unmarshal([]byte(run.stdout), &document), qt.IsNil)
	c.Assert(document.Outcome, qt.Equals, migrator.RunOutcomePartial)
	c.Assert(document.Dialect, qt.Equals, "sqlite")
	c.Assert(document.Error.Message, qt.Contains, serverMessage)
	c.Assert(document.Error.Message, qt.Contains, stoppedAt)
	c.Assert(run.stderr, qt.Contains, document.Error.Message+"\n")
	c.Assert(document.Status.DirtyRevision.Error, qt.Contains, serverMessage)
	c.Assert(document.Status.DirtyRevision.ErrorStatement, qt.Equals, stoppedAt)
	c.Assert(document.Failure, qt.DeepEquals, &migrator.RunFailure{Version: 2, VersionKey: "2", Statement: 2, Statements: 2})
}

func TestMigrationsDown_TheDocumentHidesThePassword(t *testing.T) {
	c := qt.New(t)
	project := newReportProject(c, failingUp())
	applied := runReport(c, project.args("up", "--limit", "1")...)
	c.Assert(applied.code, qt.Equals, 0, qt.Commentf("%s", applied.stderr))

	run := runReport(c, project.args("down", "--target", "0", "--confirm", "--format=json")...)

	run.assertHidden(c)
	c.Assert(run.code, qt.Equals, 2)
	var document migrator.RunResult
	c.Assert(json.Unmarshal([]byte(run.stdout), &document), qt.IsNil, qt.Commentf("%s", run.stderr))
	c.Assert(document.Error.Message, qt.Contains, serverMessage)
	c.Assert(document.Error.Message, qt.Contains, stoppedAt)
}

// The revision row and the migration log keep the text of the failure, and the
// commands that read them later connect with the same password.
func TestMigrationsReports_HideThePasswordOfARecordedFailure(t *testing.T) {
	c := qt.New(t)
	project := newReportProject(c, failingUp())
	failed := runReport(c, project.args("up")...)
	c.Assert(failed.code, qt.Equals, 2)
	failed.assertHidden(c)

	tests := []struct {
		name string
		args []string
	}{
		{name: "status", args: project.args("status")},
		{name: "status as JSON", args: project.args("status", "--format=json")},
		{name: "status in a JSON log", args: project.args("status", "--log-format", "json")},
		{name: "log as JSON", args: []string{"migrations", "log", "--db-url", project.address, "--format=json"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			run := runReport(c, test.args...)

			run.assertHidden(c)
			c.Assert(run.code, qt.Equals, 0, qt.Commentf("%s", run.stderr))
			c.Assert(run.stdout, qt.Contains, serverMessage)
			c.Assert(run.stdout, qt.Contains, stoppedAt)
		})
	}
}

// The refusal of a dirty migration quotes the statement that failed, so the
// password stands in it as a SQL string inside a quoted text.
func TestMigrationsUp_ADirtyRefusalHidesAPasswordOfQuotes(t *testing.T) {
	const stopped = "INSERT INTO nope VALUES ('***')"
	for _, word := range []string{`x'"\Z`, `Zq7'k"9\w`, `''"Zq"\\`} {
		t.Run(word, func(t *testing.T) {
			c := qt.New(t)
			project := newReportProject(c, map[string]string{
				"0000000001_a.up.sql": "-- +ptah no_transaction\nCREATE TABLE a (id INTEGER PRIMARY KEY);\n" +
					"INSERT INTO nope VALUES ('" + strings.ReplaceAll(word, "'", "''") + "');\n",
				"0000000001_a.down.sql": "DROP TABLE a;\n",
			})
			address, _, _ := strings.Cut(project.address, "?")
			project.address = address + "?password=" + url.QueryEscape(word)
			failed := runReport(c, project.args("up")...)
			c.Assert(failed.code, qt.Equals, 2)

			run := runReport(c, project.args("up", "--format=json")...)

			c.Assert(run.code, qt.Equals, 2)
			var document migrator.RunResult
			c.Assert(json.Unmarshal([]byte(run.stdout), &document), qt.IsNil, qt.Commentf("%s", run.stderr))
			c.Assert(document.Error.Message, qt.Contains, "is dirty")
			c.Assert(document.Error.Message, qt.Contains, `error_stmt="`+stopped+`"`)
			c.Assert(run.stderr, qt.Contains, `error_stmt="`+stopped+`"`)
			c.Assert(document.Status.DirtyRevision.ErrorStatement, qt.Equals, stopped)
		})
	}
}

// undecidableProject is a database whose applied history does not replay: its
// second migration wrote to a table a person created by hand, so the replay on
// an empty database stops at the statement that repeats the password.
func undecidableProject(c *qt.C) (reportProject, string) {
	c.Helper()
	project := newReportProject(c, map[string]string{
		"0000000001_a.up.sql":   "CREATE TABLE a (id INTEGER PRIMARY KEY);\n",
		"0000000001_a.down.sql": "DROP TABLE a;\n",
		"0000000002_b.up.sql":   "INSERT INTO nope VALUES ('" + addressWord + "');\n",
		"0000000002_b.down.sql": "DELETE FROM nope;\n",
		"0000000003_c.up.sql":   "CREATE TABLE c (id INTEGER PRIMARY KEY);\n",
		"0000000003_c.down.sql": "DROP TABLE c;\n",
	})
	project.exec(c, "CREATE TABLE nope (value TEXT)")
	applied := runReport(c, project.args("up", "--limit", "2")...)
	c.Assert(applied.code, qt.Equals, 0, qt.Commentf("%s", applied.stderr))
	return project, "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "shadow.db"))
}

func TestMigrationsDrift_TheReportHidesThePassword(t *testing.T) {
	c := qt.New(t)
	project, shadow := undecidableProject(c)
	for _, format := range [][]string{nil, {"--format=json"}} {
		t.Run("report "+strings.Join(format, ""), func(t *testing.T) {
			c := qt.New(t)

			run := runReport(c, append(project.args("drift", "--shadow-db", shadow), format...)...)

			run.assertHidden(c)
			c.Assert(run.code, qt.Equals, 2)
			c.Assert(run.stdout, qt.Contains, serverMessage)
			c.Assert(run.stdout, qt.Contains, stoppedAt)
		})
	}
}

func TestMigrationsUpCheckDrift_TheDocumentHidesThePassword(t *testing.T) {
	c := qt.New(t)
	project, shadow := undecidableProject(c)

	run := runReport(c, project.args("up", "--check-drift", "--shadow-db", shadow, "--format=json")...)

	run.assertHidden(c)
	c.Assert(run.code, qt.Equals, 2)
	var document migrator.RunResult
	c.Assert(json.Unmarshal([]byte(run.stdout), &document), qt.IsNil, qt.Commentf("%s", run.stderr))
	c.Assert(document.DriftCheck.Message, qt.Contains, stoppedAt)
	c.Assert(document.Error.Message, qt.Contains, document.DriftCheck.Message)
	c.Assert(document.Status.AppliedMigrations, qt.DeepEquals, []int64{1, 2})
}

// A dry run logs each statement it would send, and a reader decides by it. So a
// table that is named like the password of the address keeps its name.
func TestMigrationsUpDryRun_TheLogKeepsTheStatements(t *testing.T) {
	const statement = "CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT DEFAULT 'orders')"
	for _, format := range []string{"text", "json"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			project := newReportProject(c, map[string]string{
				"0000000001_a.up.sql": statement + ";\n", "0000000001_a.down.sql": "DROP TABLE orders;\n",
			})
			address, _, _ := strings.Cut(project.address, "?")

			run := runReport(c, "migrations", "up", "--db-url", address+"?password=orders", "--migrations-dir", project.dir,
				"--dry-run", "--log-format", format)

			c.Assert(run.code, qt.Equals, 0)
			c.Assert(run.stdout+run.stderr, qt.Contains, statement)
			c.Assert(run.stdout+run.stderr, qt.Not(qt.Contains), "password=orders")
		})
	}
}

func TestSchemaApply_TheDocumentHidesThePassword(t *testing.T) {
	c := qt.New(t)
	project := newReportProject(c, map[string]string{"schema.sql": "CREATE TABLE a (id INTEGER PRIMARY KEY, name TEXT);\n" +
		"CREATE INDEX by_name ON a (nofunc(name, '" + addressWord + "'));\n"})

	run := runReport(c, "schema", "apply", "--db-url", project.address,
		"--schema-file", filepath.Join(project.dir, "schema.sql"), "--auto-approve", "--format=json")

	c.Assert(run.code, qt.Equals, 2)
	var document struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	c.Assert(json.Unmarshal([]byte(run.stdout), &document), qt.IsNil, qt.Commentf("%s", run.stderr))
	c.Assert(document.Error.Message, qt.Contains, "nofunc")
	c.Assert(document.Error.Message, qt.Not(qt.Contains), "Zq7")
}

// A password that is a common word leaves the names of a report alone.
func TestMigrationsStatus_KeepsAFieldThatEqualsThePassword(t *testing.T) {
	c := qt.New(t)
	project := newReportProject(c, failingUp())
	address, _, _ := strings.Cut(project.address, "?")
	failed := runReport(c, "migrations", "up", "--db-url", address+"?password=sqlite", "--migrations-dir", project.dir)
	c.Assert(failed.code, qt.Equals, 2)

	run := runReport(c, "migrations", "status", "--db-url", address+"?password=sqlite", "--migrations-dir", project.dir, "--format=json")

	c.Assert(run.code, qt.Equals, 0)
	var document migrator.MigrationStatus
	c.Assert(json.Unmarshal([]byte(run.stdout), &document), qt.IsNil)
	c.Assert(document.Dialect, qt.Equals, "sqlite")
	c.Assert(document.Migrations[0].Description, qt.Equals, "A")
	c.Assert(document.DirtyRevision.ErrorStatement, qt.Equals, "INSERT INTO nope VALUES ('"+addressWord+"')")
}

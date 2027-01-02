package root_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// sensitiveUp is a directory whose migration marks its failing statement
// `-- atlas:sensitive`. The first value is short, and a run that hides only a
// value it knows from the address would leave both.
func sensitiveUp() map[string]string {
	return map[string]string{
		"0000000001_a.up.sql": "-- +ptah no_transaction\nCREATE TABLE vault (word TEXT, n INTEGER CHECK (n > 0));\n" +
			"-- atlas:sensitive\nINSERT INTO vault VALUES ('q7 " + addressWord + "', 0);\n",
		"0000000001_a.down.sql": "DROP TABLE vault;\n",
	}
}

// The native commands read the directive too: the statement stays out of the
// logged statements of a dry run, the error line, the run document, the revision
// row, the migration log and the error of a resumed run.
func TestMigrations_HideASensitiveStatement(t *testing.T) {
	const (
		shown  = "INSERT INTO vault VALUES (***)"
		reason = "CHECK constraint failed: n "
	)
	c := qt.New(t)
	project := newReportProject(c, sensitiveUp())
	fresh := newReportProject(c, sensitiveUp())
	tests := []struct {
		name string
		args []string
		code int
		want []string
	}{
		{name: "a dry run", args: fresh.args("up", "--dry-run"), code: 0, want: []string{shown}},
		{name: "a run", args: project.args("up", "--format=json"), code: 2, want: []string{shown, reason}},
		{name: "a run with the server's details", args: fresh.args("up", "--server-details"), code: 2, want: []string{shown, reason}},
		{name: "a second run", args: project.args("up"), code: 2, want: []string{shown, reason}},
		{name: "the status", args: project.args("status", "--format=json"), code: 0, want: []string{shown, reason}},
		{name: "the log", args: []string{"migrations", "log", "--db-url", project.address, "--format=json"}, code: 0, want: []string{shown, reason}},
		{name: "a resumed run", args: project.args("repair", "--version", "1", "--resume-from", "2"), code: 2, want: []string{shown, reason}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			run := runReport(c, test.args...)

			run.assertHidden(c)
			c.Assert(run.code, qt.Equals, test.code, qt.Commentf("%s%s", run.stdout, run.stderr))
			for _, want := range test.want {
				c.Assert(run.stdout+run.stderr, qt.Contains, want)
			}
		})
	}
}

// A rollback body marks its own statements, and the dirty revision it leaves
// shows them as the run did.
func TestMigrationsDown_HidesASensitiveStatement(t *testing.T) {
	c := qt.New(t)
	project := newReportProject(c, map[string]string{
		"0000000001_a.up.sql": "CREATE TABLE vault (word TEXT, n INTEGER CHECK (n > 0));\n",
		"0000000001_a.down.sql": "-- +ptah no_transaction\nINSERT INTO vault VALUES ('kept', 3);\n" +
			"-- atlas:sensitive\nINSERT INTO vault VALUES ('q7 " + addressWord + "', 0);\n",
	})
	c.Assert(runReport(c, project.args("up")...).code, qt.Equals, 0)

	down := runReport(c, project.args("down", "--target", "0", "--confirm", "--format=json")...)
	status := runReport(c, project.args("status", "--format=json")...)

	c.Assert(down.code, qt.Equals, 2)
	for _, run := range []reportRun{down, status} {
		run.assertHidden(c)
		c.Assert(run.stdout, qt.Contains, `"error_stmt": "INSERT INTO vault VALUES (***)"`)
		c.Assert(run.stdout, qt.Contains, "CHECK constraint failed: n ")
	}
}

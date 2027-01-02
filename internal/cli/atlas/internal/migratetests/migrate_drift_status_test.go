package migratetests_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/atlas/internal/atlastest"
	cliroot "ptah.run/internal/cli/root"
)

// An enabled `migrate drift` exits with the statuses `ptah migrations drift`
// documents, where the rest of this surface narrows every failure to 1: 1
// when a database differs from its history, and 2 for a run that could not
// decide, a refused invocation included. A pipeline that reads 1 as drift then
// does not read a check that never ran as drift (stokaro/ptah#6649).

// runDriftStatus runs the compat tree through the process boundary, which
// applies the surface's exit-code policy, and returns stderr and the status.
func runDriftStatus(c *qt.C, args ...string) (stderr string, code int) {
	c.Helper()
	cmd := atlas.NewCompatCommand("atlas")
	var out, diagnostics bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&diagnostics)
	code = cliroot.RunContext(c.Context(), cmd, args...)
	return diagnostics.String(), code
}

func TestCompatMigrateDriftStatus_HappyPath(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)

	stderr, code := runDriftStatus(c, "migrate", "drift", "-c", config, "--env", "tenants")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stderr, qt.Equals, "")
}

func TestCompatMigrateDriftStatus_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		env      string
		args     []string
		wantCode int
		// wantStderr matches the whole of standard error. The OS writes the
		// end of a path error, so that part is left open.
		wantStderr string
	}{
		{
			name:     "one database drifted",
			env:      "local",
			wantCode: 1,
		},
		{
			name:     "a target of an env drifted",
			env:      "tenants",
			wantCode: 1,
		},
		{
			// The report says why it could not compare, on standard output.
			name:     "the dev database cannot be used",
			env:      "local",
			args:     []string{"--dev-url", "sqlite:///nonexistent/dir/dev.db"},
			wantCode: 2,
		},
		{
			name:       "a refused flag",
			env:        "local",
			args:       []string{"--shadow-db=sqlite://shadow.db"},
			wantCode:   2,
			wantStderr: `Error: atlas migrate drift does not accept native Ptah flag --shadow-db\n`,
		},
		{
			name:       "a directory the run cannot open",
			env:        "local",
			args:       []string{"--dir", "file://absent"},
			wantCode:   2,
			wantStderr: `Error: open migrations directory: open .*absent: .*\n`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(driftVariable, "1")
			config := enterDriftProject(c)
			atlastest.SqliteExec(c, "a.db", "CREATE TABLE extra (id integer)")

			stderr, code := runDriftStatus(c,
				append([]string{"migrate", "drift", "-c", config, "--env", test.env}, test.args...)...)

			c.Assert(code, qt.Equals, test.wantCode, qt.Commentf("%s", stderr))
			c.Assert(stderr, qt.Matches, test.wantStderr)
		})
	}
}

// The control: without the variable the verb answers as the community binary
// answers a word it does not register, and a flag after it is refused with
// the status the rest of this surface gives a failure.
func TestCompatMigrateDriftStatus_FailurePathWithoutTheVariable(t *testing.T) {
	c := qt.New(t)
	c.Chdir(c.TempDir())

	stderr, code := runDriftStatus(c, "migrate", "drift", "--bogus")

	c.Assert(code, qt.Equals, 1)
	c.Assert(stderr, qt.Equals, "Error: unknown flag: --bogus\n")
}

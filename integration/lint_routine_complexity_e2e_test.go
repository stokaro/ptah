//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// complexityFirst defines f with three paths, above a control-flow limit of
// two, and g in SQL, which Ptah does not split into statements.
const complexityFirst = "CREATE FUNCTION f(a int) RETURNS int LANGUAGE plpgsql AS $$\nBEGIN\n" +
	"  IF a = 1 THEN RETURN 1; ELSIF a = 2 THEN RETURN 2; END IF;\n  RETURN 0;\nEND;\n$$;\n" +
	"CREATE FUNCTION g() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n"

// complexitySecond replaces f with a fourth path and g as it was, and adds h,
// which stays under the limit.
const complexitySecond = "CREATE OR REPLACE FUNCTION f(a int) RETURNS int LANGUAGE plpgsql AS $$\nBEGIN\n" +
	"  IF a = 1 THEN RETURN 1; ELSIF a = 2 THEN RETURN 2; ELSIF a = 3 THEN RETURN 3; END IF;\n  RETURN 0;\nEND;\n$$;\n" +
	"CREATE OR REPLACE FUNCTION g() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n" +
	"CREATE FUNCTION h(a int) RETURNS int LANGUAGE plpgsql AS $$\nBEGIN\n  IF a > 0 THEN RETURN 1; END IF;\n  RETURN 0;\nEND;\n$$;\n"

// complexityProject writes a project whose migrations directory holds the two
// versions and the lint policy, and returns the project directory.
func complexityProject(c *qt.C, policy string) string {
	c.Helper()
	dir := c.TempDir()
	migrations := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrations, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "1_init.sql"), []byte(complexityFirst), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "2_change.sql"), []byte(complexitySecond), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, ".ptah-lint.yaml"), []byte(policy), 0o600), qt.IsNil)
	return dir
}

// TestMigrationsLintRoutineComplexityE2E runs `ptah migrations lint` over the
// latest version. f grew above the limit, so it is reported with the value the
// earlier version measured; g is reported as unmeasured; h, under the limit,
// is not reported. The policy's severity decides the exit code, and without a
// complexity section none of it is reported.
func TestMigrationsLintRoutineComplexityE2E(t *testing.T) {
	const grew = "migrations/2_change.sql:1 [%s] complexity/control-flow: function f has control-flow complexity 4, " +
		"above the limit of 2; its previous definition in migrations/1_init.sql had 3"
	const unmeasured = "migrations/2_change.sql:7 [info] coverage/unmeasured-routine: function g: routine body not measured: " +
		"Ptah does not split the language the body is written in into statements (LANGUAGE sql)"
	for _, test := range []struct {
		name       string
		policy     string
		wantExit   int
		wantStdout []string
		wantAbsent []string
	}{
		{name: "a warning by default", policy: "dialect: postgres\ncomplexity:\n  control-flow: 2\n",
			wantExit: 0, wantStdout: []string{fmt.Sprintf(grew, "warning"), unmeasured}, wantAbsent: []string{"function h"}},
		{name: "an error the policy sets fails the run",
			policy:   "dialect: postgres\ncomplexity:\n  control-flow: 2\nrules:\n  complexity/control-flow:\n    severity: error\n",
			wantExit: 1, wantStdout: []string{fmt.Sprintf(grew, "error"), unmeasured}, wantAbsent: []string{"function h"}},
		{name: "control: no complexity section", policy: "dialect: postgres\n",
			wantExit: 0, wantStdout: []string{}, wantAbsent: []string{"complexity/", "coverage/unmeasured-routine"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := complexityProject(c, test.policy)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir, Env: environmentWithoutPtahVariables()},
				"migrations", "lint", "--dir", "migrations", "--latest", "1")

			c.Assert(got.ExitCode, qt.Equals, test.wantExit, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			for _, line := range test.wantStdout {
				c.Assert(got.Stdout, qt.Contains, line)
			}
			for _, text := range test.wantAbsent {
				c.Assert(got.Stdout, qt.Not(qt.Contains), text)
			}
		})
	}
}

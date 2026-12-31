//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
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
			wantExit: 0, wantStdout: make([]string, 0), wantAbsent: []string{"complexity/", "coverage/unmeasured-routine"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := complexityProject(c, test.policy)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir, Env: clirun.WithoutPtahVariables(os.Environ())},
				"migrations", "lint", "--migrations-dir", "migrations", "--latest", "1")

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

// TestCompatMigrateLintRoutineComplexityE2E runs `ptah-compat migrate lint`
// over the same directory against a PostgreSQL dev database. The community
// binary has no complexity check, so no Atlas code maps the rule: the default
// surface reports the finding under its Ptah name, and the strict CE policy,
// which runs only the rules an Atlas check maps, leaves it out.
func TestCompatMigrateLintRoutineComplexityE2E(t *testing.T) {
	const finding = "-- L1 [complexity/control-flow]: function f has control-flow complexity 4, above the limit"
	devURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	for _, test := range []struct {
		name       string
		env        []string
		wantStdout []string
		wantAbsent []string
	}{
		{name: "the default surface", env: clirun.WithoutPtahVariables(os.Environ()), wantStdout: []string{finding}, wantAbsent: make([]string, 0)},
		{name: "the strict CE policy", env: strictEnvironment(), wantStdout: make([]string, 0), wantAbsent: []string{"complexity/"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := complexityProject(c, "complexity:\n  control-flow: 2\n")
			hashed := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir, Env: clirun.WithoutPtahVariables(os.Environ())},
				"migrate", "hash", "--dir", "file://migrations")
			c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", hashed.Stderr))

			// The replay creates routines, which a realm cannot confine; the
			// test trusts its own SQL rather than declaring the shared server
			// disposable.
			got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir, Env: append(test.env, "PTAH_TRUST_REPLAY_SQL=1")},
				"migrate", "lint", "--dir", "file://migrations", "--dev-url", devURL, "--latest", "1")

			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			for _, line := range test.wantStdout {
				c.Assert(got.Stdout, qt.Contains, line)
			}
			for _, text := range test.wantAbsent {
				c.Assert(got.Stdout, qt.Not(qt.Contains), text)
			}
		})
	}
}

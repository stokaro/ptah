//go:build integration

package integration_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

// profileProject writes a migration directory whose second migration is
// change, and a test file that prepares rows at version 1 and profiles the
// migration to version 2.
func profileProject(c *qt.C, change string) (migrations, tests string) {
	migrations, tests = c.TempDir(), c.TempDir()
	files := map[string]string{
		filepath.Join(migrations, "0000000001_orders.up.sql"):   "CREATE TABLE orders (id integer PRIMARY KEY, amount integer NOT NULL);\n",
		filepath.Join(migrations, "0000000001_orders.down.sql"): "DROP TABLE orders;\n",
		filepath.Join(migrations, "0000000002_change.up.sql"):   change + "\n",
		filepath.Join(migrations, "0000000002_change.down.sql"): "SELECT 1;\n",
		filepath.Join(tests, "profile.yaml"): `cases:
  - name: change orders
    steps:
      - name: baseline
        migrate_to: 1
      - name: rows
        exec: INSERT INTO orders SELECT g, g % 100 FROM generate_series(1, 5000) g
      - name: change
        migrate_to: 2
        profile: true
`,
	}
	for path, body := range files {
		c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	}
	return migrations, tests
}

func runProfiledMigrationsTest(c *qt.C, change string, extra ...string) (map[string]any, error) {
	migrations, tests := profileProject(c, change)
	cmd := root.NewRootCommand()
	var out, diag bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&diag)
	cmd.SetArgs(append([]string{"migrations", "test", "--dir", tests, "--migrations-dir", migrations,
		"--db-url", dbtarget.URL(c, dbtarget.PostgreSQL), "--report", "json", "--profile"}, extra...))
	err := cmd.Execute()
	var report map[string]any
	c.Assert(json.Unmarshal(out.Bytes(), &report), qt.IsNil, qt.Commentf("stdout: %s\nstderr: %s", out.String(), diag.String()))
	return report, err
}

// TestMigrationsTestProfile_ALimitFailsTheRunAndKeepsTheReport is the CI
// contract: the command exits non-zero on an exceeded limit, and stdout still
// carries the whole JSON report for the job to keep.
func TestMigrationsTestProfile_ALimitFailsTheRunAndKeepsTheReport(t *testing.T) {
	c := qt.New(t)

	report, err := runProfiledMigrationsTest(c, "ALTER TABLE orders ALTER COLUMN amount TYPE bigint;",
		"--profile-fail-on-rewrite")

	c.Assert(err, qt.ErrorMatches, "migration tests failed")
	c.Assert(report["failed"], qt.Equals, float64(1))
	testCase := report["cases"].([]any)[0].(map[string]any)
	c.Assert(testCase["profile_failed"], qt.Equals, true)
	profile := testCase["profile"].(map[string]any)
	violation := profile["violations"].([]any)[0].(map[string]any)
	c.Assert(violation["rule"], qt.Equals, "fail on rewrite")
	c.Assert(violation["cause"], qt.Equals, "1 table rewrite(s): public.orders")
}

// TestMigrationsTestProfile_ALimitThatHoldsPasses is the control: the same
// limit over a change that rewrites nothing passes, with the profile in the
// report.
func TestMigrationsTestProfile_ALimitThatHoldsPasses(t *testing.T) {
	c := qt.New(t)

	report, err := runProfiledMigrationsTest(c, "ALTER TABLE orders ADD COLUMN note text;",
		"--profile-fail-on-rewrite")

	c.Assert(err, qt.IsNil)
	c.Assert(report["failed"], qt.Equals, float64(0))
	testCase := report["cases"].([]any)[0].(map[string]any)
	steps := testCase["profile"].(map[string]any)["steps"].([]any)
	rewrites := steps[0].(map[string]any)["rewrites"].(map[string]any)
	c.Assert(rewrites["state"], qt.Equals, "measured")
	c.Assert(rewrites["count"], qt.Equals, float64(0))
}

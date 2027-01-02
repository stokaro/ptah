//go:build integration

package integration_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

// workloadProject writes two migrations and a test file whose application reads
// a column while the second migration runs. The case is parallel, which gives it a
// database of its own on the server.
func workloadProject(c *qt.C, change string) (migrations, tests string) {
	c.Helper()
	migrations, tests = c.TempDir(), c.TempDir()
	for path, body := range map[string]string{
		filepath.Join(migrations, "0000000001_orders.up.sql"):   "CREATE TABLE orders (id integer PRIMARY KEY, amount integer NOT NULL);\n",
		filepath.Join(migrations, "0000000001_orders.down.sql"): "DROP TABLE orders;\n",
		filepath.Join(migrations, "0000000002_change.up.sql"):   change + "\n",
		filepath.Join(migrations, "0000000002_change.down.sql"): "SELECT 1;\n",
		filepath.Join(tests, "traffic.yaml"): `cases:
  - name: the application keeps working
    parallel: true
    steps:
      - name: baseline
        migrate_to: 1
      - name: change
        migrate_to: 2
        workload:
          connections: 2
          rate: 50
          before: 200ms
          after: 400ms
          statements:
            - SELECT amount FROM orders WHERE id = 1
          limits:
            max_errors: 0
            max_wait: 10s
`,
	} {
		c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	}
	return migrations, tests
}

// runWorkloadMigrationsTest runs `ptah migrations test` against a database of
// the engine and returns what it printed.
func runWorkloadMigrationsTest(c *qt.C, engine dbtarget.Engine, change, format string) (string, error) {
	c.Helper()
	migrations, tests := workloadProject(c, change)
	cmd := root.NewRootCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"migrations", "test", "--dir", tests, "--migrations-dir", migrations,
		"--db-url", dbtarget.URL(c, engine), "--format", format})
	err := cmd.Execute()
	return out.String(), err
}

// Every report format shows how many statements failed and the longest wait, for
// a change that passes and for one that breaks the application.
func TestMigrationsTestWorkload_EveryFormatShowsBothNumbers(t *testing.T) {
	changes := []struct {
		name, sql string
		failed    bool
	}{
		{"an added column", "ALTER TABLE orders ADD COLUMN note text;", false},
		{"a renamed column", "ALTER TABLE orders RENAME COLUMN amount TO total;", true},
	}
	for _, engine := range []dbtarget.Engine{dbtarget.PostgreSQL, dbtarget.MySQLAdmin} {
		for _, change := range changes {
			for _, format := range []string{"text", "html"} {
				t.Run(engine.String()+"/"+change.name+"/"+format, func(t *testing.T) {
					c := qt.New(t)
					out, err := runWorkloadMigrationsTest(c, engine, change.sql, format)
					c.Assert(err != nil, qt.Equals, change.failed, qt.Commentf("%s", out))
					c.Assert(out, qt.Matches, `(?s).*migrated to 2; workload on 2 connection\(s\): \d+ statement\(s\), \d+ error\(s\), longest wait [^;]+; before the step .*`)
					c.Assert(strings.Contains(out, "above the limit of 0"), qt.Equals, change.failed)
				})
			}
		}
	}
}

func TestMigrationsTestWorkload_JSON_FailurePath(t *testing.T) {
	for _, engine := range []dbtarget.Engine{dbtarget.PostgreSQL, dbtarget.MySQLAdmin} {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)
			out, err := runWorkloadMigrationsTest(c, engine, "ALTER TABLE orders RENAME COLUMN amount TO total;", "json")
			c.Assert(err, qt.ErrorMatches, "migration tests failed", qt.Commentf("%s", out))
			type phase struct {
				Statements    int   `json:"statements"`
				Errors        int   `json:"errors"`
				LongestWaitNS int64 `json:"longest_wait_ns"`
			}
			var report struct {
				Cases []struct {
					Steps []struct {
						Passed   bool `json:"passed"`
						Workload *struct {
							Total      phase    `json:"total"`
							Before     phase    `json:"before"`
							After      phase    `json:"after"`
							Violations []string `json:"violations"`
							Failures   []struct {
								Statement string `json:"statement"`
								Error     string `json:"error"`
								Count     int    `json:"count"`
							} `json:"failures"`
						} `json:"workload"`
					} `json:"steps"`
				} `json:"cases"`
			}
			c.Assert(json.NewDecoder(strings.NewReader(out)).Decode(&report), qt.IsNil, qt.Commentf("%s", out))
			steps := report.Cases[0].Steps
			c.Assert(steps[0].Workload, qt.IsNil)
			c.Assert(steps[1].Passed, qt.IsFalse)
			measured := steps[1].Workload
			c.Assert(measured.Before.Errors, qt.Equals, 0)
			c.Assert(measured.Total.Errors > 0, qt.IsTrue)
			c.Assert(measured.Total.LongestWaitNS > 0, qt.IsTrue)
			c.Assert(measured.Violations, qt.HasLen, 1)
			c.Assert(measured.Failures[0].Statement, qt.Equals, "SELECT amount FROM orders WHERE id = 1")
			c.Assert(measured.Failures[0].Count, qt.Equals, measured.Total.Errors)
		})
	}
}

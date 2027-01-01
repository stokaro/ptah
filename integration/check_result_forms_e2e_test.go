//go:build integration

package integration_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestCheckResultFormsE2E asks a MySQL-family server for results its driver
// returns as text or raw bytes, and reads which checks hold. A decimal arrives
// as text, so a sum of zero has to fail as 0.00, and a BIT arrives as the bytes
// it stores, which no rule reads as a number.
func TestCheckResultFormsE2E(t *testing.T) {
	for _, engine := range []dbtarget.Engine{dbtarget.MySQL, dbtarget.MariaDB} {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)
			target := dbtarget.Scratch(c, engine)
			execOnDatabase(c, c.Context(), target,
				"CREATE TABLE a (v decimal(5,2), b bit(1))", "INSERT INTO a VALUES (2.00, b'1')")
			checks := filepath.Join(c.TempDir(), "checks.sql")
			c.Assert(os.WriteFile(checks, []byte(`-- +ptah check name=a_sum assert="SELECT SUM(v) FROM a"
-- +ptah check name=a_sum_of_zero assert="SELECT SUM(v) - 2 FROM a"
-- +ptah check name=a_true_word assert="SELECT 'Yes'"
-- +ptah check name=a_false_word assert="SELECT 'No'"
-- +ptah check name=another_word assert="SELECT 'maybe'"
-- +ptah check name=an_empty_text assert="SELECT ''"
-- +ptah check name=a_null assert="SELECT NULL"
-- +ptah check name=a_set_bit assert="SELECT b FROM a"
-- +ptah check name=a_set_bit_as_a_number assert="SELECT b + 0 FROM a"
`), 0o600), qt.IsNil)

			result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"db", "verify", "--db-url", target, "--checks", checks, "--format", "json")

			c.Assert(result.ExitCode, qt.Equals, 1, qt.Commentf("%s", result.Stderr))
			var report struct {
				Results []struct {
					Name   string `json:"name"`
					Status string `json:"status"`
				} `json:"results"`
			}
			c.Assert(json.Unmarshal([]byte(result.Stdout), &report), qt.IsNil, qt.Commentf("%s", result.Stdout))
			statuses := make(map[string]string)
			for _, check := range report.Results {
				statuses[check.Name] = check.Status
			}
			c.Assert(statuses, qt.DeepEquals, map[string]string{
				"a_sum": "verified", "a_sum_of_zero": "failed",
				"a_true_word": "verified", "a_false_word": "failed", "another_word": "failed",
				"an_empty_text": "failed", "a_null": "failed",
				"a_set_bit": "failed", "a_set_bit_as_a_number": "verified",
			})
		})
	}
}

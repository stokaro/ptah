//go:build integration

package integration_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// endSessionRunning ends the backend that runs a query holding marker, as an
// administrator or a server that shuts down does. It returns once one was
// ended, or when the test is over.
func endSessionRunning(c *qt.C, database *sql.DB, marker string) {
	c.Helper()
	ended := make(chan error, 1)
	go func() {
		for {
			var count int
			err := database.QueryRowContext(c.Context(),
				`SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
				 WHERE position($1 in query) > 0 AND state = 'active' AND pid <> pg_backend_pid()`, marker).Scan(&count)
			if err != nil || count > 0 {
				ended <- err
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	c.Cleanup(func() { c.Assert(<-ended, qt.IsNil) })
}

// The server ends the session of the second assertion while it runs. The first
// one had an answer by then, and it is a finding: the run has to print it, and
// to say why it stopped in the words of the server. The third one is never
// asked.
func TestDBVerifyKeepsItsFindingsWhenASessionEnds(t *testing.T) {
	c := qt.New(t)
	database, err := sql.Open("pgx", dbtarget.URL(c, dbtarget.PostgreSQL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = database.Close() })
	marker := fmt.Sprintf("ptah_verify_ends_%d", time.Now().UnixNano())
	checks := filepath.Join(c.TempDir(), "checks.sql")
	c.Assert(os.WriteFile(checks, fmt.Appendf(nil,
		"-- +ptah check name=first assert=\"SELECT 1 = 2\"\n"+
			"-- +ptah check name=second assert=\"SELECT pg_sleep(60) IS NOT NULL AND '%s' <> ''\"\n"+
			"-- +ptah check name=third assert=\"SELECT 1\"\n", marker), 0o600), qt.IsNil)
	args := []string{"db", "verify", "--db-url", dbtarget.URL(c, dbtarget.PostgreSQL), "--checks", checks}
	const reason = `(?s).*check second could not run: FATAL: terminating connection due to administrator command .*` +
		`its session could not be ended: roll back transaction: .*`

	t.Run("text", func(t *testing.T) {
		c := qt.New(t)
		endSessionRunning(c, database, marker)

		result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, args...)

		c.Assert(result.ExitCode, qt.Equals, 2)
		c.Assert(result.Stderr, qt.Matches, reason)
		c.Assert(result.Stdout, qt.Contains, "failed: first\n")
		c.Assert(result.Stdout, qt.Contains, "Verdict: incomplete (0 verified, 1 failed, 1 errored of 3)\n")
	})
	t.Run("json", func(t *testing.T) {
		c := qt.New(t)
		endSessionRunning(c, database, marker)

		result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, append(args, "--format", "json")...)

		c.Assert(result.ExitCode, qt.Equals, 2)
		var report struct {
			Verdict    string `json:"verdict"`
			Assertions int    `json:"assertions"`
			Results    []struct {
				Name   string `json:"name"`
				Status string `json:"status"`
			} `json:"results"`
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		c.Assert(json.Unmarshal([]byte(result.Stdout), &report), qt.IsNil, qt.Commentf("%s", result.Stdout))
		c.Assert(report.Verdict, qt.Equals, "incomplete")
		c.Assert(report.Assertions, qt.Equals, 3)
		c.Assert(report.Results, qt.HasLen, 2)
		c.Assert(report.Results[0].Name, qt.Equals, "first")
		c.Assert(report.Results[0].Status, qt.Equals, "failed")
		c.Assert(report.Results[1].Name, qt.Equals, "second")
		c.Assert(report.Results[1].Status, qt.Equals, "errored")
		c.Assert(report.Error.Message, qt.Matches, reason)
	})
}

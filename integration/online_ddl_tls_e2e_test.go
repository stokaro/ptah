//go:build integration && !windows

package integration_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// installOnlineDDLTool puts a program called name first on PATH, which writes
// the file it returns when something starts it.
func installOnlineDDLTool(c *qt.C, name string) string {
	c.Helper()
	dir := c.TempDir()
	started := filepath.Join(dir, "started")
	program := filepath.Join(dir, name)
	c.Assert(os.WriteFile(program, []byte("#!/bin/sh\necho tool-progress\necho tool-diagnostic >&2\necho \"$@\" > '"+started+"'\n"), 0o600), qt.IsNil)
	c.Assert(os.Chmod(program, 0o700), qt.IsNil) // #nosec G302 -- the program has to be executable
	c.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return started
}

// A row threshold keeps a plain ALTER TABLE away from a large table. The address
// demands TLS, which pt-online-schema-change cannot be given, so the run stops
// before the tool and before the table, unless the policy says plain.
func TestMigrationsUpThresholdRoutingUnderTLSE2E(t *testing.T) {
	const refusal = "the database URL demands TLS, with tls, ssl-ca or ssl-mode, and Ptah has no TLS setting to give pt-online-schema-change"
	tests := []struct {
		name        string
		policy      string
		directive   string
		wantCode    int
		wantColumns string
		wantStderr  string
	}{
		{name: "no fallback written", wantCode: 2, wantColumns: "id", wantStderr: refusal},
		{name: "fallback error", policy: "  fallback: error\n", wantCode: 2, wantColumns: "id", wantStderr: refusal},
		{name: "fallback plain", policy: "  fallback: plain\n", wantCode: 0, wantColumns: "id,bio", wantStderr: "fallback=plain runs a plain ALTER TABLE"},
		{name: "the directive plain", directive: "-- +ptah online_ddl_fallback=plain\n", wantCode: 0, wantColumns: "id,bio", wantStderr: "fallback=plain runs a plain ALTER TABLE"},
	}
	scratch := newMySQLScratch(qt.New(t))
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, target := scratch.builtAs(c, "online_tls",
				"CREATE TABLE users (id INT PRIMARY KEY); INSERT INTO users VALUES (1),(2),(3),(4),(5),(6),(7),(8); ANALYZE TABLE users;")
			started := installOnlineDDLTool(c, "pt-online-schema-change")
			config := filepath.Join(c.TempDir(), "ptah.yaml")
			c.Assert(os.WriteFile(config, []byte(fmt.Sprintf("online_ddl:\n  tool: pt-osc\n  threshold_rows: 3\n%s", test.policy)), 0o600), qt.IsNil)
			dir := runnerMigrations(c, map[string]string{
				"0000000001_bio.up.sql":   "-- +ptah no_transaction\n" + test.directive + "ALTER TABLE users ADD COLUMN bio TEXT;\n",
				"0000000001_bio.down.sql": "ALTER TABLE users DROP COLUMN bio;\n",
			})

			got := migrationsUp(c, dir, target+"?tls=skip-verify", "--config", config)

			c.Assert(got.ExitCode, qt.Equals, test.wantCode, qt.Commentf("%s%s", got.Stdout, got.Stderr))
			c.Assert(got.Stderr, qt.Contains, test.wantStderr)
			c.Assert(got.Stderr, qt.Contains, "use gh-ost, which takes the TLS settings of the URL")
			c.Assert(columnsOf(c, mysqlServerAccount{admin: scratch.admin}, database, "users"), qt.Equals, test.wantColumns)
			_, err := os.Stat(started)
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

func TestOnlineDDLToolOutputE2E(t *testing.T) {
	scratch := newMySQLScratch(qt.New(t))
	tests := []struct {
		name       string
		flags      []string
		structured bool
	}{
		{name: "document", flags: []string{"--format=json"}},
		{name: "log records", structured: true, flags: []string{"--format=json", "--log-format", "json"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, target := scratch.builtAs(c, "online_output", "CREATE TABLE u (id INT PRIMARY KEY)")
			started := installOnlineDDLTool(c, "gh-ost")
			const directive = "-- +ptah no_transaction\n-- +ptah online_ddl_tool=ghost\n"
			dir := runnerMigrations(c, map[string]string{
				"0000000001_bio.up.sql":   directive + "ALTER /* large */ TABLE u ADD COLUMN bio TEXT;\n",
				"0000000001_bio.down.sql": directive + "ALTER TABLE /* large */ u ADD COLUMN note TEXT;\n",
			})
			up := migrationsUp(c, dir, target, test.flags...)
			checkToolDocument(c, up)
			statusArgs := []string{"migrations", "status", "--db-url", target, "--migrations-dir", dir}
			status := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: clirun.WithoutPtahVariables(os.Environ())}, append(statusArgs, test.flags...)...)
			c.Assert(status.ExitCode, qt.Equals, 0)
			c.Assert(json.Valid([]byte(status.Stdout)), qt.IsTrue)
			args := []string{"migrations", "down", "--db-url", target, "--migrations-dir", dir, "--target", "0", "--confirm"}
			down := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: clirun.WithoutPtahVariables(os.Environ())}, append(args, test.flags...)...)
			checkToolDocument(c, down)
			argv, err := os.ReadFile(started)
			c.Assert(err, qt.IsNil)
			c.Assert(string(argv), qt.Contains, "--table=u ")
			c.Assert(string(argv), qt.Contains, "--alter=ADD COLUMN note TEXT")
			checkToolRecords(c, up.Stderr, test.structured)
			checkToolRecords(c, down.Stderr, test.structured)
		})
	}
}

func checkToolDocument(c *qt.C, result clirun.Result) {
	c.Helper()
	c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s %s", result.Stdout, result.Stderr))
	c.Assert(json.Valid([]byte(result.Stdout)), qt.IsTrue, qt.Commentf("%s", result.Stdout))
	c.Assert(result.Stderr, qt.Contains, "tool-progress")
	c.Assert(result.Stderr, qt.Contains, "tool-diagnostic")
}

func checkToolRecords(c *qt.C, logs string, structured bool) {
	c.Helper()
	for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
		if strings.Contains(line, "tool-") {
			c.Assert(json.Valid([]byte(line)), qt.Equals, structured, qt.Commentf("%s", line))
		}
	}
}

func TestMigrationsUpRefreshesMySQLRowEstimate(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLScratch(c)
	database, target := scratch.builtAs(c, "online_count", "CREATE TABLE users (id INT AUTO_INCREMENT PRIMARY KEY,n INT); INSERT INTO users(n) VALUES (1),(2),(3),(4); ANALYZE TABLE users;")
	var cached int64
	c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME='users'", database).Scan(&cached), qt.IsNil)
	conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, database))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	for range 14 {
		_, err := conn.ExecContext(c.Context(), "INSERT INTO users(n) SELECT n FROM users")
		c.Assert(err, qt.IsNil)
	}
	started := installOnlineDDLTool(c, "gh-ost")
	config := filepath.Join(c.TempDir(), "ptah.yaml")
	c.Assert(os.WriteFile(config, []byte("online_ddl:\n  tool: ghost\n  threshold_rows: 1000\n  fallback: error\n"), 0o600), qt.IsNil)
	dir := runnerMigrations(c, map[string]string{
		"0000000001_bio.up.sql":   "-- +ptah no_transaction\nALTER TABLE users ADD COLUMN bio TEXT;\n",
		"0000000001_bio.down.sql": "ALTER TABLE users DROP COLUMN bio;\n",
	})
	got := migrationsUp(c, dir, target, "--config", config)
	c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%s%s", got.Stdout, got.Stderr))
	_, err = os.Stat(started)
	c.Assert(err, qt.IsNil, qt.Commentf("cached rows %d", cached))
}

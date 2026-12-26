//go:build integration && !windows

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// installOnlineDDLTool puts a program called name first on PATH, which writes
// the file it returns when something starts it.
func installOnlineDDLTool(c *qt.C, name string) string {
	c.Helper()
	dir := c.TempDir()
	started := filepath.Join(dir, "started")
	program := filepath.Join(dir, name)
	c.Assert(os.WriteFile(program, []byte("#!/bin/sh\necho \"$@\" > '"+started+"'\n"), 0o600), qt.IsNil)
	c.Assert(os.Chmod(program, 0o700), qt.IsNil) // #nosec G302 -- the program has to be executable
	c.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return started
}

// A row threshold keeps a plain ALTER TABLE away from a large table. The address
// demands TLS, which pt-online-schema-change cannot be given, so the run stops
// before the tool and before the table, unless the policy says plain.
func TestMigrationsUpThresholdRoutingUnderTLSE2E(t *testing.T) {
	const refusal = "the database URL demands TLS, with ssl-ca or tls, and Ptah has no TLS setting to give pt-online-schema-change"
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

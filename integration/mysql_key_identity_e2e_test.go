//go:build integration

package integration_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

func TestMySQLUniqueKeyPlanRatingE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLScratch(c)
	_, target := scratch.builtAs(c, "unique_plan", "CREATE TABLE u (id int PRIMARY KEY, email varchar(100) NOT NULL, UNIQUE KEY u_email (email), KEY k2 (email,id))")
	dir := c.TempDir()
	file := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(file, []byte("CREATE TABLE u (id int PRIMARY KEY, email varchar(100) NOT NULL, KEY k2 (email,id));"), 0o600), qt.IsNil)
	path := filepath.Join(dir, "plan.json")
	opts := clirun.Options{Dir: dir, Env: clirun.WithoutPtahVariables(os.Environ()), Stdin: "NO\n"}
	planned := clirun.Run(c, clirun.Ptah, opts, "schema", "plan", "--db-url", target, "--schema-file", file, "--output", path)
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("%s", planned.Stderr))
	raw, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	var plan struct {
		Destructive bool `json:"destructive"`
	}
	c.Assert(json.Unmarshal(raw, &plan), qt.IsNil)
	c.Check(plan.Destructive, qt.IsTrue, qt.Commentf("%s", raw))
	prompt := clirun.Run(c, clirun.Ptah, opts, "schema", "apply", "--db-url", target, "--schema-file", file)
	c.Check(prompt.Stdout, qt.Contains, "Plan rating: destructive", qt.Commentf("%s", prompt.Stderr))
	gate := clirun.Run(c, clirun.Ptah, opts, "migrations", "plan", "--db-url", target, "--schema-file", file, "--check-destructive")
	c.Assert(gate.ExitCode, qt.Equals, 2, qt.Commentf("%s %s", gate.Stdout, gate.Stderr))
	c.Assert(gate.Stderr, qt.Contains, "destructive")
}

func recordMySQLTag(c *qt.C, target, name, version string) clirun.Result {
	c.Helper()
	return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Env: clirun.WithoutPtahVariables(os.Environ())}, "migrations", "tag", name, "--db-url", target, "--version", version)
}

func TestMySQLMigrationTagSpellingE2E(t *testing.T) {
	scratch := newMySQLScratch(qt.New(t))
	tests := []struct{ name, first, second string }{
		{name: "case", first: "Release", second: "release"},
		{name: "accent", first: "café", second: "cafe"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, target := scratch.database(c, "tag_spelling")
			table := "`" + db + "`.ptah_migration_tags"
			first := recordMySQLTag(c, target, test.first, "2")
			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("%s", first.Stderr))
			second := recordMySQLTag(c, target, test.second, "1")
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("%s", second.Stderr))
			var version int
			c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT version FROM "+table+" WHERE tag = ?", test.first).Scan(&version), qt.IsNil)
			c.Assert(version, qt.Equals, 2)
			c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT version FROM "+table+" WHERE tag = ?", test.second).Scan(&version), qt.IsNil)
			c.Assert(version, qt.Equals, 1)
		})
	}
}

func TestMySQLMigrationTagCollisionE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLScratch(c)
	db, target := scratch.database(c, "tag_collision")
	table := "`" + db + "`.ptah_migration_tags"
	_, err := scratch.admin.ExecContext(c.Context(), "CREATE TABLE "+table+" (tag VARCHAR(255) COLLATE utf8mb4_general_ci PRIMARY KEY, version BIGINT NOT NULL, recorded_at TIMESTAMP NOT NULL) CHARACTER SET utf8mb4")
	c.Assert(err, qt.IsNil)
	first := recordMySQLTag(c, target, "Release", "2")
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("%s", first.Stderr))
	second := recordMySQLTag(c, target, "release", "1")
	c.Assert(second.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(second.Stderr, qt.Contains, "collation")
	var version int
	c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT version FROM "+table+" WHERE tag = 'Release'").Scan(&version), qt.IsNil)
	c.Assert(version, qt.Equals, 2)
}

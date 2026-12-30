//go:build integration

package integration_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

func TestPostgreSQLInspectSQLArchiveRoundTripE2E(t *testing.T) {
	c := qt.New(t)
	database := historyDatabase(c,
		"CREATE TABLE users (id integer PRIMARY KEY, last_order integer)",
		"CREATE TABLE orders (id integer PRIMARY KEY, user_id integer REFERENCES users(id))",
		"ALTER TABLE users ADD CONSTRAINT fk_order FOREIGN KEY (last_order) REFERENCES orders(id)",
		"COMMENT ON TABLE orders IS 'orders in progress'",
		"ALTER TABLE orders ENABLE ROW LEVEL SECURITY",
	)
	for _, mode := range []string{"native", "compat", "type"} {
		t.Run(mode, func(t *testing.T) {
			c := qt.New(t)
			source := exportArchive(c, database, mode)
			drift := historyDrift(c, database, source)
			c.Assert(drift.ExitCode, qt.Equals, 0, qt.Commentf("%s %s", drift.Stdout, drift.Stderr))
			c.Assert(drift.Stdout, qt.Contains, "No schema drift detected")
		})
	}
}

func exportArchive(c *qt.C, database, mode string) string {
	c.Helper()
	dir := c.TempDir()
	root := filepath.Join(dir, "out")
	source := filepath.Join(root, "main.sql")
	if mode == "compat" {
		export := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "inspect", "--url", database, "--format", `{{ sql . | split | write "out" }}`)
		c.Assert(export.ExitCode, qt.Equals, 0, qt.Commentf("%s", export.Stderr))
	} else {
		args := []string{"schema", "inspect", "--db-url", database, "--format", "sql", "--out-dir", root}
		if mode == "type" {
			args = append(args, "--split", "type")
			source = root
		}
		export := runPtahIn(c, args...)
		c.Assert(export.ExitCode, qt.Equals, 0, qt.Commentf("%s", export.Stderr))
	}
	return source
}

//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// The HCL expression can carry the direction of a key. The same key already
// stored in SQLite needs no rebuild, but changing its direction does.
func TestSQLiteIndexExpressionDirectionE2E(t *testing.T) {
	c := qt.New(t)
	_, url := sqliteCollationDatabase(c, c.TempDir(), "CREATE TABLE t (x INTEGER NOT NULL); CREATE INDEX i ON t (ifnull(x, 0) DESC);")
	for _, test := range []struct{ name, expr, want string }{
		{"descending", "ifnull(x, 0) DESC", "Schema is synced"},
		{"ascending", "ifnull(x, 0)", "DROP INDEX"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			file := writeDeclaredSchemaFile(c, "schema.hcl", `table "t" {
  column "x" { type = integer }
  index "i" {
    on { expr = "`+test.expr+`" }
  }
}
`)

			plan := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--dry-run")

			c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
			c.Assert(plan.Stdout, qt.Contains, test.want, historyComment(plan))
		})
	}
}

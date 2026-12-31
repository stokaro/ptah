//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// primaryKeyReplacements are ALTER TABLE clauses, by the engine of
// [uniqueEngines] that runs them, over a table a with a key on id and a column
// b. Each drops the key, most of them after the clause that adds another.
var primaryKeyReplacements = map[string][]string{
	"PostgreSQL": {
		"ADD COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey",
		"ADD PRIMARY KEY (b), DROP CONSTRAINT a_pkey",
		"ADD CONSTRAINT a_pkey PRIMARY KEY (b), DROP CONSTRAINT a_pkey",
		"ADD COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey, ALTER COLUMN id DROP NOT NULL",
		"DROP CONSTRAINT a_pkey, ADD CONSTRAINT p2 PRIMARY KEY (b), DROP CONSTRAINT IF EXISTS p2",
	},
	"MySQL": {
		"ADD COLUMN c int PRIMARY KEY, DROP PRIMARY KEY",
		"ADD PRIMARY KEY (b), DROP PRIMARY KEY",
		"MODIFY b int PRIMARY KEY, DROP PRIMARY KEY",
		"MODIFY id bigint, DROP PRIMARY KEY",
	},
	"MariaDB": {
		"ADD COLUMN c int PRIMARY KEY, DROP PRIMARY KEY",
		"MODIFY id bigint PRIMARY KEY, DROP PRIMARY KEY",
	},
}

// TestSchemaApplyPrimaryKeyReplacedInOneStatementE2E lets the server run a file
// with one of primaryKeyReplacements, and plans the same file. The server drops
// the old key first and holds the new one, so the plan is empty: a read in the
// order written has the new key refused or dropped.
func TestSchemaApplyPrimaryKeyReplacedInOneStatementE2E(t *testing.T) {
	for _, engine := range uniqueEngines {
		for _, alter := range primaryKeyReplacements[engine.name] {
			t.Run(engine.name+"/"+alter, func(t *testing.T) {
				c := qt.New(t)
				sql := "CREATE TABLE a (id int PRIMARY KEY, b int NOT NULL);\nALTER TABLE a " + alter + ";\n"
				url := engine.builtDB(c, sql)

				plan := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writeKeyFile(c, sql), "--dry-run")

				c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
				c.Assert(plan.Stdout, qt.Contains, "Schema is synced", historyComment(plan))
			})
		}
	}
}

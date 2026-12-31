//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// primaryKeyReplacements are ALTER TABLE clauses, by the engine of
// [uniqueEngines] that runs them, over the table a of
// [replacedPrimaryKeyTable]. Each drops the primary key, after the clause that
// adds another or after drops of other constraints and columns.
var primaryKeyReplacements = map[string][]string{
	"PostgreSQL": {
		"ADD COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey",
		"ADD PRIMARY KEY (b), DROP CONSTRAINT a_pkey",
		"ADD CONSTRAINT a_pkey PRIMARY KEY (b), DROP CONSTRAINT a_pkey",
		"ADD COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey, ALTER COLUMN id DROP NOT NULL",
		"DROP CONSTRAINT a_pkey, ADD CONSTRAINT p2 PRIMARY KEY (b), DROP CONSTRAINT IF EXISTS p2",
		"DROP CONSTRAINT fk, DROP COLUMN x, DROP CONSTRAINT a_pkey, ADD PRIMARY KEY (b)",
		"DROP CONSTRAINT u, DROP CONSTRAINT ck, DROP COLUMN y, DROP CONSTRAINT a_pkey",
		"ALTER COLUMN y DROP DEFAULT, DROP CONSTRAINT u, DROP CONSTRAINT ck, DROP COLUMN y, DROP CONSTRAINT a_pkey",
	},
	"MySQL": {
		"ADD COLUMN c int PRIMARY KEY, DROP PRIMARY KEY",
		"ADD PRIMARY KEY (b), DROP PRIMARY KEY",
		"MODIFY b int PRIMARY KEY, DROP PRIMARY KEY",
		"MODIFY id bigint, DROP PRIMARY KEY",
		"DROP INDEX u, DROP CONSTRAINT ck, DROP COLUMN y, DROP PRIMARY KEY, ADD PRIMARY KEY (b)",
		"DROP FOREIGN KEY fk, DROP INDEX fk, DROP COLUMN x, DROP PRIMARY KEY",
	},
	"MariaDB": {
		"ADD COLUMN c int PRIMARY KEY, DROP PRIMARY KEY",
		"MODIFY id bigint PRIMARY KEY, DROP PRIMARY KEY",
		"DROP INDEX u, DROP CONSTRAINT ck, DROP COLUMN y, DROP PRIMARY KEY, ADD PRIMARY KEY (b)",
		"DROP FOREIGN KEY fk, DROP INDEX fk, DROP COLUMN x, DROP PRIMARY KEY",
		"ADD COLUMN c int DEFAULT 1, ALTER COLUMN c DROP DEFAULT, DROP PRIMARY KEY",
	},
}

// replacedPrimaryKeyTable declares the table a with a primary key on id, a
// foreign key on x, and a UNIQUE and a CHECK on y.
const replacedPrimaryKeyTable = "CREATE TABLE p (id int PRIMARY KEY);\n" +
	"CREATE TABLE a (id int PRIMARY KEY, b int NOT NULL, x int, y int DEFAULT 1, " +
	"CONSTRAINT fk FOREIGN KEY (x) REFERENCES p (id), CONSTRAINT u UNIQUE (y), CONSTRAINT ck CHECK (y > 0));\n"

// TestSchemaApplyPrimaryKeyReplacedInOneStatementE2E lets the server run a file
// with one of primaryKeyReplacements, and plans the same file. The server drops
// the old key first and holds the new one, so the plan is empty: a read in the
// order written has the new key refused or dropped.
func TestSchemaApplyPrimaryKeyReplacedInOneStatementE2E(t *testing.T) {
	for _, engine := range uniqueEngines {
		for _, alter := range primaryKeyReplacements[engine.name] {
			t.Run(engine.name+"/"+alter, func(t *testing.T) {
				c := qt.New(t)
				sql := replacedPrimaryKeyTable + "ALTER TABLE a " + alter + ";\n"
				url := engine.builtDB(c, sql)

				plan := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writeKeyFile(c, sql), "--dry-run")

				c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
				c.Assert(plan.Stdout, qt.Contains, "Schema is synced", historyComment(plan))
			})
		}
	}
}

//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// orderedTriggers creates three BEFORE INSERT triggers on one table that run
// in the order tr_b, tr_c, tr_a, which is not the order they are created in.
var orderedTriggers = []string{
	"CREATE TABLE t (id int PRIMARY KEY, n int)",
	"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1",
	"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW PRECEDES tr_a SET NEW.n = 2",
	"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_b SET NEW.n = 3",
}

// TestSchemaApplyKeepsTheTriggerOrderE2E creates triggers whose run order is
// not their creation order, applies them from a read of the source, and plans
// again. The target runs them in the order the source does. Created in name
// order without FOLLOWS, they ran tr_a, tr_b, tr_c, and the next plan reported
// nothing.
func TestSchemaApplyKeepsTheTriggerOrderE2E(t *testing.T) {
	tests := []struct {
		name   string
		target []string
	}{
		{name: "into an empty database", target: []string{"CREATE TABLE t (id int PRIMARY KEY, n int)"}},
		{name: "over the creation order", target: []string{
			"CREATE TABLE t (id int PRIMARY KEY, n int)",
			"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1",
			"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 2",
			"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 3",
		}},
		{name: "over a changed first trigger", target: []string{
			"CREATE TABLE t (id int PRIMARY KEY, n int)",
			"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1",
			"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW PRECEDES tr_a SET NEW.n = 20",
			"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_b SET NEW.n = 3",
		}},
	}
	for _, engine := range storedValueEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				_, source := scratch.builtOneByOne(c, "tosource", orderedTriggers...)
				targetName, target := scratch.builtOneByOne(c, "totarget", test.target...)

				applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--dry-run")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "FOR EACH ROW FOLLOWS `tr_c`", historyComment(applied))
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
				c.Assert(scratch.triggerOrder(c, targetName), qt.DeepEquals, []string{"tr_b", "tr_c", "tr_a"})
			})
		}
	}
}

// TestMigrationRollbackRestoresTheTriggerOrderE2E generates a migration that
// changes the body of the trigger that runs first, from a schema file that
// states no order, and rolls it back. The change creates the trigger again,
// which puts it after the others; the rollback puts the order the database had
// back. Without the rollback creating the later triggers again, each after
// the one before it, the restored trigger stayed last.
func TestMigrationRollbackRestoresTheTriggerOrderE2E(t *testing.T) {
	const changed = "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
		"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1;\n" +
		"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 20;\n" +
		"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 3;\n"
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			database, url := scratch.builtOneByOne(c, "rollback", orderedTriggers...)
			dir := c.TempDir()
			generated := runPtahIn(c, "migrations", "generate", "--db-url", url, "--schema-file", quotedTextSchemaFile(c, changed),
				"--migrations-dir", dir, "--name", "change_first")
			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			up := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir, "--allow-destructive")
			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))

			down := runPtahIn(c, "migrations", "down", "--db-url", url, "--migrations-dir", dir, "--target", "0", "--confirm")

			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			c.Assert(scratch.triggerOrder(c, database), qt.DeepEquals, []string{"tr_b", "tr_c", "tr_a"})
		})
	}
}

// triggerOrder answers the triggers of database in the order the server runs
// them.
func (s mysqlScratch) triggerOrder(c *qt.C, database string) []string {
	c.Helper()
	rows, err := s.admin.QueryContext(c.Context(),
		"SELECT TRIGGER_NAME FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = ? ORDER BY ACTION_ORDER", database)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var names []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}

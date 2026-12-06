//go:build integration

package integration_test

import (
	"slices"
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

// TestSchemaInspectSQLReappliesTheTriggerOrderE2E inspects a database whose
// triggers run in another order than they were created in, as SQL, and
// applies that SQL to an empty database twice. The SQL states the order with
// FOLLOWS, and the second apply is synced. Left in the body, the clause was
// compared with a body the server reports without it, and every run created
// tr_c and tr_a again.
func TestSchemaInspectSQLReappliesTheTriggerOrderE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			_, source := scratch.builtOneByOne(c, "inspectsource", orderedTriggers...)
			targetName, target := scratch.builtOneByOne(c, "inspecttarget")

			inspected := runPtahIn(c, "schema", "inspect", "--db-url", source, "--format", "sql")
			schema := quotedTextSchemaFile(c, inspected.Stdout)
			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Contains, "FOLLOWS `tr_c`", historyComment(inspected))
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(scratch.triggerOrder(c, targetName), qt.DeepEquals, []string{"tr_b", "tr_c", "tr_a"})
		})
	}
}

// TestSchemaApplyFollowsATriggerInScopeE2E applies triggers tr_a, tr_x and
// tr_b, which run in that order on the source, to a target that holds only
// tr_b, under a selection. The plan creates tr_b again after tr_a, so it
// writes FOLLOWS for it. Where the selection leaves tr_x out, tr_b follows
// tr_a: FOLLOWS tr_x is refused with Error 3011 on MySQL and 4031 on MariaDB
// after the plan has dropped tr_b, which loses it. Where the selection keeps
// tr_x, tr_b follows it.
func TestSchemaApplyFollowsATriggerInScopeE2E(t *testing.T) {
	tests := []struct {
		name    string
		scope   []string
		follows string
		want    []string
	}{
		{name: "exclude", scope: []string{"--exclude", "t.tr_x[type=trigger]"}, follows: "FOLLOWS `tr_a`", want: []string{"tr_a", "tr_b"}},
		{name: "include", scope: []string{"--include", "t"}, follows: "FOLLOWS `tr_x`", want: []string{"tr_a", "tr_x", "tr_b"}},
	}
	source := []string{
		"CREATE TABLE t (id int PRIMARY KEY, n int)",
		"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1",
		"CREATE TRIGGER tr_x BEFORE INSERT ON t FOR EACH ROW SET NEW.n = NEW.n + 10",
		"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = NEW.n * 2",
	}
	for _, engine := range storedValueEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				_, sourceURL := scratch.builtOneByOne(c, "scopesource", source...)
				targetName, target := scratch.builtOneByOne(c, "scopetarget",
					"CREATE TABLE t (id int PRIMARY KEY, n int)",
					"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = NEW.n * 2",
				)
				apply := append([]string{"schema", "apply", "--db-url", target, "--to", sourceURL}, test.scope...)

				applied := runPtahIn(c, slices.Concat(apply, []string{"--auto-approve"})...)
				planned := runPtahIn(c, slices.Concat(apply, []string{"--dry-run"})...)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, test.follows, historyComment(applied))
				c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
				c.Assert(scratch.triggerOrder(c, targetName), qt.DeepEquals, test.want)
			})
		}
	}
}

// TestMigrationRollbackRestoresTheTriggerOrderE2E generates a migration that
// changes the body of the trigger that runs first, from a schema file that
// states no order, applies it and rolls it back. Each direction creates that
// trigger again, which puts it after the others, and creates the later
// triggers again, each after the one before it, so the order the database had
// holds after both. Without the rollback doing so, the restored trigger stayed
// last.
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
			c.Assert(scratch.triggerOrder(c, database), qt.DeepEquals, []string{"tr_b", "tr_c", "tr_a"})

			down := runPtahIn(c, "migrations", "down", "--db-url", url, "--migrations-dir", dir, "--target", "0", "--confirm")

			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			c.Assert(scratch.triggerOrder(c, database), qt.DeepEquals, []string{"tr_b", "tr_c", "tr_a"})
		})
	}
}

// TestSchemaApplyKeepsTheHeldOrderOfAnUnorderedGroupE2E applies a schema file
// that states no trigger order over a database that runs its triggers tr_b,
// tr_c, tr_a, and plans again. Where the file changes a trigger's body, the
// plan creates it again and creates the triggers after it again, each after
// the one before it, so the database keeps its order; a trigger the database
// does not hold comes last. Created again without FOLLOWS, a changed tr_b
// moved to the end of the group on MySQL 26.10 and MariaDB 12.3, and the next
// plan reported nothing.
func TestSchemaApplyKeepsTheHeldOrderOfAnUnorderedGroupE2E(t *testing.T) {
	tests := []struct {
		name string
		file string
		want []string
	}{
		{
			name: "the first trigger changed",
			file: "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
				"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1;\n" +
				"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 20;\n" +
				"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 3;\n",
			want: []string{"tr_b", "tr_c", "tr_a"},
		},
		{
			name: "the middle trigger changed and one added first",
			file: "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
				"CREATE TRIGGER tr_new BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 9;\n" +
				"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1;\n" +
				"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 2;\n" +
				"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 30;\n",
			want: []string{"tr_b", "tr_c", "tr_a", "tr_new"},
		},
	}
	for _, engine := range storedValueEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				database, target := scratch.builtOneByOne(c, "heldorder", orderedTriggers...)
				file := quotedTextSchemaFile(c, test.file)

				applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
				c.Assert(scratch.triggerOrder(c, database), qt.DeepEquals, test.want)
			})
		}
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

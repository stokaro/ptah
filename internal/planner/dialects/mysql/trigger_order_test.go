package mysql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
)

// orderedTrigger is a BEFORE INSERT trigger on t that runs after follows.
func orderedTrigger(name, follows, body string) schemamodel.Trigger {
	return schemamodel.Trigger{Name: name, Table: "t", Timing: "BEFORE", Event: "INSERT", Body: body, Follows: follows}
}

// TestPlanner_TriggerOrder_CreatesEachTriggerAfterTheOneItFollows pins that
// the trigger block creates a trigger after the trigger it follows, whatever
// order the comparison reports them in. The server refuses FOLLOWS naming a
// trigger that does not exist, and runs a trigger created without it after
// every other trigger of its group, so a trigger created before the one it
// follows is refused or runs out of place.
func TestPlanner_TriggerOrder_CreatesEachTriggerAfterTheOneItFollows(t *testing.T) {
	modified := func(trigger schemamodel.Trigger, change string) difftypes.TriggerDiff {
		return difftypes.TriggerDiff{
			TriggerName: trigger.Name, TableName: trigger.Table,
			Changes: map[string]string{change: "x"}, Desired: trigger,
		}
	}
	tests := []struct {
		name    string
		dialect string
		diff    *difftypes.SchemaDiff
		want    string
	}{
		{
			name:    "MySQL creates a group again from its first trigger on",
			dialect: platform.MySQL,
			diff: &difftypes.SchemaDiff{TriggersModified: []difftypes.TriggerDiff{
				modified(orderedTrigger("tr_a", "tr_c", "SET NEW.n = 1"), "order"),
				modified(orderedTrigger("tr_c", "tr_b", "SET NEW.n = 3"), "order"),
				modified(orderedTrigger("tr_b", "", "SET NEW.n = 20"), "body"),
			}},
			want: "LOCK TABLES t WRITE;\n" +
				"DROP TRIGGER IF EXISTS tr_b;\n" +
				"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 20;\n" +
				"DROP TRIGGER IF EXISTS tr_c;\n" +
				"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_b SET NEW.n = 3;\n" +
				"DROP TRIGGER IF EXISTS tr_a;\n" +
				"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_c SET NEW.n = 1;\n" +
				"UNLOCK TABLES;",
		},
		{
			name:    "MariaDB creates a new trigger after the replaced trigger it follows",
			dialect: platform.MariaDB,
			diff: &difftypes.SchemaDiff{
				TriggersAdded: []difftypes.TriggerRef{{
					TriggerName: "tr_new", TableName: "t", Desired: orderedTrigger("tr_new", "tr_b", "SET NEW.n = 4"),
				}},
				TriggersModified: []difftypes.TriggerDiff{modified(orderedTrigger("tr_b", "", "SET NEW.n = 20"), "body")},
			},
			want: "LOCK TABLES t WRITE;\n" +
				"CREATE OR REPLACE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 20;\n" +
				"CREATE TRIGGER tr_new BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_b SET NEW.n = 4;\n" +
				"UNLOCK TABLES;",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(planStatementsSQL(c, test.diff, test.dialect), qt.Equals, test.want)
		})
	}
}

// TestPlanner_TriggerOrder_MovesEachTriggerAfterTheOneItFollows pins the order
// of triggers that take the name of a trigger the block drops, as when they
// move to another table. They are created after the drops, and each after the
// trigger it follows: FOLLOWS naming a trigger not created yet is refused with
// Error 3011.
func TestPlanner_TriggerOrder_MovesEachTriggerAfterTheOneItFollows(t *testing.T) {
	c := qt.New(t)
	moved := func(name, follows string) difftypes.TriggerRef {
		trigger := orderedTrigger(name, follows, "SET NEW.n = 1")
		return difftypes.TriggerRef{TriggerName: name, TableName: trigger.Table, Desired: trigger}
	}
	diff := &difftypes.SchemaDiff{
		TriggersAdded: []difftypes.TriggerRef{moved("tr_c", "tr_b"), moved("tr_b", "")},
		TriggersRemoved: []difftypes.TriggerRef{
			{TriggerName: "tr_b", TableName: "u"},
			{TriggerName: "tr_c", TableName: "u"},
		},
	}

	c.Assert(planStatementsSQL(c, diff, platform.MySQL), qt.Equals, "DROP TRIGGER IF EXISTS tr_b;\n"+
		"DROP TRIGGER IF EXISTS tr_c;\n"+
		"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1;\n"+
		"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_b SET NEW.n = 1;")
}

// TestPlanner_TriggerOrder_KeysAGroupByTheTableIdentity pins that a trigger on
// `app.t` and one on `t`, where the connection's database is app, run in one
// group. tr_new follows tr_b, whose body changes, so it is created after
// tr_b is created again. Keyed by the table as spelled, the two were two
// groups, and tr_new was created before tr_b moved after it.
func TestPlanner_TriggerOrder_KeysAGroupByTheTableIdentity(t *testing.T) {
	c := qt.New(t)
	semantics := identifier.ForDialect(platform.MySQL)
	semantics.DefaultSchema = "app"
	added := orderedTrigger("tr_new", "tr_b", "SET NEW.n = 4")
	added.Table = "app.t"
	diff := &difftypes.SchemaDiff{
		IdentifierSemantics: &semantics,
		TriggersAdded:       []difftypes.TriggerRef{{TriggerName: "tr_new", TableName: "app.t", Desired: added}},
		TriggersModified: []difftypes.TriggerDiff{{
			TriggerName: "tr_b", TableName: "t", Changes: map[string]string{"body": "x"},
			Desired: orderedTrigger("tr_b", "", "SET NEW.n = 20"),
		}},
	}

	c.Assert(planStatementsSQL(c, diff, platform.MySQL), qt.Equals, "LOCK TABLES t WRITE;\n"+
		"DROP TRIGGER IF EXISTS tr_b;\n"+
		"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 20;\n"+
		"CREATE TRIGGER app.tr_new BEFORE INSERT ON app.t FOR EACH ROW FOLLOWS tr_b SET NEW.n = 4;\n"+
		"UNLOCK TABLES;")
}

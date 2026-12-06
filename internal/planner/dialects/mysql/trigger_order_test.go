package mysql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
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

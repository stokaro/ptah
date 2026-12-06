package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// orderedDeclaration declares three BEFORE INSERT triggers on t that run
// tr_b, tr_c, tr_a, with tr_b's body as body.
func orderedDeclaration(body string) *schemamodel.Database {
	return &schemamodel.Database{Triggers: []schemamodel.Trigger{
		{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 1", Follows: "tr_c"},
		{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: body},
		{Name: "tr_c", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 3", Follows: "tr_b"},
	}}
}

// readTriggers is the three triggers of orderedDeclaration read from a
// database that runs them in the order first, second, third.
func readTriggers(first, second, third string) *catalog.Database {
	bodies := map[string]string{"tr_a": "SET NEW.n = 1", "tr_b": "SET NEW.n = 2", "tr_c": "SET NEW.n = 3"}
	read := func(name, follows string) catalog.Trigger {
		return catalog.Trigger{Name: name, Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: bodies[name], Follows: follows}
	}
	return &catalog.Database{Triggers: []catalog.Trigger{read(first, ""), read(second, first), read(third, second)}}
}

// triggerChanges is each modified trigger's name and changes.
func triggerChanges(diff *difftypes.SchemaDiff) map[string]map[string]string {
	changes := make(map[string]map[string]string, len(diff.TriggersModified))
	for _, modified := range diff.TriggersModified {
		changes[modified.TriggerName] = modified.Changes
	}
	return changes
}

// TestTriggersWithDialect_ComparesTheTriggerOrder pins that a MySQL-family
// trigger that runs after another trigger than the declared one is a change,
// and that every trigger after one the plan creates again is created again
// too, since a created trigger runs after all of its group. PostgreSQL has no
// order and is the control.
func TestTriggersWithDialect_ComparesTheTriggerOrder(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		body     string
		database *catalog.Database
		want     map[string]map[string]string
	}{
		{
			name: "the same order", dialect: "mysql", body: "SET NEW.n = 2",
			database: readTriggers("tr_b", "tr_c", "tr_a"), want: make(map[string]map[string]string),
		},
		{
			name: "another order", dialect: "mysql", body: "SET NEW.n = 2",
			database: readTriggers("tr_a", "tr_b", "tr_c"),
			want:     map[string]map[string]string{"tr_a": {"follows": " -> tr_c"}},
		},
		{
			name: "the first trigger changed", dialect: "mariadb", body: "SET NEW.n = 20",
			database: readTriggers("tr_b", "tr_c", "tr_a"),
			want: map[string]map[string]string{
				"tr_b": {"body": "SET NEW.n = 2 -> SET NEW.n = 20"},
				"tr_c": {"order": "runs after tr_b, which the plan creates again"},
				"tr_a": {"order": "runs after tr_c, which the plan creates again"},
			},
		},
		{
			name: "no order on postgres", dialect: "postgres", body: "SET NEW.n = 20",
			database: readTriggers("tr_a", "tr_b", "tr_c"),
			want:     map[string]map[string]string{"tr_b": {"body": "SET NEW.n = 2 -> SET NEW.n = 20"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}

			compare.TriggersWithDialect(orderedDeclaration(test.body), test.database, diff, test.dialect)

			c.Assert(triggerChanges(diff), qt.DeepEquals, test.want)
			c.Assert(diff.TriggersAdded, qt.HasLen, 0)
			c.Assert(diff.TriggersRemoved, qt.HasLen, 0)
		})
	}
}

// TestTriggersWithDialect_FollowsOnlyADeclaredTrigger pins that a declared
// Follows naming a trigger the schema does not declare is neither compared nor
// written. A plan that writes it drops the trigger and then fails to create it
// again, with Error 3011 on MySQL 26.10 and Error 4031 on MariaDB 12.3.
func TestTriggersWithDialect_FollowsOnlyADeclaredTrigger(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Triggers: []schemamodel.Trigger{
		{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 1"},
		{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 2", Follows: "tr_x"},
		{Name: "tr_c", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 3", Follows: "tr_gone"},
	}}
	database := &catalog.Database{Triggers: []catalog.Trigger{
		{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.n = 1"},
		{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.n = 2", Follows: "tr_a"},
		{Name: "tr_x", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.n = 9", Follows: "tr_b"},
	}}
	diff := &difftypes.SchemaDiff{}

	compare.TriggersWithDialect(desired, database, diff, "mysql")

	c.Assert(triggerChanges(diff), qt.DeepEquals, make(map[string]map[string]string))
	c.Assert(diff.TriggersAdded, qt.HasLen, 1)
	c.Assert(diff.TriggersAdded[0].Desired.Follows, qt.Equals, "")
	c.Assert(desired.Triggers[2].Follows, qt.Equals, "tr_gone")
}

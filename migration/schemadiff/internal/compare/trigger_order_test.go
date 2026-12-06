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

// unorderedDeclaration declares the triggers of orderedDeclaration, with
// tr_b's body as body, and states no order.
func unorderedDeclaration(body string) *schemamodel.Database {
	return &schemamodel.Database{Triggers: []schemamodel.Trigger{
		{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 1"},
		{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: body},
		{Name: "tr_c", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 3"},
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
// again, with Error 3011 on MySQL 26.10 and Error 4031 on MariaDB 12.3. The
// group then states no order, so it keeps the target's, and tr_c, which the
// target does not hold, follows the last trigger the target holds that the
// schema declares.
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
	c.Assert(diff.TriggersAdded[0].Desired.Follows, qt.Equals, "tr_b")
	c.Assert(desired.Triggers[2].Follows, qt.Equals, "tr_gone")
}

// TestTriggersWithDialect_KeepsTheHeldOrderOfAnUnorderedGroup pins that a
// group whose declaration states no order keeps the order the target runs it
// in. A trigger the plan creates again runs after every trigger of its group,
// so the triggers after it are created again, each after the one before it.
// Without that, a changed tr_b moved to the end of the group on MySQL 26.10
// and MariaDB 12.3, and the next plan reported nothing. A trigger that the
// target holds after the one it follows, and that does not change, is
// compared as in place.
func TestTriggersWithDialect_KeepsTheHeldOrderOfAnUnorderedGroup(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		body     string
		database *catalog.Database
		want     map[string]map[string]string
	}{
		{
			name: "nothing changed", dialect: "mysql", body: "SET NEW.n = 2",
			database: readTriggers("tr_b", "tr_c", "tr_a"), want: make(map[string]map[string]string),
		},
		{
			name: "the first trigger changed", dialect: "mysql", body: "SET NEW.n = 20",
			database: readTriggers("tr_b", "tr_c", "tr_a"),
			want: map[string]map[string]string{
				"tr_b": {"body": "SET NEW.n = 2 -> SET NEW.n = 20"},
				"tr_c": {"order": "runs after tr_b, which the plan creates again"},
				"tr_a": {"order": "runs after tr_c, which the plan creates again"},
			},
		},
		{
			name: "the last trigger changed", dialect: "mariadb", body: "SET NEW.n = 20",
			database: readTriggers("tr_a", "tr_c", "tr_b"),
			want:     map[string]map[string]string{"tr_b": {"body": "SET NEW.n = 2 -> SET NEW.n = 20"}},
		},
		{
			name: "no order on postgres", dialect: "postgres", body: "SET NEW.n = 20",
			database: readTriggers("tr_b", "tr_c", "tr_a"),
			want:     map[string]map[string]string{"tr_b": {"body": "SET NEW.n = 2 -> SET NEW.n = 20"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}

			compare.TriggersWithDialect(unorderedDeclaration(test.body), test.database, diff, test.dialect)

			c.Assert(triggerChanges(diff), qt.DeepEquals, test.want)
			c.Assert(diff.TriggersAdded, qt.HasLen, 0)
			c.Assert(diff.TriggersRemoved, qt.HasLen, 0)
		})
	}
}

// TestTriggersWithDialect_PlacesAnAddedTriggerAfterTheHeldOnes pins where a
// trigger the target does not hold goes in a group that states no order:
// after the triggers the target holds, wherever the schema declares it, as
// the server places a trigger created without FOLLOWS. Left without an order
// and declared first, it led the group's order, so the plan created every
// held trigger again after it.
func TestTriggersWithDialect_PlacesAnAddedTriggerAfterTheHeldOnes(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Triggers: []schemamodel.Trigger{
		{Name: "tr_new", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 9"},
		{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 1"},
		{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 2"},
		{Name: "tr_c", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 3"},
	}}
	diff := &difftypes.SchemaDiff{}

	compare.TriggersWithDialect(desired, readTriggers("tr_b", "tr_c", "tr_a"), diff, "mysql")

	c.Assert(triggerChanges(diff), qt.DeepEquals, make(map[string]map[string]string))
	c.Assert(diff.TriggersAdded, qt.HasLen, 1)
	c.Assert(diff.TriggersAdded[0].Desired.Follows, qt.Equals, "tr_a")
	c.Assert(desired.Triggers[0].Follows, qt.Equals, "")
}

// TestTriggersWithDialect_TheHeldOrderIsNoChange pins that a trigger of a
// group that states no order is not created again because the trigger the
// target runs it after is one the plan drops. The target runs tr_a, tr_x,
// tr_b, and the schema declares tr_a and tr_b: once tr_x is dropped, tr_b runs
// after tr_a, which is the order the target holds.
func TestTriggersWithDialect_TheHeldOrderIsNoChange(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Triggers: []schemamodel.Trigger{
		{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 1"},
		{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 2"},
	}}
	database := &catalog.Database{Triggers: []catalog.Trigger{
		{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.n = 1"},
		{Name: "tr_x", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.n = 9", Follows: "tr_a"},
		{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.n = 2", Follows: "tr_x"},
	}}
	diff := &difftypes.SchemaDiff{}

	compare.TriggersWithDialect(desired, database, diff, "mysql")

	c.Assert(triggerChanges(diff), qt.DeepEquals, make(map[string]map[string]string))
	c.Assert(diff.TriggersAdded, qt.HasLen, 0)
	c.Assert(diff.TriggersRemoved, qt.HasLen, 1)
	c.Assert(diff.TriggersRemoved[0].TriggerName, qt.Equals, "tr_x")
}

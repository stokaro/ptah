package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
)

// TestExcludeDatabase_KeptTriggerFollowsAKeptTrigger excludes tr_x, which runs
// between tr_a and tr_b. tr_b follows tr_a after the exclusion: a plan writes
// FOLLOWS with it, and one naming tr_x fails where the target does not hold
// it, with Error 3011 on MySQL 26.10, after the plan has dropped tr_b.
func TestExcludeDatabase_KeptTriggerFollowsAKeptTrigger(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Schema: "app"}},
		Triggers: []catalog.Trigger{
			{Name: "tr_a", Schema: "app", Table: "t", Timing: "BEFORE", Event: "INSERT"},
			{Name: "tr_x", Schema: "app", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_a"},
			{Name: "tr_b", Schema: "app", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_x"},
		},
	}

	filtered, err := atlasfilter.ExcludeDatabase(ownerSelections(), read, []string{"t.tr_x[type=trigger]"})

	c.Assert(err, qt.IsNil)
	c.Assert(databaseFollows(filtered.Triggers), qt.DeepEquals,
		[]string{"tr_a <- ", "tr_b <- tr_a"})
	c.Assert(read.Triggers[2].Follows, qt.Equals, "tr_x")
}

// TestExcludeGenerated_KeptTriggerFollowsAKeptTrigger is
// [TestExcludeDatabase_KeptTriggerFollowsAKeptTrigger] for a desired schema,
// such as one read from a database URL.
func TestExcludeGenerated_KeptTriggerFollowsAKeptTrigger(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "t", StructName: "t"}},
		Triggers: []schemamodel.Trigger{
			{Name: "tr_a", StructName: "t", Table: "t", Timing: "BEFORE", Event: "INSERT"},
			{Name: "tr_x", StructName: "t", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_a"},
			{Name: "tr_b", StructName: "t", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_x"},
		},
	}

	filtered, err := atlasfilter.ExcludeGenerated(ownerSelections(), desired, []string{"t.tr_x[type=trigger]"})

	c.Assert(err, qt.IsNil)
	c.Assert(declaredFollows(filtered.Triggers), qt.DeepEquals,
		[]string{"tr_a <- ", "tr_b <- tr_a"})
}

// databaseFollows is each database trigger's name and the trigger it follows.
func databaseFollows(triggers []catalog.Trigger) []string {
	out := make([]string, 0, len(triggers))
	for _, trigger := range triggers {
		out = append(out, trigger.Name+" <- "+trigger.Follows)
	}
	return out
}

// declaredFollows is [databaseFollows] for declared triggers.
func declaredFollows(triggers []schemamodel.Trigger) []string {
	out := make([]string, 0, len(triggers))
	for _, trigger := range triggers {
		out = append(out, trigger.Name+" <- "+trigger.Follows)
	}
	return out
}

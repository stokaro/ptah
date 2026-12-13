// Package registration_test drives platform.Register for internal/schemaclean,
// to describe a cleanup no built-in dialect declares. platform.Register
// changes the process registry for the rest of the process, so the
// registration stays in a test binary of its own, as the ones of
// core/platform/internal/registration and migration/internal/registration do.
package registration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/schemaclean"
)

// TestPlanFromObjects_EndsARelationDropWithRestrictAndTheDropTail registers an
// engine whose cleanup refuses dependents and also ends every drop with SYNC
// and drop settings, a combination no built-in dialect declares. A DROP TABLE
// and a DROP VIEW of the plan end with RESTRICT and then the whole drop tail.
// Without the composition the plan drops either RESTRICT or the tail, and no
// built-in dialect can show it: PostgreSQL, CockroachDB and YugabyteDB set
// RESTRICT alone, ClickHouse the tail alone.
func TestPlanFromObjects_EndsARelationDropWithRestrictAndTheDropTail(t *testing.T) {
	c := qt.New(t)
	engine := descriptor.Dialect{
		Name:        "restricted",
		Identifiers: descriptor.Identifiers{IndexNamespace: "schema", IndexNames: "exact", TableNames: "exact", ColumnNames: "exact"},
		Placeholder: descriptor.PlaceholderDollar,
		Cleanup:     descriptor.Cleanup{Restrict: true, Sync: true, DropSettings: "SETTINGS max_table_size_to_drop = 0"},
	}
	c.Assert(platform.Register(engine), qt.IsNil)

	plan := schemaclean.PlanFromObjects([]schemaclean.Object{
		{Type: schemaclean.ObjectTypeTable, Name: "t"},
		{Type: schemaclean.ObjectTypeView, Name: "v"},
	}, "restricted")

	var commands []string
	for _, change := range plan.Changes {
		commands = append(commands, change.Cmd)
	}
	c.Assert(commands, qt.DeepEquals, []string{
		`DROP TABLE IF EXISTS "t" RESTRICT SYNC SETTINGS max_table_size_to_drop = 0`,
		`DROP VIEW IF EXISTS "v" RESTRICT SYNC SETTINGS max_table_size_to_drop = 0`,
	})
}

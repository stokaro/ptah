package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// cockroachOrders is a read of a CockroachDB database holding the orders table
// and, where trigger is set, the touch_orders trigger. A read of a 25.4 server
// reports the trigger without its condition and says so; a read of a 26.x
// server reports the condition as the server prints it back.
func cockroachOrders(trigger bool, when string, whenUnread bool) *catalog.Database {
	database := &catalog.Database{
		Tables: []catalog.Table{{Name: "orders", Schema: "public", Columns: []catalog.Column{
			{Name: "id", DataType: "INT8", IsPrimaryKey: true},
		}}},
	}
	database.Triggers = map[bool][]catalog.Trigger{true: {{
		Name: "touch_orders", Schema: "public", Table: "orders", Timing: "BEFORE", Event: "INSERT",
		ForEach: "ROW", ExecuteFunction: "public.touch", When: when, WhenUnread: whenUnread,
	}}}[trigger]
	return database
}

// TestUnreadDesiredTriggerCondition_HappyPath reads the desired schema from a
// CockroachDB 25.4 database and plans it against a current side whose trigger
// states a condition, the shape of a diff from a 26.x read, or from a schema
// file, to a 25.4 read. The read's mark survives the conversion to the desired
// schema, so the empty condition is not compared and nothing is planned for the
// trigger: without the mark the plan replaces it without WHEN
// (stokaro/ptah#7344).
func TestUnreadDesiredTriggerCondition_HappyPath(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(c.Context(),
		cockroachOrders(true, "", true), platform.CockroachDB, runtime))
	current := cockroachOrders(true, "(new).id > 0:::INT8", false)

	diff, _, err := schemadiff.CompareReportingUndecidedAdditionsFor(c.Context(), desired, current,
		&config.CompareOptions{Dialect: platform.CockroachDB}, capability.CockroachDB25(), runtime)
	c.Assert(err, qt.IsNil)
	sql, err := planner.GenerateSchemaDiffSQL(c.Context(), runtime, diff, platform.CockroachDB)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TriggersModified, qt.HasLen, 0)
	c.Assert(sql, qt.Not(qt.Contains), "TRIGGER")
}

// TestUnreadDesiredTriggerCondition_FailurePath reads the desired schema from a
// CockroachDB 25.4 database whose trigger the current side lacks. The plan
// would create it without WHEN, a trigger that fires on every row whatever
// the server it was read from holds, so it is refused.
func TestUnreadDesiredTriggerCondition_FailurePath(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(c.Context(),
		cockroachOrders(true, "", true), platform.CockroachDB, runtime))
	current := cockroachOrders(false, "", false)

	diff, _, err := schemadiff.CompareReportingUndecidedAdditionsFor(c.Context(), desired, current,
		&config.CompareOptions{Dialect: platform.CockroachDB}, capability.CockroachDB25(), runtime)
	c.Assert(err, qt.IsNil)
	sql, err := planner.GenerateSchemaDiffSQL(c.Context(), runtime, diff, platform.CockroachDB)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `.*cannot create trigger "touch_orders" on "public.orders": the database read it comes from could not report its WHEN condition.*`)
	c.Assert(sql, qt.Equals, "")
}

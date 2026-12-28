package planner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

// unreadTrigger is a trigger converted from a read that could not report its
// WHEN condition, as a CockroachDB 25.4 read is.
func unreadTrigger(unread bool) schemamodel.Trigger {
	return schemamodel.Trigger{
		Name: "touch_orders", Table: "public.orders", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW",
		ExecuteFunction: "public.touch", WhenUnread: unread,
	}
}

// A plan that creates or replaces a trigger whose condition the read could not
// report would write it without WHEN, and the trigger would fire on every row
// whatever the server it was read from holds, so the plan is refused before
// any statement exists (stokaro/ptah#7344).
func TestGenerateSchemaDiffAST_RefusesATriggerWithAnUnreadCondition_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name string
		diff difftypes.SchemaDiff
		want string
	}{
		{
			name: "a created trigger",
			diff: difftypes.SchemaDiff{TriggersAdded: []difftypes.TriggerRef{{
				TriggerName: "touch_orders", TableName: "public.orders", Desired: unreadTrigger(true),
			}}},
			want: `cannot create trigger "touch_orders" on "public.orders": the database read it comes from could not report its WHEN condition.*catalog_trigger_definitions.*`,
		},
		{
			name: "a trigger replaced for another clause",
			diff: difftypes.SchemaDiff{TriggersModified: []difftypes.TriggerDiff{{
				TriggerName: "touch_orders", TableName: "public.orders",
				Changes: map[string]string{"event": "UPDATE -> INSERT"}, Desired: unreadTrigger(true),
			}}},
			want: `cannot replace trigger "touch_orders" on "public.orders": the database read it comes from could not report its WHEN condition.*`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			nodes, err := planner.GenerateSchemaDiffAST(t.Context(), must.Must(builtin.New()), &test.diff, platform.CockroachDB)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, ".*"+test.want)
			c.Assert(nodes, qt.IsNil)
		})
	}
}

// A trigger whose condition the read reported is planned, and so is a change of
// status alone, which ALTER TRIGGER makes without restating the condition.
func TestGenerateSchemaDiffAST_RefusesATriggerWithAnUnreadCondition_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		dialect string
		diff    difftypes.SchemaDiff
	}{
		{
			name:    "a created trigger whose condition the read reported",
			dialect: platform.CockroachDB,
			diff: difftypes.SchemaDiff{TriggersAdded: []difftypes.TriggerRef{{
				TriggerName: "touch_orders", TableName: "public.orders", Desired: unreadTrigger(false),
			}}},
		},
		{
			name:    "a trigger replaced whose condition the read reported",
			dialect: platform.CockroachDB,
			diff: difftypes.SchemaDiff{TriggersModified: []difftypes.TriggerDiff{{
				TriggerName: "touch_orders", TableName: "public.orders",
				Changes: map[string]string{"event": "UPDATE -> INSERT"}, Desired: unreadTrigger(false),
			}}},
		},
		{
			name:    "a change of status alone",
			dialect: platform.Postgres,
			diff: difftypes.SchemaDiff{TriggersModified: []difftypes.TriggerDiff{{
				TriggerName: "touch_orders", TableName: "public.orders",
				Changes: map[string]string{difftypes.TriggerStatusChange: "ENABLED -> DISABLED"}, Desired: unreadTrigger(true),
			}}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			nodes, err := planner.GenerateSchemaDiffAST(t.Context(), must.Must(builtin.New()), &test.diff, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(nodes, qt.Not(qt.HasLen), 0)
		})
	}
}

func TestPostgresTriggerStatusDoesNotReplaceTheTrigger(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	diff := &difftypes.SchemaDiff{TriggersModified: []difftypes.TriggerDiff{{
		TriggerName: "touch_orders", TableName: "public.orders", Desired: unreadTrigger(true),
		Changes: map[string]string{difftypes.TriggerStatusChange: "DISABLED -> ENABLED"},
	}}}
	nodes, err := planner.GenerateSchemaDiffAST(t.Context(), runtime, diff, platform.Postgres)
	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 1)
	trigger, ok := nodes[0].(*ast.CreateTriggerNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(trigger.StatusOnly, qt.IsTrue)
	c.Assert(trigger.Replace, qt.IsFalse)
	_, err = planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, platform.Postgres)
	c.Assert(err, qt.ErrorMatches, `(?s).*trigger "touch_orders".*trigger status.*`)
}

func TestPostgresRefusesToReactivateAReplacedTrigger(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{TriggersModified: []difftypes.TriggerDiff{{
		TriggerName: "touch_orders", TableName: "public.orders", Desired: unreadTrigger(false),
		Changes: map[string]string{difftypes.TriggerStatusChange: "DISABLED -> ENABLED", "event": "UPDATE -> INSERT"},
	}}}
	nodes, err := planner.GenerateSchemaDiffAST(t.Context(), must.Must(builtin.New()), diff, platform.Postgres)
	c.Assert(err, qt.ErrorMatches, `(?s).*cannot replace trigger "touch_orders".*disabled status.*`)
	c.Assert(nodes, qt.IsNil)
}

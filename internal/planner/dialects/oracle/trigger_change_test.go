package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	oracleplanner "ptah.run/internal/planner/dialects/oracle"
)

// TestPlanner_OracleTriggerChanges plans a change of a trigger's status alone
// as ALTER TRIGGER, which keeps the compiled body the server holds, any other
// change as CREATE OR REPLACE TRIGGER, which keeps the trigger in place
// between the two definitions, and a removed trigger as DROP TRIGGER, which
// Oracle takes without IF EXISTS on 19c and 21c.
func TestPlanner_OracleTriggerChanges(t *testing.T) {
	declared := schemamodel.Trigger{
		Name: "t_ad", Table: "t", Timing: "AFTER", Event: "DELETE", ForEach: "ROW", Body: "BEGIN NULL; END;",
	}
	disabled := declared
	disabled.Disabled = true

	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want []string
	}{
		{
			name: "disabled in place",
			diff: &difftypes.SchemaDiff{TriggersModified: []difftypes.TriggerDiff{{
				TriggerName: "t_ad", TableName: "t", Desired: disabled,
				Changes: map[string]string{difftypes.TriggerStatusChange: "ENABLED -> DISABLED"},
			}}},
			want: []string{"ALTER TRIGGER t_ad DISABLE;"},
		},
		{
			name: "enabled in place",
			diff: &difftypes.SchemaDiff{TriggersModified: []difftypes.TriggerDiff{{
				TriggerName: "t_ad", TableName: "t", Desired: declared,
				Changes: map[string]string{difftypes.TriggerStatusChange: "DISABLED -> ENABLED"},
			}}},
			want: []string{"ALTER TRIGGER t_ad ENABLE;"},
		},
		{
			name: "a status change with another change replaces",
			diff: &difftypes.SchemaDiff{TriggersModified: []difftypes.TriggerDiff{{
				TriggerName: "t_ad", TableName: "t", Desired: disabled,
				Changes: map[string]string{difftypes.TriggerStatusChange: "ENABLED -> DISABLED", "body": "changed"},
			}}},
			want: []string{
				"CREATE OR REPLACE TRIGGER t_ad AFTER DELETE ON t",
				"FOR EACH ROW",
				"DISABLE",
				"BEGIN NULL; END;",
			},
		},
		{
			name: "a removed trigger drops",
			diff: &difftypes.SchemaDiff{TriggersRemoved: []difftypes.TriggerRef{{TriggerName: "T_OLD", TableName: "T"}}},
			want: []string{"DROP TRIGGER T_OLD;"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := oracleplanner.New().GenerateMigrationAST(t.Context(), must.Must(builtin.New()), test.diff)
			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL("oracle", nodes...)
			c.Assert(err, qt.IsNil)
			c.Assert(statementsOf(sql), qt.DeepEquals, test.want)
		})
	}
}

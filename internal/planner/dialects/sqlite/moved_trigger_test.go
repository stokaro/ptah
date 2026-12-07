package sqlite_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

// TestPlannerDropsATriggerBeforeItsNameMoves plans a trigger that moves to
// another table under its name, and a trigger added beside it under a name no
// removal frees. SQLite keeps one trigger namespace per schema: measured on
// sqlite3 3.54.0, CREATE TRIGGER g ... ON u while a trigger g is on t answers
// `trigger g already exists`. So the moved trigger is created after the old
// one is dropped, and the other trigger keeps its place before the removals.
// Matched in either ASCII case, as SQLite matches trigger names.
func TestPlannerDropsATriggerBeforeItsNameMoves(t *testing.T) {
	tests := []struct {
		name    string
		removed string
		want    []string
	}{
		{
			name:    "the name as written",
			removed: "g",
			want: []string{
				`CREATE TRIGGER "h" AFTER INSERT ON "u" FOR EACH ROW BEGIN SELECT 2; END`,
				`DROP TRIGGER IF EXISTS "g"`,
				`CREATE TRIGGER "g" AFTER INSERT ON "u" FOR EACH ROW BEGIN SELECT 1; END`,
			},
		},
		{
			name:    "the name in another case",
			removed: "G",
			want: []string{
				`CREATE TRIGGER "h" AFTER INSERT ON "u" FOR EACH ROW BEGIN SELECT 2; END`,
				`DROP TRIGGER IF EXISTS "G"`,
				`CREATE TRIGGER "g" AFTER INSERT ON "u" FOR EACH ROW BEGIN SELECT 1; END`,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			moved := schemamodel.Trigger{Name: "g", Table: "u", Timing: "AFTER", Event: "INSERT", ForEach: "ROW", Body: "BEGIN SELECT 1; END"}
			added := schemamodel.Trigger{Name: "h", Table: "u", Timing: "AFTER", Event: "INSERT", ForEach: "ROW", Body: "BEGIN SELECT 2; END"}
			diff := &difftypes.SchemaDiff{
				TriggersAdded: []difftypes.TriggerRef{
					{TriggerName: "g", TableName: "u", Desired: moved},
					{TriggerName: "h", TableName: "u", Desired: added},
				},
				TriggersRemoved: []difftypes.TriggerRef{{TriggerName: test.removed, TableName: "t"}},
			}

			statements, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, "sqlite")

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, test.want)
		})
	}
}

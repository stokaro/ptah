package generator_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// The rollback of a dropped table stored as "users" creates that table. Read as
// the spelling of users, the removal disagreed with the table it captured, and
// no migration was written (stokaro/ptah#7752).
func TestPlanBidirectionalSchemaDiff_RestoresTheStoredTableName(t *testing.T) {
	tests := []struct {
		dialect  string
		wantUp   []string
		wantDown []string
	}{
		{
			dialect:  platform.Postgres,
			wantUp:   []string{"-- WARNING: This will delete all data!\nDROP TABLE IF EXISTS \"\"\"users\"\"\" CASCADE"},
			wantDown: []string{"CREATE TABLE \"\"\"users\"\"\" (\n  \"id\" integer\n)"},
		},
		{
			dialect:  platform.MySQL,
			wantUp:   []string{"-- WARNING: This will delete all data!\nDROP TABLE IF EXISTS `\"users\"`"},
			wantDown: []string{"CREATE TABLE `\"users\"` (\n  `id` integer\n)"},
		},
	}

	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			table := func(name string) catalog.Table {
				return catalog.Table{Name: name, Type: "TABLE", Columns: []catalog.Column{{Name: "id", DataType: "integer", ColumnType: "integer", IsNullable: "YES", OrdinalPosition: 1}}}
			}
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "U", Name: "users"}},
				Fields: []schemamodel.Field{{StructName: "U", Name: "id", Type: "integer", Nullable: true}},
			}
			current := &catalog.Database{Tables: []catalog.Table{table("users"), table(`"users"`)}}
			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, current, test.dialect, runtime))

			plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
				Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: test.dialect,
				Policy:  generator.BidirectionalPlanPolicy{Create: generator.ConcurrentIndexDisabled, Drop: generator.ConcurrentIndexDisabled},
				Runtime: runtime,
			})
			c.Assert(err, qt.IsNil)
			up, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), runtime, plan.Forward.Diff, test.dialect)
			c.Assert(err, qt.IsNil)
			down, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), runtime, plan.Reverse.Diff, test.dialect)
			c.Assert(err, qt.IsNil)

			c.Assert(up, qt.DeepEquals, test.wantUp)
			c.Assert(down, qt.DeepEquals, test.wantDown)
		})
	}
}

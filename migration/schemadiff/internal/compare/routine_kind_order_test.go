package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

func TestRoutineKindOrder(t *testing.T) {
	for _, dialect := range []string{"postgres", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			f := schemamodel.Function{Name: "f", Kind: schemamodel.FunctionKindFunction, Parameters: "a int", Body: "SELECT 1"}
			p := schemamodel.Function{Name: "f", Kind: schemamodel.FunctionKindProcedure, Parameters: "a text", Body: "SELECT 2"}
			for _, declared := range [][]schemamodel.Function{{p, f}, {f, p}} {
				desired := &schemamodel.Database{Functions: declared}
				var diff difftypes.SchemaDiff
				compare.FunctionsWithDialect(desired, &catalog.Database{}, &diff, dialect)
				c.Assert(diff.FunctionsAdded.Declarations(), qt.DeepEquals, []schemamodel.Function{f, p})
				current := &catalog.Database{Functions: []catalog.Function{
					{Name: "f", Kind: "procedure", Parameters: "a text", Body: "SELECT 9"},
					{Name: "f", Kind: "function", Parameters: "a int", Body: "SELECT 8"},
				}}
				var changed difftypes.SchemaDiff
				compare.FunctionsWithDialect(desired, current, &changed, dialect)
				c.Assert(changed.FunctionsModified, qt.HasLen, 2)
				c.Assert(changed.FunctionsModified[0].Desired.Kind, qt.Equals, f.Kind)
				c.Assert(changed.FunctionsModified[1].Desired.Kind, qt.Equals, p.Kind)
			}
		})
	}
}

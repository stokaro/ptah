package schemadiff_test

import (
	"maps"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestCompareWithDialect_SQLServerRoutineSignature compares a declared function
// with the signature the read reports for it. Another name of a type, and a type
// written without its schema, is the same signature. A changed type is a
// change, and a plan of it carries the text of the declaration.
func TestCompareWithDialect_SQLServerRoutineSignature(t *testing.T) {
	tests := []struct {
		name, parameters, returns string
		want                      []string
	}{
		{name: "as the read reports it", parameters: "@a int, @ids [dbo].[id_list] readonly", returns: "datetime2(3)"},
		{name: "other names of the types", parameters: "@a INTEGER, @ids id_list READONLY", returns: "DATETIME2 (3)"},
		{name: "another parameter type", parameters: "@a bigint, @ids dbo.id_list readonly", returns: "datetime2(3)", want: []string{"parameters"}},
		{name: "another result", parameters: "@a int, @ids dbo.id_list readonly", returns: "datetime2(4)", want: []string{"returns"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{Functions: []schemamodel.Function{{
				Name: "f", Parameters: test.parameters, Returns: test.returns, Language: "sql", Security: "INVOKER", Body: "BEGIN RETURN 1 END",
			}}}
			held := &catalog.Database{Functions: []catalog.Function{{
				Name: "f", Parameters: "@a int, @ids [dbo].[id_list] readonly", Returns: "datetime2(3)",
				Language: "sql", Security: "INVOKER", Volatility: "VOLATILE", Body: "BEGIN RETURN 1 END",
			}}}

			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, held, platform.SQLServer, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(changedParts(diff.FunctionsModified), qt.DeepEquals, test.want)
		})
	}
}

// changedParts names what differs in the modified functions, sorted.
func changedParts(modified []difftypes.FunctionDiff) []string {
	var parts []string
	for _, function := range modified {
		parts = append(parts, slices.Sorted(maps.Keys(function.Changes))...)
	}
	return parts
}

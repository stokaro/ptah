package goschematogo_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

func TestRender_EnumNamesShareThePackageScope(t *testing.T) {
	for _, tc := range []struct {
		name   string
		single bool
	}{{"one file", true}, {"per table", false}} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Enums: []schemamodel.Enum{
					{Name: "s", Values: []string{"in-progress", "in_progress"}},
					{Name: "e3", Values: []string{"1", "-1"}},
					{Name: "Orders", Values: []string{"x"}},
					{Name: "ptah", Values: []string{"enums"}},
				},
				Tables: []schemamodel.Table{
					{Name: "orders", StructName: "Orders"},
					{Name: "ptah_enums", StructName: "PtahEnums"},
					{Name: "s_in_progress", StructName: "SInProgress"},
				},
			}
			opts := goschematogo.Options{Annotations: builtintest.Annotations(), Dialect: "postgres", SingleFile: tc.single, PerTable: !tc.single}
			files, err := goschematogo.Render(c.Context(), db, opts)
			c.Assert(err, qt.IsNil)
			fset := token.NewFileSet()
			var parsed []*ast.File
			for _, file := range files {
				f, err := parser.ParseFile(fset, file.Name, file.Data, 0)
				c.Assert(err, qt.IsNil)
				parsed = append(parsed, f)
			}
			var config types.Config
			_, err = config.Check("model", fset, parsed, nil)
			c.Assert(err, qt.IsNil)
			slices.Reverse(db.Enums)
			slices.Reverse(db.Tables)
			again, err := goschematogo.Render(c.Context(), db, opts)
			c.Assert(err, qt.IsNil)
			c.Assert(again, qt.DeepEquals, files)
		})
	}
}

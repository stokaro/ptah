package goschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

// TestRender_CoveringPrimaryKey writes a primary key with an INCLUDE list as a
// constraint, since neither the table annotation nor a field's primary flag has
// a place for the list. The source reads back as the key it was.
func TestRender_CoveringPrimaryKey(t *testing.T) {
	for _, name := range []string{"", "slots_key"} {
		t.Run("named "+name, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{
				Tables: []schemamodel.Table{{
					StructName: "Slot", Name: "slots", PrimaryKey: []string{"id"}, PrimaryKeyName: name, PrimaryKeyInclude: []string{"pos"},
				}},
				Fields: []schemamodel.Field{
					{StructName: "Slot", Name: "id", Type: "INTEGER", Primary: true},
					{StructName: "Slot", Name: "pos", Type: "INTEGER", Nullable: true},
				},
			}

			files, err := goschematogo.Render(c.Context(), database, goschematogo.Options{Annotations: builtintest.Annotations(), SingleFile: true})

			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 1)
			read, err := goschema.ParseSource(builtintest.Annotations(), "models.go", string(files[0].Data))
			c.Assert(err, qt.IsNil)
			c.Assert(read.Constraints, qt.HasLen, 1)
			c.Assert(read.Constraints[0].Name, qt.Equals, name)
			c.Assert(read.Constraints[0].Type, qt.Equals, "PRIMARY KEY")
			c.Assert(read.Constraints[0].Columns, qt.DeepEquals, []string{"id"})
			c.Assert(read.Constraints[0].IncludeColumns, qt.DeepEquals, []string{"pos"})
			c.Assert(read.Fields[0].Primary, qt.IsFalse)
			c.Assert(read.Fields[0].Nullable, qt.IsFalse)
			c.Assert(database.Tables[0].PrimaryKeyInclude, qt.DeepEquals, []string{"pos"})
		})
	}
}

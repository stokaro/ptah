package atlas

// White-box testing required: the rendered diagram cannot show whether
// remapping a removed table changed a struct reference in the input model.

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/schemadoc"
)

func TestAtlasDiffERDUsesSchemaNames(t *testing.T) {
	c := qt.New(t)
	from := &schemamodel.Database{
		Tables: []schemamodel.Table{{Schema: "archive", Name: "items", StructName: "Items"}},
		Fields: []schemamodel.Field{{StructName: "Items", Name: "old_price", Type: "integer"}},
	}
	to := &schemamodel.Database{
		Tables: []schemamodel.Table{{Schema: "public", Name: "items", StructName: "Items"}, {Schema: "app", Name: "items", StructName: "Current"}},
		Fields: []schemamodel.Field{{StructName: "Items", Name: "price", Type: "integer"}, {StructName: "Current", Name: "value", Type: "integer"}},
	}
	drawn, marks := atlasDiffERD(atlasreport.SchemaDiff{From: from, To: to}, &difftypes.SchemaDiff{
		TablesAdded:    difftypes.TableChanges{{Name: "public.items"}},
		TablesRemoved:  difftypes.TableRemovals{{Name: "archive.items"}},
		TablesModified: []difftypes.TableDiff{{TableName: "app.items"}},
	})
	c.Assert(drawn.Tables, qt.HasLen, 3)
	c.Assert(drawn.Fields[2].StructName, qt.Equals, drawn.Tables[2].StructName)
	c.Assert(drawn.Tables[2].StructName, qt.Not(qt.Equals), "Items")
	c.Assert(from.Fields[0].StructName, qt.Equals, "Items")
	c.Assert(to.Tables, qt.HasLen, 2)
	rendered, err := schemadoc.Render(drawn, schemadoc.Options{Changes: marks})
	c.Assert(err, qt.IsNil)
	page := string(rendered.Data)
	c.Assert(page, qt.Contains, "old_price")
	c.Assert(page, qt.Contains, "archive.items")
	for _, kind := range []string{"added", "removed", "changed"} {
		c.Assert(strings.Count(page, `class="node chg-`+kind+`"`), qt.Equals, 1, qt.Commentf("%s", kind))
	}
}

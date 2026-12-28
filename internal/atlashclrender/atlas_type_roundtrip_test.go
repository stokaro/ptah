package atlashclrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

func TestHCLExportMySQLTypes(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			hcl := builtintest.Runtime().HCL()
			db := &schemamodel.Database{Tables: []schemamodel.Table{{StructName: "T", Name: "t"}}}
			columns := []schemamodel.Field{
				{StructName: "T", Name: "a", Type: "bigint unsigned"},
				{StructName: "T", Name: "b", Type: "decimal(10,2) unsigned"},
				{StructName: "T", Name: "c", Type: "enum('a','b')"},
				{StructName: "T", Name: "d", Type: "set('x','y')"},
			}
			db.Fields = columns
			rendered, err := atlashclrender.RenderInspectedForAtlasCLI(db, "app", atlashclrender.Options{HCL: hcl, Dialect: dialect})
			c.Assert(err, qt.IsNil)
			parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: hcl, Dialect: dialect})
			c.Assert(err, qt.IsNil)
			for _, field := range columns {
				c.Assert(string(rendered.Data), qt.Contains, `type = sql("`+field.Type+`")`)
				c.Assert(fieldByName(parsed.Fields, field.Name).Type, qt.Equals, field.Type)
			}
		})
	}
}

func TestHCLExportMySQLCheckEnforcement(t *testing.T) {
	c := qt.New(t)
	hcl := builtintest.Runtime().HCL()
	db := clauseDatabase(false, false, "")
	db.Constraints = []schemamodel.Constraint{{Name: "positive", Type: "CHECK", StructName: "C", Table: "c", CheckExpression: "id > 0", NotEnforced: true}}
	rendered, err := atlashclrender.RenderInspectedForAtlasCLI(db, "app", atlashclrender.Options{HCL: hcl, Dialect: "mysql"})
	c.Assert(err, qt.IsNil)
	c.Assert(string(rendered.Data), qt.Contains, "enforced = false")
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: hcl, Dialect: "mysql"})
	c.Assert(err, qt.IsNil)
	c.Assert(constraintByName(parsed.Constraints, "positive").NotEnforced, qt.IsTrue)
	c.Assert(constraintByName(parsed.Constraints, "positive").Disabled, qt.IsFalse)
}

func TestHCLExportFunctionArguments(t *testing.T) {
	for _, tc := range []struct{ params, want string }{
		{"a integer, b integer", `type = sql("integer")`},
		{"double precision, bit varying", `params = "double precision, bit varying"`},
	} {
		t.Run(tc.params, func(t *testing.T) {
			c := qt.New(t)
			hcl := builtintest.Runtime().HCL()
			db := &schemamodel.Database{Functions: []schemamodel.Function{{Name: "f", Parameters: tc.params, Returns: "integer", Language: "sql", Body: "SELECT 1"}}}
			rendered, err := atlashclrender.RenderInspectedForAtlasCLI(db, "public", atlashclrender.Options{HCL: hcl, Dialect: "postgres"})
			c.Assert(err, qt.IsNil)
			c.Assert(string(rendered.Data), qt.Contains, tc.want)
			parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: hcl, Dialect: "postgres"})
			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Functions[0].Parameters, qt.Equals, tc.params)
		})
	}
}

func TestHCLExportBracketedEnum(t *testing.T) {
	for _, name := range []string{"order-status", "a b", "a.b", "größe"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			hcl := builtintest.Runtime().HCL()
			db := &schemamodel.Database{
				Enums:  []schemamodel.Enum{{Name: name, Schema: "public", Values: []string{"new"}}},
				Tables: []schemamodel.Table{{StructName: "T", Name: "t", Schema: "public"}},
				Fields: []schemamodel.Field{{StructName: "T", Name: "s", Type: `"` + name + `"`}},
			}
			rendered, err := atlashclrender.RenderInspectedForAtlasCLI(db, "public", atlashclrender.Options{HCL: hcl, Dialect: "postgres"})
			c.Assert(err, qt.IsNil)
			c.Assert(string(rendered.Data), qt.Contains, `enum["`+name+`"]`)
			parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: hcl, Dialect: "postgres"})
			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Fields[0].Type, qt.Equals, db.Fields[0].Type)
		})
	}
}

func TestHCLExportBracketedEnumInTwoSchemas(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_HCL_SCHEMA_SCOPED_ENUMS", "1")
	hcl := builtintest.Runtime().HCL()
	const name = "order-status"
	db := &schemamodel.Database{
		Enums: []schemamodel.Enum{
			{Name: name, Schema: "my schema", Values: []string{"new"}},
			{Name: name, Schema: "other", Values: []string{"old"}},
		},
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", Schema: "public"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "s", Type: `"my schema"."order-status"`}},
	}
	rendered, err := atlashclrender.RenderInspectedForAtlasCLI(db, "public", atlashclrender.Options{HCL: hcl, Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(string(rendered.Data), qt.Contains, `enum["my schema"]["order-status"]`)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: hcl, Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Fields[0].Type, qt.Equals, db.Fields[0].Type)
}

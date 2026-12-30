package dbmlrender_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/dbmlparse"
	"ptah.run/internal/dbmlrender"
)

func TestRender_QuotedValuesAndReferences(t *testing.T) {
	c := qt.New(t)
	const note = "line one\nends with 'q'"
	db := &schemamodel.Database{
		Enums:  []schemamodel.Enum{{Name: "st", Values: []string{"a", `say "hi"`}}},
		Tables: []schemamodel.Table{{StructName: "T", Name: "we.ird"}, {StructName: "C", Name: "c"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "C", Name: `od"d`, Type: "int", Comment: note, Foreign: `"we.ird"(id)`},
		},
	}
	result, err := renderDBML(c, db, dbmlrender.Options{})
	c.Assert(err, qt.IsNil)
	next, err := dbmlparse.Parse(result.DBML, dbmlparse.Options{})
	c.Assert(err, qt.IsNil)
	c.Assert(next.Enums[0].Values, qt.DeepEquals, db.Enums[0].Values)
	c.Assert(next.Fields[0].Name, qt.Equals, `od"d`)
	c.Assert(next.Fields[0].Comment, qt.Equals, note)
	c.Assert(next.Fields[0].Foreign, qt.Equals, `"we.ird"(id)`)
}

func TestRender_IndexAndColumnLosses(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "users"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "email", Type: "text", Collate: "C", DefaultExpr: "lower(`address`)"}, {StructName: "T", Name: "full", Type: "text", GeneratedExpression: "upper(email)"}},
		Indexes: []schemamodel.Index{
			{StructName: "T", Name: "u_active", Fields: []string{"email"}, Unique: true, Condition: "deleted_at IS NULL"},
			{StructName: "T", Name: "i_lower", Parts: []schemamodel.IndexPart{{Expr: "lower(email)"}}},
			{StructName: "T", Name: "i_order", Parts: []schemamodel.IndexPart{{Name: "email", Desc: true, Operator: "text_pattern_ops"}}},
			{StructName: "T", Name: "i_prefix", Parts: []schemamodel.IndexPart{{Name: "email", Prefix: "10"}}},
			{StructName: "T", Name: "u_nulls", Fields: []string{"email"}, Unique: true, NullsDistinct: new(false)},
		},
	}
	result, err := renderDBML(c, db, dbmlrender.Options{})
	c.Assert(err, qt.IsNil)
	c.Assert(result.DBML, qt.Not(qt.Contains), "u_active")
	c.Assert(result.DBML, qt.Not(qt.Contains), "default:")
	warnings := strings.Join(result.Warnings(), "\n")
	for _, property := range []string{"predicates", "sort order", "operator classes", "prefix lengths", "NULLS NOT DISTINCT", "generated", "collations", "expression defaults"} {
		c.Check(warnings, qt.Contains, property)
	}
	next, err := dbmlparse.Parse(result.DBML, dbmlparse.Options{})
	c.Assert(err, qt.IsNil)
	var expressions []string
	for _, idx := range next.Indexes {
		for _, part := range idx.Parts {
			expressions = append(expressions, part.Expr)
		}
	}
	c.Assert(expressions, qt.DeepEquals, []string{"lower(email)"})
}

func TestRender_UniqueKeysOnCollatedColumns(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "users"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "email", Type: "text", Unique: true, Collate: "utf8mb4_bin"}, {StructName: "T", Name: "code", Type: "text"}},
		Indexes: []schemamodel.Index{
			{StructName: "T", Name: "u_email", Fields: []string{"email"}, Unique: true},
			{StructName: "T", Name: "u_pair", Parts: []schemamodel.IndexPart{{Name: "email"}, {Name: "code"}}, Unique: true},
			{StructName: "T", Name: "u_code", Fields: []string{"code"}, Unique: true},
		},
	}
	result, err := renderDBML(c, db, dbmlrender.Options{})
	c.Assert(err, qt.IsNil)
	c.Assert(result.DBML, qt.Not(qt.Contains), "u_email")
	c.Assert(result.DBML, qt.Not(qt.Contains), "u_pair")
	c.Assert(result.DBML, qt.Contains, "u_code")
	c.Assert(strings.Count(result.DBML, "unique"), qt.Equals, 1)
	c.Assert(strings.Join(result.Warnings(), "\n"), qt.Contains, "unique keys that depend on column collations")
}

func TestRender_CollationUsesColumnIdentity(t *testing.T) {
	for _, tt := range []struct {
		target string
		fields []schemamodel.Field
		unique int
	}{
		{"mysql", nil, 0},
		{"postgres", []schemamodel.Field{{StructName: "T", Name: "email", Type: "text"}}, 1},
	} {
		t.Run(tt.target, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables:  []schemamodel.Table{{StructName: "T", Name: "users"}},
				Fields:  append(tt.fields, schemamodel.Field{StructName: "T", Name: "Email", Type: "text", Collate: "C"}),
				Indexes: []schemamodel.Index{{StructName: "T", Name: "u_email", Fields: []string{"email"}, Unique: true}},
			}
			result, err := renderDBML(c, db, dbmlrender.Options{Target: tt.target})
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Count(result.DBML, "u_email"), qt.Equals, tt.unique, qt.Commentf("%s", result.DBML))
			c.Assert(strings.Count(strings.Join(result.Warnings(), "\n"), "unique keys that depend on column collations"), qt.Equals, 1-tt.unique)
		})
	}
}

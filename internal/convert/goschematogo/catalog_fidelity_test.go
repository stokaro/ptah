package goschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

func TestRenderPreservesNamedPrimaryKeyCollationAndOperatorClass(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "posts", StructName: "Post",
			PrimaryKey: []string{"id"}, PrimaryKeyName: "published_pk", PrimaryKeyComment: "custom key"}},
		Fields: []schemamodel.Field{
			{Name: "id", StructName: "Post", Type: "INTEGER"},
			{Name: "title", StructName: "Post", Type: "TEXT", Collate: "C"},
		},
		Indexes: []schemamodel.Index{{Name: "posts_title", StructName: "Post", Parts: []schemamodel.IndexPart{{Name: "title", Operator: "text_pattern_ops"}}}},
	}
	files, err := goschematogo.Render(t.Context(), db, goschematogo.Options{Annotations: builtintest.Annotations(), SingleFile: true})
	c.Assert(err, qt.IsNil)
	parsed, err := goschema.ParseSource(builtintest.Annotations(), "models.go", files[0].Data)
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Constraints, qt.HasLen, 1)
	c.Assert(parsed.Constraints[0].Name, qt.Equals, "published_pk")
	c.Assert(parsed.Constraints[0].Comment, qt.Equals, "custom key")
	c.Assert(parsed.Fields, qt.HasLen, 2)
	c.Assert(parsed.Fields[1].Collate, qt.Equals, "C")
	c.Assert(parsed.Indexes, qt.HasLen, 1)
	c.Assert(parsed.Indexes[0].Fields, qt.DeepEquals, []string{"title"})
	c.Assert(parsed.Indexes[0].Operator, qt.Equals, "text_pattern_ops")
}

func TestRenderRefusesDeferrableForeignKeysBeforeProducingFiles(t *testing.T) {
	tests := []struct {
		name       string
		field      schemamodel.Field
		constraint []schemamodel.Constraint
	}{
		{name: "field_fk", field: schemamodel.Field{Foreign: "parent(id)", ForeignKeyName: "field_fk", Deferrable: true}},
		{name: "table_fk", constraint: []schemamodel.Constraint{{
			Type: "FOREIGN KEY", Name: "table_fk", StructName: "Child", Table: "child",
			Columns: []string{"p"}, ForeignTable: "parent", ForeignColumns: []string{"id"}, Deferrable: true,
		}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			field := test.field
			field.Name, field.StructName, field.Type = "p", "Child", "INTEGER"
			db := &schemamodel.Database{
				Tables:      []schemamodel.Table{{Name: "child", StructName: "Child"}, {Name: "parent", StructName: "Parent"}},
				Fields:      []schemamodel.Field{field, {Name: "id", StructName: "Parent", Type: "INTEGER", Primary: true}},
				Constraints: test.constraint,
			}
			files, err := goschematogo.Render(t.Context(), db, goschematogo.Options{Annotations: builtintest.Annotations()})
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, ".*foreign key \""+test.name+"\" defers its check.*")
			c.Assert(files, qt.IsNil)
		})
	}
}

func TestRenderRefusesIndexKeyPartsItCannotReproduce(t *testing.T) {
	tests := []schemamodel.IndexPart{
		{Expr: "lower(n)"},
		{Name: "n", Prefix: "10"},
		{Name: "n", Desc: true},
		{Name: "n", NullsOrder: "FIRST"},
		{Name: "first,second"},
		{Name: " padded"},
	}
	for _, part := range tests {
		c := qt.New(t)
		schema := &schemamodel.Database{
			Tables:  []schemamodel.Table{{Name: "t", StructName: "T"}},
			Fields:  []schemamodel.Field{{Name: "n", StructName: "T", Type: "TEXT"}},
			Indexes: []schemamodel.Index{{Name: "by_n", StructName: "T", Parts: []schemamodel.IndexPart{part}}},
		}
		files, err := goschematogo.Render(t.Context(), schema, goschematogo.Options{Annotations: builtintest.Annotations()})
		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
		c.Assert(err, qt.ErrorMatches, ".*index \"by_n\" has a key 1.*")
		c.Assert(files, qt.IsNil)
	}
}

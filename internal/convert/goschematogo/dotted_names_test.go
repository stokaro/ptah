package goschematogo_test

import (
	"path/filepath"
	"regexp"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

// renderPerTable writes db as one file for each table and returns the files as
// one text and the schema the annotation reader reads from them.
func renderPerTable(c *qt.C, db *schemamodel.Database, dialect string) (string, *schemamodel.Database) {
	c.Helper()
	files, err := goschematogo.Render(c.Context(), db, goschematogo.Options{Annotations: builtintest.Annotations(), Dialect: dialect})
	c.Assert(err, qt.IsNil)
	dir := c.TempDir()
	c.Assert(goschematogo.WriteDir(dir, files), qt.IsNil)
	var source string
	for _, file := range files {
		source += mustReadFile(c, filepath.Join(dir, file.Name))
	}
	parsed, err := goschema.ParseDir(builtintest.Annotations(), dir)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", source))
	return source, parsed
}

// typeNames are the Go types the source declares, in its order.
func typeNames(source string) []string {
	var names []string
	for _, match := range regexp.MustCompile(`(?m)^type (\S+) `).FindAllStringSubmatch(source, -1) {
		names = append(names, match[1])
	}
	return names
}

// A catalog holds a name with a dot, a quote or a bracket as one name, and the
// table directive reads a bare dot as the one between a schema and a table.
// Each table reads back with the schema and the name it was read with.
func TestRender_ATableNameReadsBackAsItIs(t *testing.T) {
	tests := []struct{ name, schema, table string }{
		{name: "a dot", table: "x_linux.v2"},
		{name: "two dots", table: "a.b.c"},
		{name: "a dot in a table of a schema", schema: "app", table: "x.v2"},
		{name: "a dot in the schema too", schema: "s.x", table: "t.v"},
		{name: "a dot in the schema alone", schema: "s.x", table: "t"},
		{name: "a double quote", table: `q"t`},
		{name: "a name in brackets", schema: "[app]", table: "[t]"},
		{name: "a space at the start", schema: " app", table: " t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables:  []schemamodel.Table{{StructName: "T", Schema: test.schema, Name: test.table}},
				Fields:  []schemamodel.Field{{StructName: "T", FieldName: "ID", Name: "id", Type: "integer"}},
				Indexes: []schemamodel.Index{{StructName: "T", Name: "i.x", Fields: []string{"id"}, TableName: schemamodel.QualifyTableName(test.schema, test.table)}},
			}

			_, parsed := renderPerTable(c, db, "postgres")

			c.Assert(parsed.Tables, qt.HasLen, 1)
			c.Assert(parsed.Tables[0].Schema, qt.Equals, test.schema)
			c.Assert(parsed.Tables[0].Name, qt.Equals, test.table)
			c.Assert(parsed.Indexes, qt.HasLen, 1)
			c.Assert(parsed.Indexes[0].TableName, qt.Equals, parsed.Tables[0].QualifiedName())
		})
	}
}

// A type is named in two places, its directive and the columns it types, and
// both have to name one type. The enum directive has no schema attribute, so
// its name carries the schema.
func TestRender_AnEnumNameReadsBackAsItIs(t *testing.T) {
	tests := []struct {
		name, dialect string
		enum          schemamodel.Enum
		want          string
	}{
		{name: "a plain name", dialect: "postgres", enum: schemamodel.Enum{Name: "mood"}, want: "mood"},
		{name: "a dot", dialect: "postgres", enum: schemamodel.Enum{Name: "mood.v"}, want: `"mood.v"`},
		{name: "a schema", dialect: "postgres", enum: schemamodel.Enum{Schema: "app", Name: "mood"}, want: "app.mood"},
		{name: "a dot and a schema", dialect: "postgres", enum: schemamodel.Enum{Schema: "app", Name: "mood.v"}, want: `app."mood.v"`},
		{name: "values written into the column", dialect: "mysql", enum: schemamodel.Enum{Name: "x.v2_mood"}, want: "x.v2_mood"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.enum.Values = []string{"ok"}
			db := &schemamodel.Database{
				Enums:  []schemamodel.Enum{test.enum},
				Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields: []schemamodel.Field{{StructName: "T", FieldName: "Mood", Name: "mood", Type: test.enum.Name}},
			}

			_, parsed := renderPerTable(c, db, test.dialect)

			c.Assert(parsed.Enums, qt.HasLen, 1)
			c.Assert(parsed.Enums[0].Name, qt.Equals, test.want)
			c.Assert(parsed.Fields, qt.HasLen, 1)
			c.Assert(parsed.Fields[0].Type, qt.Equals, test.want)
		})
	}
}

// Enums of two schemas can share a name, and a column typed with that name
// does not say which one it means, so the source does not choose.
func TestRender_AnEnumNameOfTwoSchemasIsLeftBare(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Enums:  []schemamodel.Enum{{Schema: "app", Name: "mood", Values: []string{"ok"}}, {Name: "mood", Values: []string{"bad"}}},
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{{StructName: "T", FieldName: "Mood", Name: "mood", Type: "mood"}},
	}

	source, parsed := renderPerTable(c, db, "postgres")

	c.Assert(parsed.Enums, qt.HasLen, 2)
	c.Assert(parsed.Fields[0].Type, qt.Equals, "mood")
	c.Assert(typeNames(source), qt.DeepEquals, []string{"PtahEnums", "Mood", "Mood2", "T"})
}

// Two names can derive one Go name. The annotation reader refuses two tables
// of one struct, and the Go compiler two types of one name.
func TestRender_EachTypeHasItsOwnName(t *testing.T) {
	tests := []struct {
		name string
		db   schemamodel.Database
		want []string
	}{
		{
			name: "an underscore, a dot and a dash",
			db: schemamodel.Database{Tables: []schemamodel.Table{
				{StructName: "foo_a", Name: "foo_a"}, {StructName: "foo.a", Name: "foo.a"}, {StructName: "foo-a", Name: "foo-a"},
			}},
			want: []string{"FooA", "FooA2", "FooA3"},
		},
		{
			name: "a table that has the numbered name",
			db: schemamodel.Database{Tables: []schemamodel.Table{
				{StructName: "docs", Name: "docs"}, {StructName: "docs.", Name: "docs."}, {StructName: "Docs2", Name: "docs2"},
			}},
			want: []string{"Docs", "Docs2", "Docs22"},
		},
		{
			name: "a table and an enum",
			db: schemamodel.Database{
				Enums:  []schemamodel.Enum{{Name: "mood", Values: []string{"ok"}}},
				Tables: []schemamodel.Table{{StructName: "Mood", Schema: "app", Name: "mood"}},
			},
			want: []string{"PtahEnums", "Mood", "Mood2"},
		},
		{
			name: "a table named after the struct of the enums",
			db: schemamodel.Database{
				Enums:  []schemamodel.Enum{{Name: "mood", Values: []string{"ok"}}},
				Tables: []schemamodel.Table{{StructName: "PtahEnums", Name: "ptah_enums"}},
			},
			want: []string{"PtahEnums", "Mood", "PtahEnums2"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			source, parsed := renderPerTable(c, &test.db, "postgres")

			c.Assert(typeNames(source), qt.ContentEquals, test.want)
			c.Assert(parsed.Tables, qt.HasLen, len(test.db.Tables))
		})
	}
}

func TestRender_LeavesSameNamedEnumsInTheirSchemas(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Enums: []schemamodel.Enum{
			{Schema: "app", Name: "mood", Values: []string{"ok"}},
			{Schema: "extra", Name: "mood", Values: []string{"bad"}},
		},
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "T", FieldName: "AppMood", Name: "app_mood", Type: "app.mood"},
			{StructName: "T", FieldName: "ExtraMood", Name: "extra_mood", Type: "extra.mood", TypeRawSQL: true},
			{StructName: "T", FieldName: "ExtraMoods", Name: "extra_moods", Type: "extra.mood[]", TypeRawSQL: true},
		},
	}

	source, parsed := renderPerTable(c, db, "postgres")
	c.Assert(parsed.Enums, qt.HasLen, 2)
	c.Check(parsed.Enums[0].Name, qt.Equals, "app.mood")
	c.Check(parsed.Enums[1].Name, qt.Equals, "extra.mood")
	c.Assert(parsed.Fields, qt.HasLen, 3)
	c.Check(parsed.Fields[0].Type, qt.Equals, "app.mood")
	c.Check(parsed.Fields[1].Type, qt.Equals, "extra.mood")
	c.Check(parsed.Fields[2].Type, qt.Equals, "extra.mood[]")
	c.Check(source, qt.Matches, `(?s).*AppMood\s+Mood\s.*ExtraMood\s+Mood2\s.*`)
}

func TestRender_RefusesUnrepresentableEnumLabels(t *testing.T) {
	for _, label := range []string{"a,b", " padded", "trailing ", ""} {
		t.Run(strconv.Quote(label), func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{Enums: []schemamodel.Enum{{Schema: "extra", Name: "mood", Values: []string{"ok", label}}}}
			opts := goschematogo.Options{Annotations: builtintest.Annotations(), Dialect: "postgres"}
			files, err := goschematogo.Render(c.Context(), db, opts)
			c.Assert(err, qt.IsNotNil)
			c.Check(err.Error(), qt.Contains, "extra.mood")
			c.Check(err.Error(), qt.Contains, "label "+strconv.Quote(label))
			c.Check(files, qt.IsNil)
		})
	}
}

func TestRender_InlineEnumKeepsUnrepresentableLabelsInColumnType(t *testing.T) {
	c := qt.New(t)
	const enumType = "ENUM('a,b',' c','')"
	db := &schemamodel.Database{
		Enums:  []schemamodel.Enum{{Name: "enum_labels", Values: []string{"a,b", " c", ""}}},
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{{StructName: "T", FieldName: "Label", Name: "label", Type: enumType}},
	}
	_, parsed := renderPerTable(c, db, "mysql")
	c.Assert(parsed.Fields[0].Type, qt.Equals, enumType)
}

package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
)

// dottedLive and dottedDeclared are one state on both sides of a comparison: a
// table whose name and one of whose columns hold a dot, beside a table that a
// pattern read as separate parts would name.
func dottedLive() *catalog.Database {
	return &catalog.Database{Tables: []catalog.Table{
		{Schema: "public", Name: "a.b", Type: "TABLE", Columns: []catalog.Column{{Name: "id"}, {Name: "y"}, {Name: "c.d"}}},
		{Schema: "a", Name: "b", Type: "TABLE", Columns: []catalog.Column{{Name: "id"}, {Name: "y"}}},
	}}
}

func dottedDeclared() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Dotted", Schema: "public", Name: "a.b"}, {StructName: "Plain", Schema: "a", Name: "b"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Dotted", Name: "id", Type: "INT"}, {StructName: "Dotted", Name: "y", Type: "INT"},
			{StructName: "Dotted", Name: "c.d", Type: "INT"},
			{StructName: "Plain", Name: "id", Type: "INT"}, {StructName: "Plain", Name: "y", Type: "INT"},
		},
	}
}

// liveColumns and declaredColumns list what is left, as schema/table/column.
func liveColumns(database *catalog.Database) []string {
	var left []string
	for _, table := range database.Tables {
		for _, column := range table.Columns {
			left = append(left, table.Schema+"/"+table.Name+"/"+column.Name)
		}
	}
	return left
}

func declaredColumns(database *schemamodel.Database) []string {
	tables := make(map[string]string)
	for _, table := range database.Tables {
		tables[table.StructName] = table.Schema + "/" + table.Name + "/"
	}
	var left []string
	for _, field := range database.Fields {
		left = append(left, tables[field.StructName]+field.Name)
	}
	return left
}

// A name that holds a dot is written in double quotes, and the quoted part is
// one part of the pattern. Both sides of a comparison have to read it so: a
// pattern that leaves a column out of one side plans a change of it.
func TestExclude_QuotedPart_HappyPath(t *testing.T) {
	const id, y, cd, otherID, otherY = "public/a.b/id", "public/a.b/y", "public/a.b/c.d", "a/b/id", "a/b/y"
	tests := []struct {
		name          string
		pattern       string
		defaultSchema string
		want          []string
	}{
		{name: "a column of a quoted table", pattern: `public."a.b".y`, want: []string{id, cd, otherID, otherY}},
		{name: "a quoted column of a quoted table", pattern: `public."a.b"."c.d"`, want: []string{id, y, otherID, otherY}},
		{name: "a quoted table with a selector", pattern: `public."a.b".y[type=column]`, want: []string{id, cd, otherID, otherY}},
		{name: "every column of a quoted table", pattern: `*."a.b".*`, want: []string{otherID, otherY}},
		{name: "the bare spelling of three parts", pattern: `a.b.y`, want: []string{id, cd, otherID}},
		{name: "a column on a connection bound to the schema", pattern: `"a.b".y`, defaultSchema: "public",
			want: []string{id, cd, otherID, otherY}},
		{name: "a table on a connection bound to the schema", pattern: `"a.b"`, defaultSchema: "public",
			want: []string{otherID, otherY}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			live, err := atlasfilter.ExcludeDatabaseWithDefaultSchema(ownerSelections(), dottedLive(), []string{test.pattern}, test.defaultSchema)
			c.Assert(err, qt.IsNil)
			c.Assert(liveColumns(live), qt.DeepEquals, test.want)

			declared, err := atlasfilter.ExcludeGeneratedWithDefaultSchema(ownerSelections(), dottedDeclared(), []string{test.pattern}, test.defaultSchema)
			c.Assert(err, qt.IsNil)
			c.Assert(declaredColumns(declared), qt.DeepEquals, test.want)
		})
	}
}

// Quotes hide a dot only when they enclose the whole part. The community binary
// refuses any other use of them, so the dots behind such a quote still count.
func TestExclude_QuotedPart_FailurePath(t *testing.T) {
	tests := []struct {
		name          string
		pattern       string
		defaultSchema string
		want          string
	}{
		{name: "a part behind the column", pattern: `public."a.b".y.z`,
			want: `too many parts in pattern "public.\\"a.b\\".y.z": .*`},
		{name: "text behind the closing quote", pattern: `public."a.b"c.d`,
			want: `too many parts in pattern "public.\\"a.b\\"c.d": .*`},
		{name: "a quote in the middle of a part", pattern: `public.x"a.b".y`,
			want: `too many parts in pattern "public.x\\"a.b\\".y": .*`},
		{name: "a quote that is not closed", pattern: `public."a.b.y`,
			want: `too many parts in pattern "public.\\"a.b.y": .*`},
		{name: "a schema the connection already names", pattern: `public."a.b".y`, defaultSchema: "public",
			want: `too many parts in pattern "public.\\"a.b\\".y": .*; write "\\"a.b\\".y"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			live, err := atlasfilter.ExcludeDatabaseWithDefaultSchema(ownerSelections(), dottedLive(), []string{test.pattern}, test.defaultSchema)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(live, qt.IsNil)
		})
	}
}

package atlasfilter_test

import (
	"errors"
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
		{name: "each part of a plain name in quotes", pattern: `"a"."b"."y"`, want: []string{id, y, cd, otherID}},
		{name: "columns with a dot of every table", pattern: `*.*."*.*"`, want: []string{id, y, otherID, otherY}},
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

// accountsLive and accountsDeclared are one state on both sides of a
// comparison, where some names that begin with acc need quotes and others do
// not. A selection that met only one kind of them would let a plan drop the
// other.
func accountsLive() *catalog.Database {
	return &catalog.Database{
		Tables: []catalog.Table{
			{Schema: "public", Name: "acc.old", Type: "TABLE"}, {Schema: "public", Name: "accounts", Type: "TABLE"},
			{Schema: "public", Name: "tmp", Type: "TABLE"},
		},
		Views: []catalog.View{{Schema: "public", Name: "acc.v"}, {Schema: "public", Name: "accview"}, {Schema: "public", Name: "v"}},
		Functions: []catalog.Function{
			{Schema: "public", Name: "acc.f"}, {Schema: "public", Name: "accfunction"}, {Schema: "public", Name: "f"},
		},
		Roles: []catalog.Role{{Name: "acc.role"}, {Name: "accrole"}, {Name: "role"}},
	}
}

func accountsDeclared() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Old", Schema: "public", Name: "acc.old"}, {StructName: "Accounts", Schema: "public", Name: "accounts"},
			{StructName: "Tmp", Schema: "public", Name: "tmp"},
		},
		Views:     []schemamodel.View{{Name: `public."acc.v"`}, {Name: "public.accview"}, {Name: "public.v"}},
		Functions: []schemamodel.Function{{Name: `public."acc.f"`}, {Name: "public.accfunction"}, {Name: "public.f"}},
		Roles:     []schemamodel.Role{{Name: "acc.role"}, {Name: "accrole"}, {Name: "role"}},
	}
}

func liveNames(database *catalog.Database) []string {
	var left []string
	for _, table := range database.Tables {
		left = append(left, table.Name)
	}
	for _, view := range database.Views {
		left = append(left, view.Name)
	}
	for _, function := range database.Functions {
		left = append(left, function.Name)
	}
	for _, role := range database.Roles {
		left = append(left, role.Name)
	}
	return left
}

func declaredNames(database *schemamodel.Database) []string {
	var left []string
	for _, table := range database.Tables {
		left = append(left, table.Name)
	}
	for _, view := range database.Views {
		left = append(left, view.Name)
	}
	for _, function := range database.Functions {
		left = append(left, function.Name)
	}
	for _, role := range database.Roles {
		left = append(left, role.Name)
	}
	return left
}

// A wildcard names what it matches in the stored name, whether the pattern or
// the name is written in quotes.
func TestExclude_WildcardAndQuotes_HappyPath(t *testing.T) {
	const publicView, publicFunction = `public."acc.v"`, `public."acc.f"`
	tests := []struct {
		name          string
		pattern       string
		defaultSchema string
		live          []string
		declared      []string
	}{
		{name: "in quotes on a connection bound to the schema", pattern: `"acc*"`, defaultSchema: "public",
			live: []string{"tmp", "v", "f", "role"}, declared: []string{"tmp", "public.v", "public.f", "role"}},
		{name: "without quotes on a connection bound to the schema", pattern: `acc*`, defaultSchema: "public",
			live: []string{"tmp", "v", "f", "role"}, declared: []string{"tmp", "public.v", "public.f", "role"}},
		{name: "in quotes behind the schema", pattern: `public."acc*"`,
			live:     []string{"tmp", "v", "f", "acc.role", "accrole", "role"},
			declared: []string{"tmp", "public.v", "public.f", "acc.role", "accrole", "role"}},
		{name: "without quotes behind the schema", pattern: `public.acc*`,
			live:     []string{"tmp", "v", "f", "acc.role", "accrole", "role"},
			declared: []string{"tmp", "public.v", "public.f", "acc.role", "accrole", "role"}},
		{name: "in quotes with a type", pattern: `"acc*"[type=table]`, defaultSchema: "public",
			live: []string{"tmp", "acc.v", "accview", "v", "acc.f", "accfunction", "f", "acc.role", "accrole", "role"},
			declared: []string{"tmp", publicView, "public.accview", "public.v", publicFunction, "public.accfunction", "public.f",
				"acc.role", "accrole", "role"}},
		{name: "a role in quotes", pattern: `"acc.*"[type=role]`, defaultSchema: "public",
			live: []string{"acc.old", "accounts", "tmp", "acc.v", "accview", "v", "acc.f", "accfunction", "f", "accrole", "role"},
			declared: []string{"acc.old", "accounts", "tmp", publicView, "public.accview", "public.v",
				publicFunction, "public.accfunction", "public.f", "accrole", "role"}},
		{name: "every schema in quotes", pattern: `"*"[type=schema]`, defaultSchema: "public",
			live: []string{"acc.role", "accrole", "role"}, declared: []string{"acc.role", "accrole", "role"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			live, err := atlasfilter.ExcludeDatabaseWithDefaultSchema(ownerSelections(), accountsLive(), []string{test.pattern}, test.defaultSchema)
			c.Assert(err, qt.IsNil)
			c.Assert(liveNames(live), qt.DeepEquals, test.live)

			declared, err := atlasfilter.ExcludeGeneratedWithDefaultSchema(ownerSelections(), accountsDeclared(), []string{test.pattern}, test.defaultSchema)
			c.Assert(err, qt.IsNil)
			c.Assert(declaredNames(declared), qt.DeepEquals, test.declared)
		})
	}
}

// A server that reads names without regard to case reads them so inside quotes
// too.
func TestExclude_WildcardAndQuotes_FoldsNames(t *testing.T) {
	c := qt.New(t)
	scope := atlasfilter.Scope{Selections: ownerSelections(), Exclude: []string{`"ACC*"`}, DefaultSchema: "public",
		Dialect: "mysql", NameFolding: catalog.NameFoldingFolds}

	live, _, err := atlasfilter.ExcludeDatabaseScopeReport(accountsLive(), scope)

	c.Assert(err, qt.IsNil)
	c.Assert(liveNames(live), qt.DeepEquals, []string{"tmp", "v", "f", "role"})
}

// A star in quotes leaves a whole kind out as a bare one does, so a run that
// drops a table with such an object in it is refused for both.
func TestRefuseDroppedChildren_QuotedStar(t *testing.T) {
	c := qt.New(t)
	scope := atlasfilter.Scope{Selections: ownerSelections(), Exclude: []string{`"*"[type=trigger]`}, DefaultSchema: "public"}
	read := func() (*catalog.Database, error) {
		return &catalog.Database{Triggers: []catalog.Trigger{{Schema: "public", Table: "accounts", Name: "audit"}}}, nil
	}

	err := atlasfilter.RefuseDroppedChildren(scope, []atlasfilter.Resource{{Schema: "public", Name: "accounts", Types: []string{"table"}}}, read)

	refusal, refused := errors.AsType[*atlasfilter.DroppedChildError](err)
	c.Assert(refused, qt.IsTrue)
	c.Assert(refusal.Children, qt.HasLen, 1)
	c.Assert(refusal.Children[0].Selector, qt.Equals, `"*"[type=trigger]`)
}

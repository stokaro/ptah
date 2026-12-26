package atlasfilter_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/builtintest"
)

func declaredTables(names ...string) *schemamodel.Database {
	db := &schemamodel.Database{}
	for _, name := range names {
		db.Tables = append(db.Tables, schemamodel.Table{Name: name, StructName: name})
	}
	return db
}

func readTables(names ...string) *catalog.Database {
	db := &catalog.Database{}
	for _, name := range names {
		db.Tables = append(db.Tables, catalog.Table{Name: name})
	}
	return db
}

func keptDeclaredNames(db *schemamodel.Database) string {
	names := make([]string, 0, len(db.Tables))
	for _, table := range db.Tables {
		names = append(names, table.QualifiedName())
	}
	slices.Sort(names)
	return strings.Join(names, ",")
}

func keptTableNames(db *catalog.Database) string {
	names := tableNames(db.Tables)
	slices.Sort(names)
	return strings.Join(names, ",")
}

// boundSchemaRow is one selector on a connection to the database users, with the
// tables of each side and the ones that stay.
type boundSchemaRow struct {
	name                       string
	selector                   string
	declared, read             []string
	wantDeclared, wantRead     string
	folding                    catalog.NameFolding
	everySchema, realmRelative bool
}

var boundSchemaRows = []boundSchemaRow{
	{
		name: "a table on both sides", selector: "users",
		declared: []string{"users", "b"}, read: []string{"users", "b", "c"},
		wantDeclared: "b", wantRead: "b,c",
	},
	{
		name: "a table to create", selector: "users",
		declared: []string{"users", "b"}, read: []string{"b", "c"},
		wantDeclared: "b", wantRead: "b,c",
	},
	{
		name: "a table to drop", selector: "users",
		declared: []string{"b"}, read: []string{"users", "b", "c"},
		wantDeclared: "b", wantRead: "b,c",
	},
	{
		name: "a glob, which meets the qualified name of every table", selector: "u*",
		declared: []string{"b"}, read: []string{"units", "b", "c"},
		wantDeclared: "", wantRead: "",
	},
	{
		name: "no such table", selector: "users",
		declared: []string{"a"}, read: []string{"b"},
		wantDeclared: "", wantRead: "",
	},
	{
		name: "the schema by type", selector: "users[type=schema]",
		declared: []string{"users", "b"}, read: []string{"users", "b", "c"},
		wantDeclared: "", wantRead: "",
	},
	{
		name: "names the server folds", selector: "Users", folding: catalog.NameFoldingFolds,
		declared: []string{"users", "b"}, read: []string{"users", "b", "c"},
		wantDeclared: "b", wantRead: "b,c",
	},
	{
		name: "a connection to every schema", selector: "users", everySchema: true,
		declared: []string{"users", "b"}, read: []string{"b", "c"},
		wantDeclared: "", wantRead: "",
	},
	{
		name: "patterns that count from the realm", selector: "users", realmRelative: true,
		declared: []string{"users", "b"}, read: []string{"b", "c"},
		wantDeclared: "", wantRead: "",
	},
}

// TestExclusion_DecideBoundSchema gives both sides of a comparison one meaning
// of a selector that is the name of the connected schema. Decided by each side
// alone, the side without the table would lose everything it holds.
func TestExclusion_DecideBoundSchema(t *testing.T) {
	for _, test := range boundSchemaRows {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			exclusion, err := atlasfilter.NewExclusion(builtintest.Runtime(), []string{test.selector})
			c.Assert(err, qt.IsNil)
			declared, read := declaredTables(test.declared...), readTables(test.read...)
			naming := atlasfilter.Naming{
				DefaultSchema: "users", Dialect: "mysql", NameFolding: test.folding,
				EverySchema: test.everySchema, RealmRelative: test.realmRelative,
			}

			naming.BoundSchema, err = exclusion.DecideBoundSchema(naming, declared, read)

			c.Assert(err, qt.IsNil)
			keptDeclared, _, err := exclusion.Desired(declared, naming)
			c.Assert(err, qt.IsNil)
			keptRead, _, err := exclusion.Observed(read, naming)
			c.Assert(err, qt.IsNil)
			c.Assert(keptDeclaredNames(keptDeclared), qt.Equals, test.wantDeclared)
			c.Assert(keptTableNames(keptRead), qt.Equals, test.wantRead)
		})
	}
}

// TestScope_DecideBoundSchema is the same decision for a caller with a scope.
func TestScope_DecideBoundSchema(t *testing.T) {
	for _, test := range []struct {
		name           string
		declared, read []string
	}{
		{name: "a table to create", declared: []string{"users", "b"}, read: []string{"b", "c"}},
		{name: "a table to drop", declared: []string{"b"}, read: []string{"users", "b", "c"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared, read := declaredTables(test.declared...), readTables(test.read...)
			scope := atlasfilter.Scope{Selections: selectext.None(), Exclude: []string{"users"}, DefaultSchema: "users", Dialect: "mysql"}

			decided, err := scope.DecideBoundSchema([]*schemamodel.Database{declared, nil}, []*catalog.Database{nil, read})

			c.Assert(err, qt.IsNil)
			scope.BoundSchema = decided
			keptDeclared, _, err := atlasfilter.ExcludeGeneratedScopeReport(declared, scope)
			c.Assert(err, qt.IsNil)
			keptRead, _, err := atlasfilter.ExcludeDatabaseScopeReport(read, scope)
			c.Assert(err, qt.IsNil)
			c.Assert(keptDeclaredNames(keptDeclared), qt.Equals, "b")
			c.Assert(keptTableNames(keptRead), qt.Equals, "b,c")
		})
	}
}

// TestExcludeOfATableNamedAsTheSchema_OnAServerThatFoldsNames reads the
// connected database under another spelling of its name. It is still the schema
// of the connection, so the selector names the table.
func TestExcludeOfATableNamedAsTheSchema_OnAServerThatFoldsNames(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{Tables: []catalog.Table{{Schema: "users", Name: "users"}, {Schema: "users", Name: "b"}}}

	got, _, err := atlasfilter.ExcludeDatabaseScopeReport(read, atlasfilter.Scope{
		Selections: selectext.None(), Exclude: []string{"users"}, DefaultSchema: "Users", Dialect: "mysql", NameFolding: catalog.NameFoldingFolds,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(keptTableNames(got), qt.Equals, "users.b")
}

// TestScopeDatabase_KeepsTheMeaningOfASelectorPastTheInclusion includes one table
// and excludes another that has the name of the database. The inclusion takes
// the excluded table out first, and its selector must not turn to the database.
func TestScopeDatabase_KeepsTheMeaningOfASelectorPastTheInclusion(t *testing.T) {
	c := qt.New(t)

	got, err := atlasfilter.ScopeDatabase(readTables("users", "b", "c"), atlasfilter.Scope{
		Selections: ownerSelections(), Include: []string{"b"}, Exclude: []string{"users"}, DefaultSchema: "users", Dialect: "mysql",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(keptTableNames(got), qt.Equals, "b")
}

// TestExcludeSchemaThatOneSideDoesNotList filters the objects of a schema that
// a SQL document names on its tables and does not declare, while the read lists
// it. A connection to every schema and one with public in its URL agree.
func TestExcludeSchemaThatOneSideDoesNotList(t *testing.T) {
	for _, test := range []struct {
		name     string
		selector string
		realm    bool
	}{
		{name: "the schema", selector: "app"},
		{name: "the schema from the realm", selector: "app", realm: true},
		{name: "the schema by type", selector: "app[type=schema]", realm: true},
		{name: "a glob", selector: "ap*", realm: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := &schemamodel.Database{
				Tables: []schemamodel.Table{{Schema: "app", Name: "a", StructName: "A"}, {Name: "users", StructName: "Users"}},
				Views:  []schemamodel.View{{Name: "app.names", Body: "SELECT 1"}},
				Enums:  []schemamodel.Enum{{Schema: "app", Name: "mood", Values: []string{"ok"}}},
			}
			read := &catalog.Database{
				Schemas: []catalog.Schema{{Name: "app"}, {Name: "public"}},
				Tables:  []catalog.Table{{Schema: "app", Name: "a"}, {Schema: "public", Name: "users"}},
			}
			scope := atlasfilter.Scope{
				Selections: selectext.None(), Exclude: []string{test.selector}, DefaultSchema: "public", RealmRelativePatterns: test.realm, Dialect: "postgres",
			}

			keptDeclared, _, err := atlasfilter.ExcludeGeneratedScopeReport(declared, scope)
			c.Assert(err, qt.IsNil)
			keptRead, _, err := atlasfilter.ExcludeDatabaseScopeReport(read, scope)
			c.Assert(err, qt.IsNil)

			c.Assert(keptDeclaredNames(keptDeclared), qt.Equals, "users")
			c.Assert(keptDeclared.Views, qt.HasLen, 0)
			c.Assert(keptDeclared.Enums, qt.HasLen, 0)
			c.Assert(keptRead.Schemas, qt.DeepEquals, []catalog.Schema{{Name: "public"}})
			c.Assert(keptTableNames(keptRead), qt.Equals, "public.users")
		})
	}
}

// TestExcludeDeclaredExtensionWithTheInstalledOne excludes a schema and compares
// the declared pg_trgm with the one the database holds. A database has one
// extension of a name, so the two leave together, and one that stays is not
// moved into the excluded schema.
func TestExcludeDeclaredExtensionWithTheInstalledOne(t *testing.T) {
	for _, test := range []struct {
		name         string
		selector     string
		declared     []installed
		read         []installed
		wantDeclared string
		wantRead     string
	}{
		{
			name: "declared without a schema, installed outside the excluded one", selector: "public",
			declared: []installed{{name: "pg_trgm"}}, read: []installed{{schema: "extensions", name: "pg_trgm", version: "1.6"}},
			wantDeclared: "extensions.pg_trgm:", wantRead: "extensions.pg_trgm:1.6",
		},
		{
			name: "every object of the schema", selector: "public.*",
			declared: []installed{{name: "pg_trgm"}}, read: []installed{{schema: "extensions", name: "pg_trgm", version: "1.6"}},
			wantDeclared: "extensions.pg_trgm:", wantRead: "extensions.pg_trgm:1.6",
		},
		{
			name: "declared without a schema, installed in the excluded one", selector: "extensions",
			declared: []installed{{name: "pg_trgm"}}, read: []installed{{schema: "extensions", name: "pg_trgm", version: "1.6"}},
			wantDeclared: "", wantRead: "",
		},
		{
			name: "declared in another schema than it is installed in", selector: "public",
			declared: []installed{{schema: "extensions", name: "pg_trgm"}}, read: []installed{{schema: "public", name: "pg_trgm", version: "1.6"}},
			wantDeclared: "", wantRead: "",
		},
		{
			name: "not installed", selector: "public", declared: []installed{{name: "pg_trgm"}},
			wantDeclared: "", wantRead: "",
		},
		{
			name: "not installed, declared outside the excluded schema", selector: "public", declared: []installed{{schema: "extensions", name: "pg_trgm"}},
			wantDeclared: "extensions.pg_trgm:", wantRead: "",
		},
		{
			name: "the extension by name", selector: "pg_trgm",
			declared: []installed{{name: "pg_trgm"}}, read: []installed{{schema: "extensions", name: "pg_trgm", version: "1.6"}},
			wantDeclared: "", wantRead: "",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := withReadExtensions(readTables("users"), test.read...)
			scope := atlasfilter.Scope{
				Selections: ownerSelections(), Exclude: []string{test.selector}, DefaultSchema: "public", RealmRelativePatterns: true,
				Dialect: "postgres", LiveKeys: atlasfilter.KeysOf(read),
			}

			keptDeclared, _, err := atlasfilter.ExcludeGeneratedScopeReport(withDeclaredExtensions(declaredTables("users"), test.declared...), scope)
			c.Assert(err, qt.IsNil)
			keptRead, _, err := atlasfilter.ExcludeDatabaseScopeReport(read, scope)
			c.Assert(err, qt.IsNil)

			c.Assert(strings.Join(declaredExtensions(keptDeclared), ","), qt.Equals, test.wantDeclared)
			c.Assert(strings.Join(readExtensions(keptRead), ","), qt.Equals, test.wantRead)
		})
	}
}

// TestUnreadViewsKept_AsksTheWholeReadWhatASelectorNames excludes dbo from a
// database that holds a table dbo. The view without a definition stays, though
// no view has the name.
func TestUnreadViewsKept_AsksTheWholeReadWhatASelectorNames(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{
		Tables:      []catalog.Table{{Schema: "dbo", Name: "dbo"}},
		UnreadViews: []catalog.UnreadView{{Schema: "dbo", Name: "secret"}},
	}

	got, err := atlasfilter.UnreadViewsKept(read, atlasfilter.Scope{
		Selections: ownerSelections(), Exclude: []string{"dbo"}, DefaultSchema: "dbo", Dialect: "sqlserver",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(unreadViewNames(got), qt.DeepEquals, []string{"dbo.secret"})
}

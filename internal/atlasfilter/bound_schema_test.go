package atlasfilter_test

import (
	"regexp"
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

func declaredNamed(names ...string) *schemamodel.Database {
	db := &schemamodel.Database{}
	for _, name := range names {
		db.Tables = append(db.Tables, schemamodel.Table{Name: name, StructName: name})
	}
	return db
}

func readNamed(names ...string) *catalog.Database {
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

// boundSchemaRow is one selector on a connection to the schema shop_test, with
// the tables of each side and the ones that stay.
type boundSchemaRow struct {
	name                       string
	selector                   string
	declared, read             []string
	wantDeclared, wantRead     string
	wantSchemas                int
	folding                    catalog.NameFolding
	everySchema, realmRelative bool
	dev                        string
}

// TestExclude_NamesTheBoundSchema_HappyPath filters both sides of a comparison
// by a selector that matches the name of the connected schema. The two sides
// hold different tables, and the selector has to mean the same on each.
func TestExclude_NamesTheBoundSchema_HappyPath(t *testing.T) {
	for _, test := range []boundSchemaRow{
		{name: "the name", selector: "shop_test", declared: []string{"a"}, read: []string{"b"}},
		{name: "the name by type", selector: "shop_test[type=schema]", declared: []string{"a", "shop_test"}, read: []string{"b"}},
		{name: "a glob by type", selector: "*_test[type=schema]", declared: []string{"a"}, read: []string{"b"}},
		{name: "everything", selector: "*", declared: []string{"a"}, read: []string{"b"}},
		{name: "both types", selector: "shop_test[type=schema|table]", declared: []string{"a", "shop_test"}, read: []string{"b"}},
		{name: "a glob over every qualified name", selector: "shop*", declared: []string{"a"}, read: []string{"b", "shop_test"}},
		{
			name: "a glob over tables by type", selector: "*_test[type=table]", declared: []string{"a", "load_test"}, read: []string{"b", "unit_test"},
			wantDeclared: "a", wantRead: "b", wantSchemas: 1,
		},
		{
			name: "a glob that does not match the schema", selector: "*_log", declared: []string{"a"}, read: []string{"b", "b_log"},
			wantDeclared: "a", wantRead: "b", wantSchemas: 1,
		},
		{
			name: "the table by type", selector: "shop_test[type=table]", declared: []string{"a", "shop_test"}, read: []string{"b"},
			wantDeclared: "a", wantRead: "b", wantSchemas: 1,
		},
		{
			name: "a glob over the name of the dev database", selector: "*_test", dev: "shop_test", wantSchemas: 1,
			declared: []string{"a", "load_test"}, read: []string{"b", "unit_test"}, wantDeclared: "a", wantRead: "b",
		},
		{
			name: "a glob over a folded name of the dev database", selector: "*_test", dev: "SHOP_test", folding: catalog.NameFoldingFolds, wantSchemas: 1,
			declared: []string{"a"}, read: []string{"b", "unit_test"}, wantDeclared: "a", wantRead: "b",
		},
		{name: "the name of the dev database", selector: "shop_test", dev: "shop_test", declared: []string{"a"}, read: []string{"b"}},
		{name: "a glob by type over the dev database", selector: "*_test[type=schema]", dev: "shop_test", declared: []string{"a"}, read: []string{"b"}},
		{name: "a glob over every name in the dev database", selector: "shop*", dev: "shop_test", declared: []string{"a"}, read: []string{"b"}},
		{name: "a name the server folds", selector: "SHOP_test", folding: catalog.NameFoldingFolds, declared: []string{"a"}, read: []string{"b"}},
		{name: "a glob on a connection to every schema", selector: "*_test", everySchema: true, declared: []string{"a"}, read: []string{"b"}},
		{name: "a glob that counts from the realm", selector: "*_test", realmRelative: true, declared: []string{"a"}, read: []string{"b"}},
		{name: "a table on a connection to every schema", selector: "shop_test", everySchema: true, declared: []string{"a", "shop_test"}, read: []string{"b"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			exclusion, err := atlasfilter.NewExclusion(builtintest.Runtime(), []string{test.selector})
			c.Assert(err, qt.IsNil)
			naming := atlasfilter.Naming{
				DefaultSchema: "shop_test", Dialect: "mysql", NameFolding: test.folding,
				EverySchema: test.everySchema, RealmRelative: test.realmRelative, DevSchema: test.dev,
			}

			read := readNamed(test.read...)
			read.Schemas = []catalog.Schema{{Name: "shop_test"}}

			keptDeclared, _, err := exclusion.Desired(declaredNamed(test.declared...), naming)
			c.Assert(err, qt.IsNil)
			keptRead, _, err := exclusion.Observed(read, naming)
			c.Assert(err, qt.IsNil)

			c.Assert(keptDeclaredNames(keptDeclared), qt.Equals, test.wantDeclared)
			c.Assert(keptTableNames(keptRead), qt.Equals, test.wantRead)
			c.Assert(keptRead.Schemas, qt.HasLen, test.wantSchemas)
		})
	}
}

// TestExclude_NamesTheBoundSchemaOfAnEmptyState names a schema that neither side
// lists or has an object in. The selector still names something, so no run is
// refused for a selector that protects nothing.
func TestExclude_NamesTheBoundSchemaOfAnEmptyState(t *testing.T) {
	c := qt.New(t)
	scope := atlasfilter.Scope{Selections: selectext.None(), Exclude: []string{"main"}, DefaultSchema: "main", Dialect: "sqlite"}

	_, readReport, err := atlasfilter.ExcludeDatabaseScopeReport(&catalog.Database{}, scope)
	c.Assert(err, qt.IsNil)
	_, declaredReport, err := atlasfilter.ExcludeGeneratedScopeReport(&schemamodel.Database{}, scope)
	c.Assert(err, qt.IsNil)

	c.Assert(readReport.Unmatched, qt.HasLen, 0)
	c.Assert(declaredReport.Unmatched, qt.HasLen, 0)
}

// TestExclude_NamesTheBoundSchema_FailurePath refuses a selector that can mean
// the connected schema and objects in it: a name that both have, and a pattern
// that matches the schema, whatever the schema holds.
func TestExclude_NamesTheBoundSchema_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name     string
		selector string
		folding  catalog.NameFolding
		read     *catalog.Database
		schema   string
		kind     string
	}{
		{name: "a pattern over the end of the name", selector: "*sers", read: readNamed("b"), schema: "users"},
		{name: "a pattern with one open character", selector: "user?", read: readNamed("b"), schema: "users"},
		{name: "a pattern with a class", selector: "[tu]sers", read: readNamed("b"), schema: "users"},
		{name: "a pattern over the second name of the schema", selector: "*pp", read: readNamed("b"), schema: "app"},
		{name: "a quoted name", selector: `"my-app"`, read: readNamed("my-app"), schema: "my-app", kind: "table"},
		{name: "a function", selector: "users", read: &catalog.Database{Functions: []catalog.Function{{Name: "users"}}}, schema: "users", kind: "function"},
		{name: "a sequence", selector: "users", read: &catalog.Database{Sequences: []catalog.Sequence{{Name: "users"}}}, schema: "users", kind: "sequence"},
		{name: "an enum", selector: "users", read: &catalog.Database{Enums: []catalog.Enum{{Name: "users"}}}, schema: "users", kind: "enum"},
		{
			name: "a table in the schema by a folded name", selector: "users", folding: catalog.NameFoldingFolds, schema: "users", kind: "table",
			read: &catalog.Database{Tables: []catalog.Table{{Schema: "USERS", Name: "users"}}},
		},
		{name: "a table", selector: "users", read: readNamed("users", "b"), schema: "users", kind: "table"},
		{name: "a table with its schema", selector: "users", read: &catalog.Database{Tables: []catalog.Table{{Schema: "users", Name: "users"}}}, schema: "users", kind: "table"},
		{name: "a view", selector: "users", read: &catalog.Database{Views: []catalog.View{{Name: "users"}}}, schema: "users", kind: "view"},
		{
			name: "a materialized view", selector: "users", schema: "users", kind: "materialized_view",
			read: &catalog.Database{MatViews: []catalog.MaterializedView{{Schema: "users", Name: "users"}}},
		},
		{name: "a name the server folds", selector: "Users", folding: catalog.NameFoldingFolds, read: readNamed("users"), schema: "users", kind: "table"},
		{name: "the second name of the schema", selector: "app", read: readNamed("app"), schema: "app", kind: "table"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			exclusion, err := atlasfilter.NewExclusion(builtintest.Runtime(), []string{test.selector})
			c.Assert(err, qt.IsNil)

			_, _, err = exclusion.Observed(test.read, atlasfilter.Naming{
				DefaultSchema: "users", OtherNames: []string{"users", "app", "my-app"}, Dialect: "mysql", NameFolding: test.folding,
			})

			var ambiguous *atlasfilter.AmbiguousExcludeError
			c.Assert(err, qt.ErrorAs, &ambiguous)
			c.Assert(*ambiguous, qt.Equals, atlasfilter.AmbiguousExcludeError{Selector: test.selector, Schema: test.schema, Kind: test.kind})
		})
	}
}

// TestExcludeDeclared_NamesTheBoundSchema_FailurePath is the refusal for the
// objects of a declaration, which spells a schema in the name of a view.
func TestExcludeDeclared_NamesTheBoundSchema_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name     string
		dialect  string
		schema   string
		dev      string
		selector string
		declared *schemamodel.Database
		want     string
	}{
		{
			name: "a pattern", dialect: "postgres", schema: "shop_test", selector: "*_test", declared: declaredNamed("b"),
			want: `the exclude selector "*_test" from --exclude matches "shop_test", the schema of the connection: ` +
				`write "*_test[type=schema]" to leave out the schema, or the type of the objects to leave out in it, such as "*_test[type=table]"`,
		},
		{
			name: "a table with the name of the dev database", dialect: "mysql", schema: "users", dev: "users", selector: "users", declared: declaredNamed("users"),
			want: `the exclude selector "users" from --exclude names the dev database and a table in it: write "users[type=schema]" or "users[type=table]"`,
		},
		{
			name: "a function with its schema", dialect: "postgres", schema: "users", selector: "users",
			declared: &schemamodel.Database{Functions: []schemamodel.Function{{Name: "users.users"}}},
			want:     `the exclude selector "users" from --exclude names the schema of the connection and a function in it: write "users[type=schema]" or "users[type=function]"`,
		},
		{
			name: "a sequence", dialect: "postgres", schema: "users", selector: "users",
			declared: &schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "users"}}},
			want:     `the exclude selector "users" from --exclude names the schema of the connection and a sequence in it: write "users[type=schema]" or "users[type=sequence]"`,
		},
		{
			name: "an enum", dialect: "postgres", schema: "users", selector: "users",
			declared: &schemamodel.Database{Enums: []schemamodel.Enum{{Name: "users"}}},
			want:     `the exclude selector "users" from --exclude names the schema of the connection and an enum in it: write "users[type=schema]" or "users[type=enum]"`,
		},
		{
			name: "a bare name the catalog stores in capitals", dialect: "oracle", schema: "USERS", selector: "USERS", declared: declaredNamed("users"),
			want: `the exclude selector "USERS" from --exclude names the schema of the connection and a table in it: write "USERS[type=schema]" or "USERS[type=table]"`,
		},
		{
			name: "a table", dialect: "postgres", schema: "users", selector: "users", declared: declaredNamed("users", "b"),
			want: `the exclude selector "users" from --exclude names the schema of the connection and a table in it: write "users[type=schema]" or "users[type=table]"`,
		},
		{
			name: "a view", dialect: "postgres", schema: "users", selector: "users", declared: &schemamodel.Database{Views: []schemamodel.View{{Name: "users.users", Body: "SELECT 1"}}},
			want: `the exclude selector "users" from --exclude names the schema of the connection and a view in it: write "users[type=schema]" or "users[type=view]"`,
		},
		{
			name: "a view with a dot in its name", dialect: "postgres", schema: "shop.a", selector: `"shop.a"`,
			declared: &schemamodel.Database{Views: []schemamodel.View{{Name: `"shop.a"`, Body: "SELECT 1"}}},
			want: `the exclude selector "\"shop.a\"" from --exclude names the schema of the connection and a view in it: ` +
				`write "\"shop.a\"[type=schema]" or "\"shop.a\"[type=view]"`,
		},
		{
			name: "a materialized view", dialect: "postgres", schema: "users", selector: "users", declared: &schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{Name: "users", Body: "SELECT 1"}}},
			want: `the exclude selector "users" from --exclude names the schema of the connection and a materialized view in it: ` +
				`write "users[type=schema]" or "users[type=materialized_view]"`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, _, err := atlasfilter.ExcludeGeneratedScopeReport(test.declared, atlasfilter.Scope{
				Selections: selectext.None(), Exclude: []string{test.selector}, DefaultSchema: test.schema, Dialect: test.dialect, DevSchema: test.dev,
			})

			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
		})
	}
}

// TestExcludeRefusal_NamesTheSourceOfTheSelector says where the run read the
// selector it refuses, on each side of a comparison.
func TestExcludeRefusal_NamesTheSourceOfTheSelector(t *testing.T) {
	c := qt.New(t)
	sources := atlasfilter.ExcludeSources{}
	sources.Add("ptah.yaml", "users")
	scope := atlasfilter.Scope{
		Selections: selectext.None(), Exclude: []string{"users"}, ExcludeSources: sources, DefaultSchema: "users", Dialect: "mysql",
	}

	_, _, readErr := atlasfilter.ExcludeDatabaseScopeReport(readNamed("users"), scope)
	_, _, declaredErr := atlasfilter.ExcludeGeneratedScopeReport(declaredNamed("users"), scope)

	c.Assert(readErr, qt.ErrorMatches, `the exclude selector "users" from ptah\.yaml names the schema of the connection and a table in it: .*`)
	c.Assert(declaredErr, qt.ErrorMatches, `the exclude selector "users" from ptah\.yaml names the schema of the connection and a table in it: .*`)
}

// TestExclude_NamesTheBoundSchemaBesideOtherObjectsOfItsName leaves the schema
// out where only its owner, a grant, a role or an extension has its name, or a
// table of another schema.
func TestExclude_NamesTheBoundSchemaBesideOtherObjectsOfItsName(t *testing.T) {
	c := qt.New(t)
	read := withReadExtensions(&catalog.Database{
		Schemas:      []catalog.Schema{{Name: "hstore"}},
		Tables:       []catalog.Table{{Name: "keepme"}, {Schema: "other", Name: "hstore"}},
		Roles:        []catalog.Role{{Name: "hstore"}},
		ObjectOwners: []catalog.ObjectOwner{{Kind: "schema", Name: "hstore", Owner: "app"}},
		Grants:       []catalog.Grant{{Role: "app", Privilege: "USAGE", ObjectType: "SCHEMA", ObjectName: "hstore"}},
	}, installed{schema: "hstore", name: "hstore", version: "1.8"})

	got, _, err := atlasfilter.ExcludeDatabaseScopeReport(read, atlasfilter.Scope{
		Selections: ownerSelections(), Exclude: []string{"hstore"}, DefaultSchema: "hstore", Dialect: "postgres",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(keptTableNames(got), qt.Equals, "")
	c.Assert(got.Schemas, qt.HasLen, 0)
	c.Assert(got.Grants, qt.HasLen, 0)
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
		{name: "a glob over the end of the name", selector: "*pp", realm: true},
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
			read := withReadExtensions(readNamed("users"), test.read...)
			scope := atlasfilter.Scope{
				Selections: ownerSelections(), Exclude: []string{test.selector}, DefaultSchema: "public", RealmRelativePatterns: true,
				Dialect: "postgres", LiveKeys: atlasfilter.KeysOf(read),
			}

			keptDeclared, _, err := atlasfilter.ExcludeGeneratedScopeReport(withDeclaredExtensions(declaredNamed("users"), test.declared...), scope)
			c.Assert(err, qt.IsNil)
			keptRead, _, err := atlasfilter.ExcludeDatabaseScopeReport(read, scope)
			c.Assert(err, qt.IsNil)

			c.Assert(strings.Join(declaredExtensions(keptDeclared), ","), qt.Equals, test.wantDeclared)
			c.Assert(strings.Join(readExtensions(keptRead), ","), qt.Equals, test.wantRead)
		})
	}
}

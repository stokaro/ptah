package schemaprep_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tablelookup"
)

// constraintTables declares table items in schema app and, where second is
// set, the table of that schema called items too, with one constraint of
// type kind naming table and owned by struct owner.
func constraintTables(second, kind, table, owner string) *schemamodel.Database {
	tables := []schemamodel.Table{{StructName: "Items", Name: "items", Schema: "app"}}
	if second != "" {
		tables = append(tables, schemamodel.Table{StructName: "Others", Name: "items", Schema: second})
	}
	return &schemamodel.Database{
		Tables:      tables,
		Constraints: []schemamodel.Constraint{{Name: "items_c", Type: kind, Table: table, StructName: owner, Columns: []string{"id"}}},
	}
}

// A constraint naming its table as the schema declares it is accepted: by the
// qualified name, by a bare name only one table carries, and by its struct
// alone. A constraint naming no table is its struct's to place, whether or not
// the struct declares a table.
func TestValidateConstraintTables_HappyPath(t *testing.T) {
	tests := []struct {
		name, second, kind, table, owner string
	}{
		{name: "the qualified name", kind: "UNIQUE", table: "app.items"},
		{name: "a bare name one table carries", kind: "UNIQUE", table: "items"},
		{name: "the struct alone", kind: "PRIMARY KEY", owner: "Items"},
		{name: "a struct that declares no table", kind: "UNIQUE", owner: "Helper"},
		{name: "a foreign key", kind: "FOREIGN KEY", table: "app.items"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := constraintTables(test.second, test.kind, test.table, test.owner)

			err := schemaprep.ValidateConstraintTables(database)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Constraints[0].Table, qt.Equals, test.table)
		})
	}
}

// A nil database declares nothing to refuse.
func TestValidateConstraintTables_NilDatabase_HappyPath(t *testing.T) {
	c := qt.New(t)

	c.Assert(schemaprep.ValidateConstraintTables(nil), qt.IsNil)
}

// A constraint naming a table the schema does not declare is refused: another
// name, the name in another letter case or another schema, and a bare name
// two schemas carry, which names neither table.
func TestValidateConstraintTables_FailurePath(t *testing.T) {
	tests := []struct {
		name, second, kind, table, wantErr string
	}{
		{name: "another name", kind: "PRIMARY KEY", table: "nosuch",
			wantErr: `constraint "items_c" names table "nosuch", which the schema does not declare; a table is named as the schema declares it, letter case and schema included`},
		{name: "another letter case", kind: "UNIQUE", table: "app.ITEMS",
			wantErr: `constraint "items_c" names table "app.ITEMS", which the schema does not declare; .*`},
		{name: "another schema", kind: "CHECK", table: "other.items",
			wantErr: `constraint "items_c" names table "other.items", which the schema does not declare; .*`},
		{name: "a bare name two schemas carry", second: "billing", kind: "UNIQUE", table: "items",
			wantErr: `constraint "items_c" names table "items", which the schema does not declare; .*`},
		{name: "a foreign key with no owning table", kind: "FOREIGN KEY", table: "nosuch",
			wantErr: `invalid foreign key: constraint "items_c" has no owning table`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := constraintTables(test.second, test.kind, test.table, "")

			err := schemaprep.ValidateConstraintTables(database)

			c.Assert(err, qt.ErrorIs, schemaprep.ErrUndeclaredConstraintTable)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// relationReferences declares the table app.items, the views and the
// materialized views a row names, and a grant, a revocation, a denial and a
// trigger that each name their relation as items, with no schema.
func relationReferences(tables, views, matviews []string) *schemamodel.Database {
	grant := []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "items"}}
	database := &schemamodel.Database{
		Grants: grant, RevokedGrants: slices.Clone(grant), DeniedGrants: slices.Clone(grant),
		Triggers: []schemamodel.Trigger{{Name: "tr", Table: "items"}},
	}
	for _, schema := range tables {
		database.Tables = append(database.Tables, schemamodel.Table{Name: "items", Schema: schema})
	}
	for _, name := range views {
		database.Views = append(database.Views, schemamodel.View{Name: name, Body: "SELECT 1"})
	}
	for _, name := range matviews {
		database.MaterializedViews = append(database.MaterializedViews, schemamodel.MaterializedView{Name: name, Body: "SELECT 1"})
	}
	return database
}

// A bare grant and a bare trigger belong to the view of that name the session
// finds, and to the only table of the name where it finds none. The view
// rep.items blocks nothing for a session on public: the name reaches neither
// relation there, and app.items is the one table it can mean.
func TestBindTableReferences_HappyPath(t *testing.T) {
	onPublic := tablelookup.Scope{DefaultSchema: "public"}
	tests := []struct {
		name     string
		tables   []string
		views    []string
		matviews []string
		scope    tablelookup.Scope
		want     string
	}{
		{name: "a view of another schema", tables: []string{"app"}, views: []string{"rep.items"}, scope: onPublic, want: "app.items"},
		{name: "a materialized view of another schema", tables: []string{"app"}, matviews: []string{"rep.items"}, scope: onPublic, want: "app.items"},
		{name: "a view of the default schema", tables: []string{"app"}, views: []string{"public.items"}, scope: onPublic, want: "items"},
		{name: "a materialized view of the default schema", tables: []string{"app"}, matviews: []string{"public.items"}, scope: onPublic, want: "items"},
		{name: "a view without a schema", tables: []string{"app"}, views: []string{"items"}, scope: onPublic, want: "items"},
		{name: "a view of another schema and one of the default schema", tables: []string{"app"}, views: []string{"rep.items", "public.items"}, scope: onPublic, want: "items"},
		{name: "a view of a schema later on the search path", tables: []string{"app"}, views: []string{"rep.items"},
			scope: tablelookup.Scope{DefaultSchema: "public", SearchPath: []string{"public", "rep"}}, want: "items"},
		{name: "a table two schemas hold", tables: []string{"app", "billing"}, views: []string{"rep.items"}, scope: onPublic, want: "items"},
		{name: "no table of the name", views: []string{"rep.items"}, scope: onPublic, want: "items"},
		{name: "a view in another letter case where names compare by case", tables: []string{"app"}, views: []string{"ITEMS"}, scope: onPublic, want: "app.items"},
		{name: "a view in another letter case where they do not", tables: []string{"app"}, views: []string{"dbo.ITEMS"},
			scope: tablelookup.Scope{DefaultSchema: "dbo", CaseInsensitive: true}, want: "items"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := relationReferences(test.tables, test.views, test.matviews)

			bound := schemaprep.BindTableReferences(database, test.scope)

			c.Assert(bound.Grants[0].OnTable, qt.Equals, test.want)
			c.Assert(bound.RevokedGrants[0].OnTable, qt.Equals, test.want)
			c.Assert(bound.DeniedGrants[0].OnTable, qt.Equals, test.want)
			c.Assert(bound.Triggers[0].Table, qt.Equals, test.want)
			// The input is read for other targets too.
			c.Assert(database.Grants[0].OnTable, qt.Equals, "items")
			c.Assert(database.Triggers[0].Table, qt.Equals, "items")
		})
	}
}

// A description with nothing to bind comes back as it is, not in a copy.
func TestBindTableReferences_NothingToBind_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := relationReferences([]string{"app"}, []string{"items"}, nil)

	c.Assert(schemaprep.BindTableReferences(database, tablelookup.Scope{DefaultSchema: "public"}), qt.Equals, database)
}

// Nothing is there to bind in no description.
func TestBindTableReferences_NilDatabase_HappyPath(t *testing.T) {
	c := qt.New(t)

	c.Assert(schemaprep.BindTableReferences(nil, tablelookup.Scope{DefaultSchema: "public"}), qt.IsNil)
}

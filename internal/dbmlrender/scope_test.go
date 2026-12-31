package dbmlrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/dbmlrender"
)

// ownedObjects is a schema whose tables own triggers, policies, grants and
// rows, beside a view that owns a trigger and a grant.
func ownedObjects() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "A", Name: "a"},
			{StructName: "B", Name: "b"},
			{StructName: "SA", Schema: "s", Name: "c"},
		},
		Fields: []schemamodel.Field{
			{StructName: "A", Name: "id", Type: "int", Primary: true},
			{StructName: "B", Name: "id", Type: "int", Primary: true},
			{StructName: "B", Name: "a_id", Type: "int", Foreign: "a(id)", ForeignKeyName: "b_a_fk"},
			{StructName: "B", Name: "self", Type: "int", Foreign: "b(id)", ForeignKeyName: "b_b_fk"},
			{StructName: "B", Name: "other", Type: "int", Foreign: "elsewhere(id)", ForeignKeyName: "b_elsewhere_fk"},
			{StructName: "SA", Name: "id", Type: "int", Primary: true},
		},
		Constraints: []schemamodel.Constraint{{
			StructName: "B", Table: "b", Type: "FOREIGN KEY", Columns: []string{"id", "self"},
			ForeignTable: "s.c", ForeignColumns: []string{"id", "other"},
		}},
		Views: []schemamodel.View{{Name: "v"}},
		Triggers: []schemamodel.Trigger{
			{Name: "ta", Table: "a"}, {Name: "tb", Table: "b"}, {Name: "tc", Table: "s.c"}, {Name: "tv", Table: "v"},
		},
		RLSPolicies: []schemamodel.RLSPolicy{{Name: "pa", Table: "a"}, {Name: "pb", Table: "b"}},
		Grants:      []schemamodel.Grant{{Role: "r", OnTable: "a"}, {Role: "r", OnTable: "b"}, {Role: "r", OnTable: "v"}, {Role: "r", OnSchema: "s"}},
		ManagedData: []schemamodel.ManagedData{{Schema: "s", Table: "c"}, {Table: "b"}},
	}
}

func TestRender_AFilteredDocumentNamesNoTableItLeavesOut(t *testing.T) {
	c := qt.New(t)

	result, err := renderDBML(c, ownedObjects(), dbmlrender.Options{IncludeTables: []string{"b"}})

	c.Assert(err, qt.IsNil)
	c.Assert(result.DBML, qt.Equals, `Table "b" {
  "id" int [pk, not null]
  "a_id" int [not null]
  "self" int [not null]
  "other" int [not null]
}

Ref "b_b_fk": "b"."self" > "b"."id"

Ref "b_elsewhere_fk": "b"."other" > "elsewhere"."id"
`)
	c.Assert(result.FilteredReferences, qt.DeepEquals, []string{
		"foreign key b_a_fk of table b references table a",
		"foreign key on id, self of table b references table s.c",
	})
}

// A family is counted for the tables of the document, and for the view and the
// schema no table filter reaches.
func TestRender_CountsOnlyTheObjectsOfTheTablesItWrites(t *testing.T) {
	tests := []struct {
		name string
		opts dbmlrender.Options
		want []string
	}{
		{
			name: "every table",
			want: []string{"grants (4)", "managed data (2)", "row-level security policies (2)", "triggers (4)", "views (1)"},
		},
		{
			name: "one table included",
			opts: dbmlrender.Options{IncludeTables: []string{"b"}},
			want: []string{"grants (3)", "managed data (1)", "row-level security policies (1)", "triggers (2)", "views (1)"},
		},
		{
			name: "two tables excluded",
			opts: dbmlrender.Options{ExcludeTables: []string{"a", " b "}},
			want: []string{"grants (2)", "managed data (1)", "triggers (2)", "views (1)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := renderDBML(c, ownedObjects(), test.opts)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Omitted, qt.DeepEquals, test.want)
		})
	}
}

func TestRender_WarnsAboutAFilteredReferenceBeforeTheLosses(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "A", Name: "a"}, {StructName: "B", Name: "b"}},
		Fields: []schemamodel.Field{{StructName: "B", Name: "a_id", Type: "int", Foreign: "a(id)", ForeignKeyName: "b_a_fk"}},
		Views:  []schemamodel.View{{Name: "v"}},
	}

	result, err := renderDBML(c, db, dbmlrender.Options{ExcludeTables: []string{"a"}})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Warnings(), qt.DeepEquals, []string{
		"warning: foreign key b_a_fk of table b references table a; the table filter leaves that table out, so the export leaves the key out",
		"warning: DBML cannot express views (1); the export leaves them out",
	})
}

// A view of the name a trigger is written for owns the trigger, also beside a
// table of that name in another schema, which the filter leaves out.
func TestRender_AViewKeepsItsTriggerBesideATableOfItsName(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables:   []schemamodel.Table{{StructName: "O", Schema: "other", Name: "v"}, {StructName: "B", Name: "b"}},
		Views:    []schemamodel.View{{Name: "v"}},
		Triggers: []schemamodel.Trigger{{Name: "tv", Table: "v"}, {Name: "to", Table: "other.v"}},
	}

	result, err := renderDBML(c, db, dbmlrender.Options{IncludeTables: []string{"b"}})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Omitted, qt.DeepEquals, []string{"triggers (1)", "views (1)"})
}

// The engine compares column names without letter case, and a reader of the
// document does not.
func TestRender_WritesTheColumnsOfAReferenceAsDeclared(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}, {StructName: "Post", Name: "posts"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "Id", Type: "INTEGER", Primary: true},
			{StructName: "Post", Name: "author", Type: "INTEGER", Foreign: "USERS(ID)"},
			{StructName: "Post", Name: "other", Type: "INTEGER", Foreign: "elsewhere(ID)"},
		},
	}

	result, err := renderDBML(c, db, dbmlrender.Options{Target: "sqlite"})

	c.Assert(err, qt.IsNil)
	c.Assert(result.DBML, qt.Contains, `Ref: "posts"."author" > "users"."Id"`)
	c.Assert(result.DBML, qt.Contains, `Ref: "posts"."other" > "elsewhere"."ID"`)
}

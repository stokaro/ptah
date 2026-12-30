package atlasfilter_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
)

// viewChildrenDeclared and viewChildrenRead are one schema on both sides of a
// comparison: a table, a materialized view and a view, with an index on the
// first two and a trigger on the first and the last. The declaration spells
// its views both ways a source does, without a schema and with one, and a
// table of another schema shares the view's bare name.
func viewChildrenDeclared() *schemamodel.Database {
	return &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "public"}, {Name: "other"}},
		Tables: []schemamodel.Table{
			{Name: "users", StructName: "users"},
			{Name: "zzz", StructName: "zzz"},
			{Schema: "other", Name: "v", StructName: "other.v"},
		},
		Fields: []schemamodel.Field{
			{StructName: "users", Name: "id", Type: "INTEGER"},
			{StructName: "zzz", Name: "id", Type: "INTEGER"},
			{StructName: "other.v", Name: "id", Type: "INTEGER"},
		},
		Views: []schemamodel.View{{Name: "v"}, {Name: "public.vq"}},
		MaterializedViews: []schemamodel.MaterializedView{
			{Name: "mv"}, {Name: "public.mvq"}, {Name: `"dotted.mv"`},
		},
		Indexes: []schemamodel.Index{
			{Name: "users_id", StructName: "users", TableName: "users", Fields: []string{"id"}},
			{Name: "mv_id", StructName: "mv", TableName: "mv", Fields: []string{"id"}, Unique: true},
			{Name: "mvq_id", StructName: "public.mvq", TableName: "public.mvq", Fields: []string{"id"}},
			{Name: "dotted_id", TableName: `"dotted.mv"`, Fields: []string{"id"}},
		},
		Triggers: []schemamodel.Trigger{
			{Name: "users_ins", StructName: "users", Table: "users", Timing: "BEFORE", Event: "INSERT"},
			{Name: "v_ins", StructName: "v", Table: "v", Timing: "INSTEAD OF", Event: "INSERT"},
			{Name: "vq_ins", StructName: "public.vq", Table: "public.vq", Timing: "INSTEAD OF", Event: "INSERT"},
		},
		Grants: []schemamodel.Grant{
			{Role: "app", Privileges: []string{"SELECT"}, OnTable: "public.vq"},
		},
	}
}

func viewChildrenRead() *catalog.Database {
	return &catalog.Database{
		Schemas: []catalog.Schema{{Name: "public"}, {Name: "other"}},
		Tables: []catalog.Table{
			{Name: "users", Schema: "public", Columns: []catalog.Column{{Name: "id", DataType: "integer"}}},
			{Name: "zzz", Schema: "public", Columns: []catalog.Column{{Name: "id", DataType: "integer"}}},
			{Name: "v", Schema: "other", Columns: []catalog.Column{{Name: "id", DataType: "integer"}}},
		},
		Views: []catalog.View{{Schema: "public", Name: "v"}, {Schema: "public", Name: "vq"}},
		MatViews: []catalog.MaterializedView{
			{Schema: "public", Name: "mv"}, {Schema: "public", Name: "mvq"}, {Schema: "public", Name: "dotted.mv"},
		},
		Indexes: []catalog.Index{
			{Name: "users_id", Schema: "public", TableName: "users", Columns: []string{"id"}},
			{Name: "mv_id", Schema: "public", TableName: "mv", Columns: []string{"id"}, IsUnique: true},
			{Name: "mvq_id", Schema: "public", TableName: "mvq", Columns: []string{"id"}},
			{Name: "dotted_id", Schema: "public", TableName: "dotted.mv", Columns: []string{"id"}},
		},
		Triggers: []catalog.Trigger{
			{Name: "users_ins", Schema: "public", Table: "users", Timing: "BEFORE", Event: "INSERT"},
			{Name: "v_ins", Schema: "public", Table: "v", Timing: "INSTEAD OF", Event: "INSERT"},
			{Name: "vq_ins", Schema: "public", Table: "vq", Timing: "INSTEAD OF", Event: "INSERT"},
		},
		Grants: []catalog.Grant{
			{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "vq"},
		},
	}
}

// viewChildrenScopes are selections of that schema, and the indexes, triggers
// and granted relations each one keeps.
var viewChildrenScopes = []struct {
	name  string
	scope atlasfilter.Scope
	want  []string
}{
	{
		name:  "exclude an unrelated table",
		scope: atlasfilter.Scope{Exclude: []string{"zzz"}},
		want:  []string{"users_id", "mv_id", "mvq_id", "dotted_id", "users_ins", "v_ins", "vq_ins", "on vq"},
	},
	{
		name:  "exclude the table of another schema that shares the view's name",
		scope: atlasfilter.Scope{Exclude: []string{"other.v"}, RealmRelativePatterns: true},
		want:  []string{"users_id", "mv_id", "mvq_id", "dotted_id", "users_ins", "v_ins", "vq_ins", "on vq"},
	},
	{
		name:  "exclude a view",
		scope: atlasfilter.Scope{Exclude: []string{"v"}},
		want:  []string{"users_id", "mv_id", "mvq_id", "dotted_id", "users_ins", "vq_ins", "on vq"},
	},
	{
		name:  "exclude a view the declaration spells with its schema",
		scope: atlasfilter.Scope{Exclude: []string{"vq"}},
		want:  []string{"users_id", "mv_id", "mvq_id", "dotted_id", "users_ins", "v_ins"},
	},
	{
		name:  "exclude a materialized view",
		scope: atlasfilter.Scope{Exclude: []string{"mvq"}},
		want:  []string{"users_id", "mv_id", "dotted_id", "users_ins", "v_ins", "vq_ins", "on vq"},
	},
	{
		name:  "exclude an index of a materialized view",
		scope: atlasfilter.Scope{Exclude: []string{"mv.mv_id"}},
		want:  []string{"users_id", "mvq_id", "dotted_id", "users_ins", "v_ins", "vq_ins", "on vq"},
	},
	{
		name:  "exclude a trigger of a view",
		scope: atlasfilter.Scope{Exclude: []string{"vq.vq_ins"}},
		want:  []string{"users_id", "mv_id", "mvq_id", "dotted_id", "users_ins", "v_ins", "on vq"},
	},
	{
		name:  "exclude every index",
		scope: atlasfilter.Scope{Exclude: []string{"*[type=index]"}},
		want:  []string{"users_ins", "v_ins", "vq_ins", "on vq"},
	},
	{
		name:  "exclude every trigger",
		scope: atlasfilter.Scope{Exclude: []string{"*[type=trigger]"}},
		want:  []string{"users_id", "mv_id", "mvq_id", "dotted_id", "on vq"},
	},
	{
		name:  "exclude every table",
		scope: atlasfilter.Scope{Exclude: []string{"*[type=table]"}},
		want:  []string{"mv_id", "mvq_id", "dotted_id", "v_ins", "vq_ins", "on vq"},
	},
	{
		name:  "select the schema",
		scope: atlasfilter.Scope{Schemas: []string{"public"}},
		want:  []string{"users_id", "mv_id", "mvq_id", "dotted_id", "users_ins", "v_ins", "vq_ins", "on vq"},
	},
	{
		name:  "include a materialized view",
		scope: atlasfilter.Scope{Include: []string{"mvq"}},
		want:  []string{"mvq_id"},
	},
	{
		name:  "include a view",
		scope: atlasfilter.Scope{Include: []string{"vq"}},
		want:  []string{"vq_ins", "on vq"},
	},
	{
		name:  "include the tables",
		scope: atlasfilter.Scope{Include: []string{"*[type=table]"}},
		want:  []string{"users_id", "users_ins"},
	},
}

// TestScopeGenerated_KeepsTheChildrenOfAKeptView holds each selection to the
// declared side: an index stays with its materialized view and a trigger with
// its view, as each stays with its table.
func TestScopeGenerated_KeepsTheChildrenOfAKeptView(t *testing.T) {
	for _, test := range viewChildrenScopes {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := test.scope
			scope.Selections, scope.DefaultSchema = ownerSelections(), "public"

			got, err := atlasfilter.ScopeGenerated(viewChildrenDeclared(), scope)

			c.Assert(err, qt.IsNil)
			c.Assert(declaredViewChildren(got), qt.DeepEquals, test.want)
		})
	}
}

// TestScopeGenerated_ChildrenOfRelationsDeclaredOnlyInTheDatabase covers
// declarations that name an existing relation without declaring it. A selector
// of the wrong kind or schema leaves the child in the comparison.
func TestScopeGenerated_ChildrenOfRelationsDeclaredOnlyInTheDatabase(t *testing.T) {
	read := viewChildrenRead()
	declared := &schemamodel.Database{
		Indexes:  []schemamodel.Index{{Name: "users_id", TableName: "users"}, {Name: "mv_id", TableName: "mv"}},
		Triggers: []schemamodel.Trigger{{Name: "users_ins", Table: "users"}, {Name: "v_ins", Table: "v"}},
		Grants:   []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "v"}},
	}
	for _, test := range []struct {
		selector string
		want     []string
	}{
		{selector: "users[type=table]", want: []string{"mv_id", "v_ins", "on v"}},
		{selector: "v[type=view]", want: []string{"users_id", "mv_id", "users_ins"}},
		{selector: "mv[type=materialized_view]", want: []string{"users_id", "users_ins", "v_ins", "on v"}},
		{selector: "v[type=table]", want: []string{"users_id", "mv_id", "users_ins", "v_ins", "on v"}},
		{selector: "other.v", want: []string{"users_id", "mv_id", "users_ins", "v_ins", "on v"}},
		{selector: "public[type=schema]"},
		{selector: "*[type=schema]"},
	} {
		t.Run(test.selector, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{
				Selections: ownerSelections(), DefaultSchema: "public", RealmRelativePatterns: true,
				LiveKeys: atlasfilter.KeysOf(read), Exclude: []string{test.selector},
			}

			got, err := atlasfilter.ScopeGenerated(declared, scope)

			c.Assert(err, qt.IsNil)
			c.Assert(declaredViewChildren(got), qt.DeepEquals, test.want)
		})
	}
}

// TestScopeDatabase_KeepsTheChildrenOfAKeptView is
// [TestScopeGenerated_KeepsTheChildrenOfAKeptView] for the database side. Each
// row expects the same children of both sides: one kept on this side alone is
// planned for a drop, and one kept on the declared side alone for a creation.
func TestScopeDatabase_KeepsTheChildrenOfAKeptView(t *testing.T) {
	for _, test := range viewChildrenScopes {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := test.scope
			scope.Selections, scope.DefaultSchema = ownerSelections(), "public"

			got, err := atlasfilter.ScopeDatabase(viewChildrenRead(), scope)

			c.Assert(err, qt.IsNil)
			c.Assert(readViewChildren(got), qt.DeepEquals, test.want)
		})
	}
}

// TestScopeDatabase_KeepsTheTriggerOfAnUnreadView keeps the trigger of a view
// whose definition the account may not read, as the view itself is kept.
func TestScopeDatabase_KeepsTheTriggerOfAnUnreadView(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{
		UnreadViews: []catalog.UnreadView{{Schema: "public", Name: "hidden"}, {Schema: "other", Name: "hidden"}},
		Triggers: []catalog.Trigger{
			{Name: "hidden_ins", Schema: "public", Table: "hidden", Timing: "INSTEAD OF", Event: "INSERT"},
			{Name: "other_ins", Schema: "other", Table: "hidden", Timing: "INSTEAD OF", Event: "INSERT"},
		},
	}

	got, err := atlasfilter.ScopeDatabase(read, atlasfilter.Scope{
		Schemas: []string{"public"}, Selections: ownerSelections(), DefaultSchema: "public",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(readViewChildren(got), qt.DeepEquals, []string{"hidden_ins"})
}

// declaredViewChildren names the indexes and triggers db holds, and the
// relation each grant is on without its schema.
func declaredViewChildren(db *schemamodel.Database) []string {
	var names []string
	for _, index := range db.Indexes {
		names = append(names, index.Name)
	}
	for _, trigger := range db.Triggers {
		names = append(names, trigger.Name)
	}
	for _, grant := range db.Grants {
		names = append(names, "on "+strings.TrimPrefix(grant.OnTable, "public."))
	}
	return names
}

// readViewChildren is [declaredViewChildren] for a read.
func readViewChildren(db *catalog.Database) []string {
	var names []string
	for _, index := range db.Indexes {
		names = append(names, index.Name)
	}
	for _, trigger := range db.Triggers {
		names = append(names, trigger.Name)
	}
	for _, grant := range db.Grants {
		names = append(names, "on "+grant.ObjectName)
	}
	return names
}

func TestScopeGenerated_TypedViewExclusionsKeepOnlyInScopeGrants(t *testing.T) {
	for _, test := range []struct{ pattern, want string }{
		{"*[type=view]", "public.mvq"},
		{"public.vq[type=view]", "public.mvq"},
		{"*[type=materialized_view]", "public.vq"},
	} {
		t.Run(test.pattern, func(t *testing.T) {
			c := qt.New(t)
			declared := viewChildrenDeclared()
			declared.Grants = append(declared.Grants, schemamodel.Grant{Role: "app", Privileges: []string{"SELECT"}, OnTable: "public.mvq"})
			got, err := atlasfilter.ScopeGenerated(declared, atlasfilter.Scope{
				DefaultSchema: "public", RealmRelativePatterns: true, Selections: ownerSelections(), Exclude: []string{test.pattern},
			})
			c.Assert(err, qt.IsNil)
			c.Assert(got.Grants, qt.HasLen, 1)
			c.Assert(got.Grants[0].OnTable, qt.Equals, test.want)
		})
	}
}

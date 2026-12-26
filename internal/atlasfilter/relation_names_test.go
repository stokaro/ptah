package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
)

// respelledOwners is a schema whose table t and view v each hold children that
// write the name of their relation in another letter case, as a file that says
// CREATE TRIGGER tv INSTEAD OF INSERT ON V does.
func respelledOwners() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "t", StructName: "t"}, {Name: "audit", StructName: "audit"}},
		Fields: []schemamodel.Field{{StructName: "t", Name: "id", Type: "INTEGER"}, {StructName: "audit", Name: "id", Type: "INTEGER"}},
		Views:  []schemamodel.View{{Name: "v"}},
		Constraints: []schemamodel.Constraint{
			{Name: "t_check", Table: "T", Type: "CHECK", CheckExpression: "id > 0"},
		},
		Indexes: []schemamodel.Index{
			{Name: "t_id", TableName: "T", Fields: []string{"id"}},
			{Name: "v_id", TableName: "V", Fields: []string{"id"}},
		},
		Triggers: []schemamodel.Trigger{
			{Name: "tt", Table: "T", Timing: "AFTER", Event: "INSERT"},
			{Name: "tv", Table: "V", Timing: "INSTEAD OF", Event: "INSERT"},
		},
		Grants: []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "V"}},
	}
}

// ownedNames names the children db holds, in the order a description lists
// them.
func ownedNames(db *schemamodel.Database) []string {
	var names []string
	for _, constraint := range db.Constraints {
		names = append(names, constraint.Name)
	}
	for _, policy := range db.RLSPolicies {
		names = append(names, policy.Name)
	}
	for _, sequence := range db.Sequences {
		names = append(names, sequence.Name)
	}
	return append(names, declaredViewChildren(db)...)
}

// TestScopeGenerated_AnOwnerIsNamedAsTheTargetComparesNames keeps and leaves
// out a child with its relation, whatever letter case it writes the relation's
// name in, where the target reads both spellings as one name. A child left out
// alone is planned for a drop, and one kept alone for a creation on a relation
// the run leaves alone.
func TestScopeGenerated_AnOwnerIsNamedAsTheTargetComparesNames(t *testing.T) {
	targets := []struct {
		name  string
		scope atlasfilter.Scope
	}{
		{name: "SQLite", scope: atlasfilter.Scope{Dialect: platform.SQLite, DefaultSchema: "main"}},
		{name: "a MySQL server that folds names", scope: atlasfilter.Scope{Dialect: platform.MySQL, DefaultSchema: "app", NameFolding: catalog.NameFoldingFolds}},
		{name: "a MariaDB server that folds names", scope: atlasfilter.Scope{Dialect: platform.MariaDB, DefaultSchema: "app", NameFolding: catalog.NameFoldingFolds}},
	}
	selections := []struct {
		name  string
		scope atlasfilter.Scope
		want  []string
	}{
		{name: "include everything", scope: atlasfilter.Scope{Include: []string{"*"}}, want: []string{"t_check", "t_id", "v_id", "tt", "tv", "on V"}},
		{name: "include the table", scope: atlasfilter.Scope{Include: []string{"t"}}, want: []string{"t_check", "t_id", "tt"}},
		{name: "include the view", scope: atlasfilter.Scope{Include: []string{"v"}}, want: []string{"v_id", "tv", "on V"}},
		{name: "exclude the table", scope: atlasfilter.Scope{Exclude: []string{"t"}}, want: []string{"v_id", "tv", "on V"}},
		{name: "exclude the view", scope: atlasfilter.Scope{Exclude: []string{"v"}}, want: []string{"t_check", "t_id", "tt"}},
		{name: "exclude another table", scope: atlasfilter.Scope{Exclude: []string{"audit"}}, want: []string{"t_check", "t_id", "v_id", "tt", "tv", "on V"}},
	}
	for _, target := range targets {
		for _, selection := range selections {
			t.Run(target.name+"/"+selection.name, func(t *testing.T) {
				c := qt.New(t)
				scope := target.scope
				scope.Include, scope.Exclude, scope.Selections = selection.scope.Include, selection.scope.Exclude, ownerSelections()

				got, err := atlasfilter.ScopeGenerated(respelledOwners(), scope)

				c.Assert(err, qt.IsNil)
				c.Assert(ownedNames(got), qt.DeepEquals, selection.want)
			})
		}
	}
}

// TestScopeGenerated_AnOwnerIsNamedByItsBytesWhereCaseTellsNamesApart is the
// same description on targets that hold T and t as two relations. There the
// children name relations the description does not declare, so an exclusion of t
// or v leaves them where they are, and a selection of t or v does not take
// them. A constraint is written in the statement of its table, so one of an
// undeclared table goes with neither.
func TestScopeGenerated_AnOwnerIsNamedByItsBytesWhereCaseTellsNamesApart(t *testing.T) {
	targets := []struct {
		name  string
		scope atlasfilter.Scope
	}{
		{name: "PostgreSQL", scope: atlasfilter.Scope{Dialect: platform.Postgres, DefaultSchema: "public"}},
		{name: "ClickHouse", scope: atlasfilter.Scope{Dialect: platform.ClickHouse, DefaultSchema: "default"}},
		{name: "a MySQL server that keeps names apart", scope: atlasfilter.Scope{Dialect: platform.MySQL, DefaultSchema: "app", NameFolding: catalog.NameFoldingExact}},
	}
	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			c := qt.New(t)
			excluded, included := target.scope, target.scope
			excluded.Exclude, excluded.Selections = []string{"t", "v"}, ownerSelections()
			included.Include, included.Selections = []string{"t", "v"}, ownerSelections()

			kept, keptErr := atlasfilter.ScopeGenerated(respelledOwners(), excluded)
			taken, takenErr := atlasfilter.ScopeGenerated(respelledOwners(), included)

			c.Assert(keptErr, qt.IsNil)
			c.Assert(ownedNames(kept), qt.DeepEquals, []string{"t_id", "v_id", "tt", "tv", "on V"})
			c.Assert(takenErr, qt.IsNil)
			c.Assert(ownedNames(taken), qt.HasLen, 0)
		})
	}
}

// namesakes is a description with a table users in each of two schemas, the
// default one public first, a child of each kind on public.users, and one of
// each on audit.users.
func namesakes(inPublic, inAudit schemamodel.Constraint) *schemamodel.Database {
	return &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "public"}, {Name: "audit"}},
		Tables: []schemamodel.Table{
			{Schema: "audit", Name: "users", StructName: "AuditUser"},
			{Name: "users", StructName: "User"},
			{Schema: "audit", Name: "events", StructName: "Event"},
		},
		Fields: []schemamodel.Field{
			{StructName: "AuditUser", Name: "id", Type: "INTEGER"},
			{StructName: "User", Name: "id", Type: "INTEGER"},
			{StructName: "Event", Name: "id", Type: "INTEGER"},
		},
		Constraints: []schemamodel.Constraint{inPublic, inAudit},
	}
}

// TestScopeGenerated_AnOwnerIsFoundInOrder pins each way a child names its
// table, in the order the filter asks: the table of the child's own struct,
// the table it names in full or in the default schema, and the only table of
// a bare name in any schema. Each row excludes the schema audit, so a child
// matched to the wrong one of two tables of one name is kept with it or lost
// with it.
func TestScopeGenerated_AnOwnerIsFoundInOrder(t *testing.T) {
	check := func(name, structName, table string) schemamodel.Constraint {
		return schemamodel.Constraint{Name: name, StructName: structName, Table: table, Type: "CHECK", CheckExpression: "id > 0"}
	}
	tests := []struct {
		name              string
		inPublic, inAudit schemamodel.Constraint
	}{
		{name: "by its struct alone", inPublic: check("kept", "User", ""), inAudit: check("left", "AuditUser", "")},
		{name: "by its struct and a bare name", inPublic: check("kept", "User", "users"), inAudit: check("left", "AuditUser", "users")},
		{name: "by its full name", inPublic: check("kept", "", "public.users"), inAudit: check("left", "", "audit.users")},
		{name: "by a bare name in the default schema", inPublic: check("kept", "", "users"), inAudit: check("left", "", "audit.users")},
		{name: "by the only bare name in any schema", inPublic: check("kept", "", "users"), inAudit: check("left", "", "events")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := atlasfilter.ScopeGenerated(namesakes(test.inPublic, test.inAudit), atlasfilter.Scope{
				Dialect: platform.Postgres, DefaultSchema: "public", RealmRelativePatterns: true,
				Exclude: []string{"audit"}, Selections: ownerSelections(),
			})

			c.Assert(err, qt.IsNil)
			c.Assert(ownedNames(got), qt.DeepEquals, []string{"kept"})
		})
	}
}

// TestScopeGenerated_ABareNameOfTwoSchemasNamesNeither leaves a child alone
// whose bare name two schemas hold and the default one does not. Matched to the
// first of the two, it leaves with a table it may not belong to.
func TestScopeGenerated_ABareNameOfTwoSchemasNamesNeither(t *testing.T) {
	c := qt.New(t)
	declared := &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "audit"}, {Name: "sales"}},
		Tables:  []schemamodel.Table{{Schema: "audit", Name: "users", StructName: "A"}, {Schema: "sales", Name: "users", StructName: "S"}},
		Fields:  []schemamodel.Field{{StructName: "A", Name: "id", Type: "INTEGER"}, {StructName: "S", Name: "id", Type: "INTEGER"}},
		Triggers: []schemamodel.Trigger{
			{Name: "bare", Table: "users", Timing: "AFTER", Event: "INSERT"},
			{Name: "audited", Table: "audit.users", Timing: "AFTER", Event: "INSERT"},
		},
	}

	got, err := atlasfilter.ScopeGenerated(declared, atlasfilter.Scope{
		Dialect: platform.Postgres, DefaultSchema: "public", RealmRelativePatterns: true,
		Exclude: []string{"audit"}, Selections: ownerSelections(),
	})

	c.Assert(err, qt.IsNil)
	c.Assert(ownedNames(got), qt.DeepEquals, []string{"bare"})
}

// TestScopeGenerated_EveryChildFollowsItsOwnNamesake excludes one of two
// tables of one name, once by its schema and once by the default one, and
// holds each kind of child to the table it names. A child may write the default
// schema its table is declared without.
func TestScopeGenerated_EveryChildFollowsItsOwnNamesake(t *testing.T) {
	declared := func() *schemamodel.Database {
		db := namesakes(
			schemamodel.Constraint{Name: "public_check", Table: "users", Type: "CHECK", CheckExpression: "id > 0"},
			schemamodel.Constraint{Name: "audit_check", Table: "audit.users", Type: "CHECK", CheckExpression: "id > 0"},
		)
		db.RLSPolicies = []schemamodel.RLSPolicy{
			{Name: "public_policy", Table: "users", UsingExpression: "true"}, {Name: "audit_policy", Table: "audit.users", UsingExpression: "true"},
		}
		db.Sequences = []schemamodel.Sequence{
			{Name: "public_seq", OwnedBy: "users.id"}, {Schema: "audit", Name: "audit_seq", OwnedBy: "audit.users.id"},
		}
		db.Indexes = []schemamodel.Index{
			{Name: "public_index", TableName: "users", Fields: []string{"id"}}, {Name: "audit_index", TableName: "audit.users", Fields: []string{"id"}},
		}
		db.Triggers = []schemamodel.Trigger{
			{Name: "public_trigger", Table: "users", Timing: "AFTER", Event: "INSERT"}, {Name: "audit_trigger", Table: "audit.users", Timing: "AFTER", Event: "INSERT"},
			{Name: "public_full_trigger", Table: "public.users", Timing: "AFTER", Event: "INSERT"},
		}
		return db
	}
	tests := []struct {
		name  string
		scope atlasfilter.Scope
		want  []string
	}{
		{
			name: "exclude the table of the default schema", scope: atlasfilter.Scope{Exclude: []string{"public.users", "public.public_seq"}},
			want: []string{"audit_check", "audit_policy", "audit_seq", "audit_index", "audit_trigger"},
		},
		{
			name: "exclude the table of the other schema", scope: atlasfilter.Scope{Exclude: []string{"audit.users", "audit.audit_seq"}},
			want: []string{"public_check", "public_policy", "public_seq", "public_index", "public_trigger", "public_full_trigger"},
		},
		{
			name: "select the default schema", scope: atlasfilter.Scope{Schemas: []string{"public"}},
			want: []string{"public_check", "public_policy", "public_seq", "public_index", "public_trigger", "public_full_trigger"},
		},
		{
			name: "select the other schema", scope: atlasfilter.Scope{Schemas: []string{"audit"}},
			want: []string{"audit_check", "audit_policy", "audit_seq", "audit_index", "audit_trigger"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := test.scope
			scope.Dialect, scope.DefaultSchema, scope.RealmRelativePatterns, scope.Selections = platform.Postgres, "public", true, ownerSelections()

			got, err := atlasfilter.ScopeGenerated(declared(), scope)

			c.Assert(err, qt.IsNil)
			c.Assert(ownedNames(got), qt.DeepEquals, test.want)
		})
	}
}

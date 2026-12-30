package difftypes_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
)

// enforcementDeclaration declares `p (id)` and `c (id, p_id, n)` whose column
// foreign key has MATCH FULL and whose column CHECK the server does not check,
// beside a table foreign key with MATCH PARTIAL that the server does not check.
func enforcementDeclaration() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "P", Name: "p", PrimaryKey: []string{"id"}},
			{StructName: "C", Name: "c", PrimaryKey: []string{"id"}},
		},
		Fields: []schemamodel.Field{
			{StructName: "P", Name: "id", Type: "integer", Primary: true},
			{StructName: "C", Name: "id", Type: "integer", Primary: true},
			{StructName: "C", Name: "p_id", Type: "integer", Nullable: true, Foreign: "p(id)", ForeignKeyMatch: "FULL"},
			{StructName: "C", Name: "n", Type: "integer", Nullable: true, Check: "n > 0", CheckName: "c_n_check", CheckNotEnforced: true},
			{StructName: "C", Name: "q_id", Type: "integer", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{{
			StructName: "C", Table: "c", Name: "c_q_fkey", Type: "FOREIGN KEY", Columns: []string{"q_id"},
			ForeignTable: "p", ForeignColumn: "id", Match: "PARTIAL", NotEnforced: true,
		}},
	}
}

// TestConstraintAdditionsFor_CarriesEnforcementAndMatch hands the planner the
// clauses a declared constraint carries, and the enforcement of a column's
// CHECK, which the comparison folds in beside the table's (stokaro/ptah#3853).
func TestConstraintAdditionsFor_CarriesEnforcementAndMatch(t *testing.T) {
	c := qt.New(t)

	additions := difftypes.ConstraintAdditionsFor(enforcementDeclaration(), "c_q_fkey", "c_n_check")

	c.Assert(additions, qt.HasLen, 2)
	c.Assert(additions[0].Match, qt.Equals, "PARTIAL")
	c.Assert(additions[0].NotEnforced, qt.IsTrue)
	c.Assert(additions[1].NotEnforced, qt.IsTrue)
}

// TestForeignKeyDeclarationsOf_CarriesTheMatchType keeps a foreign key's MATCH
// type, on a column and on the table, for the key a plan puts back around a
// change to one of its columns.
func TestForeignKeyDeclarationsOf_CarriesTheMatchType(t *testing.T) {
	c := qt.New(t)

	declarations := difftypes.ForeignKeyDeclarationsOf(enforcementDeclaration())

	c.Assert(declarationMatches(declarations), qt.DeepEquals, map[string]string{"fk_c_p_id": "FULL", "c_q_fkey": "PARTIAL"})
}

// TestForeignKeyDeclarationsOf_CarriesTheDeferral keeps the deferral and the
// enforcement of a key on a column, on the table, and on the table itself,
// for the key a plan puts back around a change to one of its columns.
func TestForeignKeyDeclarationsOf_CarriesTheDeferral(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "P", Name: "p", PrimaryKey: []string{"id"}}, {StructName: "C", Name: "c", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "P", Name: "id", Type: "integer", Primary: true},
			{StructName: "C", Name: "id", Type: "integer", Primary: true},
			{StructName: "C", Name: "p_id", Type: "integer", Foreign: "p(id)", Deferrable: true, Initially: "deferred", ForeignKeyNotEnforced: true},
			{StructName: "C", Name: "q_id", Type: "integer"},
		},
		Constraints: []schemamodel.Constraint{{StructName: "C", Table: "c", Name: "c_q_fkey", Type: "FOREIGN KEY", Columns: []string{"q_id"},
			ForeignTable: "p", ForeignColumn: "id", Deferrable: true, Initially: "immediate", NotEnforced: true}},
		SelfReferencingForeignKeys: map[string][]schemamodel.SelfReferencingFK{"p": {{FieldName: "parent", Foreign: "p(id)", ForeignKeyName: "p_self",
			Match: "FULL", Deferrable: true, Initially: "deferred", NotEnforced: true}}},
	}

	declarations := difftypes.ForeignKeyDeclarationsOf(database)

	carried := make(map[string]difftypes.ForeignKeyDeclaration, len(declarations))
	for _, key := range declarations {
		carried[key.Name] = difftypes.ForeignKeyDeclaration{Match: key.Match, Deferrable: key.Deferrable, Initially: key.Initially, NotEnforced: key.NotEnforced}
	}
	c.Assert(carried, qt.DeepEquals, map[string]difftypes.ForeignKeyDeclaration{
		"fk_c_p_id": {Deferrable: true, Initially: "deferred", NotEnforced: true},
		"c_q_fkey":  {Deferrable: true, Initially: "immediate", NotEnforced: true},
		"p_self":    {Match: "FULL", Deferrable: true, Initially: "deferred", NotEnforced: true},
	})
}

func declarationMatches(declarations []difftypes.ForeignKeyDeclaration) map[string]string {
	matches := make(map[string]string, len(declarations))
	for _, declaration := range declarations {
		matches[declaration.Name] = declaration.Match
	}
	return matches
}

func TestConstraintAdditionsForEachHost(t *testing.T) {
	c := qt.New(t)
	db := enforcementDeclaration()
	db.Tables[1].Schema = "app"
	db.Fields[2].ForeignKeyName = "fk_p"
	db.Fields[3].CheckName = ""
	db.Constraints = []schemamodel.Constraint{
		{StructName: "P", Name: "uq", Columns: []string{"id"}, Type: "UNIQUE"},
		{StructName: "C", Name: "uq", Columns: []string{"id"}, Type: "UNIQUE"},
	}
	got := difftypes.ConstraintAdditionsFor(db, "c_n_check", "uq", "uq", "fk_p", "app.c_n_check")
	c.Assert(got.Names(), qt.DeepEquals, []string{"c_n_check", "uq", "uq", "fk_p"})
	c.Assert(got[0].TableName, qt.Equals, "app.c")
	c.Assert(got[1].TableName, qt.Equals, "p")
	c.Assert(got[2].TableName, qt.Equals, "app.c")
	c.Assert(got[3].ForeignTable, qt.Equals, "p")
	c.Assert(got[3].Match, qt.Equals, "FULL")
	additions, missing := difftypes.ResolveConstraintAdditions(db, "postgres", "fk_p", "uq", "missing", "missing", "app.c_n_check")
	c.Assert(additions.Names(), qt.DeepEquals, []string{"fk_p", "uq", "uq"})
	c.Assert(missing, qt.DeepEquals, []string{"missing", "app.c_n_check"})
	c.Assert(additions[0].Identity, qt.Equals, difftypes.ConstraintIdentity{Schema: "app", Table: "c", Name: "fk_p"})
}

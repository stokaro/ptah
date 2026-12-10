package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/exprkey"
	"ptah.run/migration/schemadiff"
)

// itemsWithCheck declares table items, with columns id and n, and one table
// CHECK of condition, named name or unnamed where name is empty.
func itemsWithCheck(name, condition string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Item", Name: "items"}},
		Fields: []schemamodel.Field{
			{StructName: "Item", Name: "id", Type: "INT", Primary: true},
			{StructName: "Item", Name: "n", Type: "INT", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{{StructName: "Item", Table: "items", Type: "CHECK", Name: name, CheckExpression: condition}},
	}
}

// itemsHolding is the read of dbo.items holding one CHECK, as SQL Server
// prints its condition.
func itemsHolding(check catalog.Constraint) *catalog.Database {
	check.TableName, check.Schema, check.Type = "items", "dbo", "CHECK"
	return &catalog.Database{
		Tables: []catalog.Table{{Name: "items", Schema: "dbo", Type: "BASE TABLE", Columns: []catalog.Column{
			{Name: "id", DataType: "int", UDTName: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "n", DataType: "int", UDTName: "int", IsNullable: "YES"},
		}}},
		Constraints: []catalog.Constraint{check},
	}
}

// spelledAs is the server's spelling of the declared CHECK the comparison
// names items_n_check, as the resolver that asks SQL Server records it. The
// connection the comparison runs over holds no session, so nothing else
// spells it.
func spelledAs(expression string) map[string]config.CheckExpression {
	return map[string]config.CheckExpression{
		exprkey.Check(caseInsensitiveDatabase.Info().IdentifierSemantics, "items", "items_n_check"): {Expression: expression, Resolved: true},
	}
}

// TestCompareWithDatabase_SQLServerUnnamedCheck_HappyPath compares an unnamed
// declared CHECK with a table that holds none. SQL Server would name the CHECK
// with a hash that differs from one database to the next, so the plan writes
// items_n_check, the name a schema file read for SQL Server gives it, and the
// next comparison finds the CHECK under that name. Added unnamed, the server
// holds it as CK__items__n__4CA06362 and every plan adds it again
// (stokaro/ptah#7311).
func TestCompareWithDatabase_SQLServerUnnamedCheck_HappyPath(t *testing.T) {
	c := qt.New(t)
	held := itemsHolding(catalog.Constraint{})
	held.Constraints = nil

	diff, err := schemadiff.CompareWithDatabase(t.Context(), caseInsensitiveDatabase, itemsWithCheck("", "n > 0"), held, nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, []string{"items_n_check"})
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
}

// TestCompareWithDatabase_SQLServerServerNamedCheck_HappyPath compares a
// declared CHECK with the CHECK SQL Server named itself when an earlier apply
// created it unnamed. Measured on SQL Server 2025, CHECK (n > 0) on items is
// held as CK__items__n__4CA06362 with the condition ([n]>(0)). The comparison
// names an unnamed declaration items_n_check, and the server spells it as it
// holds the CHECK, so the two are one CHECK and nothing is planned. Without
// the pairing by the spelling, every plan drops CK__items__n__4CA06362 and
// adds items_n_check (stokaro/ptah#7311).
//
// A declaration that writes items_n_check is the same text: a description of
// the database writes the server's CHECK unnamed, which the renderer writes
// under that name, so the description read back declares it.
func TestCompareWithDatabase_SQLServerServerNamedCheck_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		declared string
	}{
		{name: "the declaration leaves the CHECK unnamed", declared: ""},
		{name: "the declaration writes the name Ptah writes", declared: "items_n_check"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabase(t.Context(), caseInsensitiveDatabase, itemsWithCheck(test.declared, "n > 0"),
				itemsHolding(catalog.Constraint{Name: "CK__items__n__4CA06362", GeneratedName: true, CheckClause: new("([n]>(0))")}),
				&config.CompareOptions{CheckExpressions: spelledAs("([n]>(0))")}, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
		})
	}
}

// TestCompareWithDatabase_SQLServerServerNamedCheck_NotPaired holds the
// controls: the pairing reads the server's spelling, a condition the server
// spells otherwise is a changed CHECK, a CHECK the read does not mark as
// server-named is compared by its name, and a CHECK the author named is never
// paired with one the server named.
func TestCompareWithDatabase_SQLServerServerNamedCheck_NotPaired(t *testing.T) {
	tests := []struct {
		name     string
		declared *schemamodel.Database
		held     catalog.Constraint
		spelled  map[string]config.CheckExpression
		added    []string
	}{
		{
			name:     "no server spelled the declaration",
			declared: itemsWithCheck("", "n > 0"),
			held:     catalog.Constraint{Name: "CK__items__n__4CA06362", GeneratedName: true, CheckClause: new("([n]>(0))")},
			added:    []string{"items_n_check"},
		},
		{
			name:     "the server spells another condition",
			declared: itemsWithCheck("", "n > 1"),
			held:     catalog.Constraint{Name: "CK__items__n__4CA06362", GeneratedName: true, CheckClause: new("([n]>(0))")},
			spelled:  spelledAs("([n]>(1))"),
			added:    []string{"items_n_check"},
		},
		{
			name:     "the read does not mark the name the server's",
			declared: itemsWithCheck("", "n > 0"),
			held:     catalog.Constraint{Name: "CK__items__n__4CA06362", CheckClause: new("([n]>(0))")},
			spelled:  spelledAs("([n]>(0))"),
			added:    []string{"items_n_check"},
		},
		{
			name:     "the author named the CHECK",
			declared: itemsWithCheck("ck_n", "n > 0"),
			held:     catalog.Constraint{Name: "CK__items__n__4CA06362", GeneratedName: true, CheckClause: new("([n]>(0))")},
			spelled:  spelledAs("([n]>(0))"),
			added:    []string{"ck_n"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabase(t.Context(), caseInsensitiveDatabase, test.declared, itemsHolding(test.held),
				&config.CompareOptions{CheckExpressions: test.spelled}, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, test.added)
			c.Assert(diff.ConstraintsRemoved.Names(), qt.DeepEquals, []string{"CK__items__n__4CA06362"})
		})
	}
}

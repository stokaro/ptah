package lintbaseline_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/lintext"
	"ptah.run/internal/lintbaseline"
)

// TestConstraints reads the constraints of one table as the state version 4
// starts from. A CHECK carries its condition and whether the server checked
// every row against it: one SQL Server holds untrusted, or disabled, restores
// only through an add-back that checks no row either, and one it trusts does
// not (stokaro/ptah#7470). A key carries its columns, and a foreign key what
// it references and its actions, as the reader spells them, so an add-back is
// compared with the key it replaces (stokaro/ptah#7484). An unnamed
// constraint is left out, since no DROP CONSTRAINT can name it.
func TestConstraints(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{Constraints: []catalog.Constraint{
		{Schema: "s1", TableName: "t", Name: "ck_trusted", Type: "CHECK", CheckClause: new("([n]>(0))")},
		{TableName: "t", Name: "ck_untrusted", Type: "CHECK", CheckClause: new("([n]<(9))"), NotValid: true},
		{TableName: "t", Name: "ck_disabled", Type: "CHECK", CheckClause: new("([n]<>(5))"), Disabled: true, NotValid: true},
		{TableName: "t", Name: "ck_disabled_only", Type: "check", CheckClause: new("([n]<>(6))"), Disabled: true},
		{TableName: "t", Name: "pk_t", Type: "PRIMARY KEY", ColumnNames: []string{"id", "k"}},
		{TableName: "t", Name: "fk_t", Type: "FOREIGN KEY", ColumnName: "u_id"},
		{
			TableName: "t", Name: "fk_t_p", Type: "FOREIGN KEY", ColumnNames: []string{"p_id", "p_k"},
			ForeignSchema: "s2", ForeignTable: new("p"), ForeignColumns: []string{"id", "k"},
			DeleteRule: new("CASCADE"), UpdateRule: new("SET NULL"), NotValid: true,
		},
		{TableName: "t", Name: "fk_t_q", Type: "FOREIGN KEY", ColumnName: "q_id", ForeignTable: new("q"), ForeignColumn: new("id")},
		{TableName: "t", Name: "ex_t", Type: "EXCLUDE"},
		{TableName: "t", Type: "UNIQUE", ColumnNames: []string{"code"}},
	}}

	got := lintbaseline.Constraints(schema, 4)

	c.Assert(got, qt.DeepEquals, []lintext.BaselineConstraint{
		{Version: 4, Schema: "s1", Table: "t", Name: "ck_trusted", Kind: lintext.BaselineCheck, Check: "([n]>(0))"},
		{Version: 4, Table: "t", Name: "ck_untrusted", Kind: lintext.BaselineCheck, Check: "([n]<(9))", NotValid: true},
		{Version: 4, Table: "t", Name: "ck_disabled", Kind: lintext.BaselineCheck, Check: "([n]<>(5))", NotValid: true},
		{Version: 4, Table: "t", Name: "ck_disabled_only", Kind: lintext.BaselineCheck, Check: "([n]<>(6))", NotValid: true},
		{Version: 4, Table: "t", Name: "pk_t", Kind: lintext.BaselinePrimaryKey, Columns: []string{"id", "k"}},
		{Version: 4, Table: "t", Name: "fk_t", Kind: lintext.BaselineForeignKey, Columns: []string{"u_id"}},
		{
			Version: 4, Table: "t", Name: "fk_t_p", Kind: lintext.BaselineForeignKey, Columns: []string{"p_id", "p_k"},
			ForeignSchema: "s2", ForeignTable: "p", ForeignColumns: []string{"id", "k"},
			OnDelete: "CASCADE", OnUpdate: "SET NULL", NotValid: true,
		},
		{
			Version: 4, Table: "t", Name: "fk_t_q", Kind: lintext.BaselineForeignKey, Columns: []string{"q_id"},
			ForeignTable: "q", ForeignColumns: []string{"id"},
		},
		{Version: 4, Table: "t", Name: "ex_t", Kind: lintext.BaselineOtherConstraint},
	})
}

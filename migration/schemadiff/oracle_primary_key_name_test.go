package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// oracleKeyed declares one table as a SQL file does: the key on the table, and
// its column flagged, in the case the author wrote.
func oracleKeyed(name string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: []string{"id"}, PrimaryKeyName: name}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "NUMBER(19)", Nullable: true, Primary: true}},
	}
}

// oracleHolding is that table as the catalog spells it, with the key under the
// name the account holds.
func oracleHolding(name string) *catalog.Database {
	return &catalog.Database{
		Tables: []catalog.Table{{Name: "T", Columns: []catalog.Column{{
			Name: "ID", DataType: "NUMBER(19)", ColumnType: "NUMBER(19)", IsNullable: "NO", IsPrimaryKey: true, NotNullFromKey: true,
		}}}},
		Constraints: []catalog.Constraint{{Name: name, TableName: "T", Type: "PRIMARY KEY", ColumnName: "ID", ColumnNames: []string{"ID"}}},
	}
}

// The live key pairs with the declared one by its columns, which the catalog
// spells in upper case. Compared as spelled, the live key passed for the
// column's own flag, and the plan added a second primary key (ORA-02260).
func TestCompareWithDialect_OracleDeclaredKeyNameIsARename(t *testing.T) {
	c := qt.New(t)

	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), oracleKeyed("pk2"), oracleHolding("PK1"), "oracle", builtintest.Runtime()))

	c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, []string{"pk2"})
	c.Assert(diff.ConstraintsAdded[0].RenamedFrom, qt.Equals, "PK1")
	c.Assert(diff.ConstraintsRemoved.Names(), qt.DeepEquals, []string{"PK1"})
}

func TestCompareWithDialect_OracleKeyNameKept(t *testing.T) {
	for _, test := range []struct{ name, declared string }{
		{name: "declared in another case", declared: "pk1"},
		{name: "not declared", declared: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), oracleKeyed(test.declared), oracleHolding("PK1"), "oracle", builtintest.Runtime()))

			c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("%+v", diff))
		})
	}
}

// A table a selection hides keeps its constraints, and Oracle refuses a key that
// takes the name of one with ORA-02264, after the statements ahead of the rename
// have committed.
func TestCompareWithDialect_OracleKeyNameAHiddenConstraintHolds_FailurePath(t *testing.T) {
	c := qt.New(t)
	current := oracleHolding("PK1")
	current.NamesOutOfScope = []catalog.ObjectName{{Table: "HIDDEN", Name: "PK2", Kind: "constraint"}}

	diff, err := schemadiff.CompareWithDialect(t.Context(), oracleKeyed("pk2"), current, "oracle", builtintest.Runtime())

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `.*renames primary key "PK1" of table "t" to "pk2", and a constraint of table "HIDDEN" holds that name.*`)
	c.Assert(diff, qt.IsNil)
}

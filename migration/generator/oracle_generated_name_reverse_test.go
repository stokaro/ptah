package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
)

// generatedNameDiff drops the CHECK, the unique key over A and B and the
// foreign key of table T1 that the server named.
func generatedNameDiff() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{ConstraintsRemoved: difftypes.ConstraintRemovals{
		{Name: "SYS_C008872", TableName: "T1", Type: "CHECK", GeneratedName: true, CheckExpression: "v > 0"},
		{Name: "SYS_C008876", TableName: "T1", Type: "UNIQUE", GeneratedName: true, Columns: []string{"A", "B"}},
		{Name: "SYS_C008902", TableName: "T1", Type: "FOREIGN KEY", GeneratedName: true, Columns: []string{"X"}},
	}}
}

// generatedNameCatalog is table T1 as Oracle reports it before the change.
func generatedNameCatalog() *catalog.Database {
	return &catalog.Database{
		StoredNames: true,
		Tables: []catalog.Table{
			{Name: "T1", Columns: []catalog.Column{
				{Name: "V", DataType: "NUMBER", IsNullable: "YES"},
				{Name: "A", DataType: "NUMBER", IsNullable: "YES"},
				{Name: "B", DataType: "NUMBER", IsNullable: "YES"},
				{Name: "X", DataType: "NUMBER", IsNullable: "YES"},
			}},
			{Name: "T2", Columns: []catalog.Column{{Name: "ID", DataType: "NUMBER", IsNullable: "NO", IsPrimaryKey: true}}},
		},
		Constraints: []catalog.Constraint{
			{Name: "SYS_C008872", TableName: "T1", Type: "CHECK", GeneratedName: true, CheckClause: new("v > 0")},
			{Name: "SYS_C008876", TableName: "T1", Type: "UNIQUE", GeneratedName: true, ColumnNames: []string{"A", "B"}, ColumnName: "A"},
			{
				Name: "SYS_C008902", TableName: "T1", Type: "FOREIGN KEY", GeneratedName: true,
				ColumnNames: []string{"X"}, ColumnName: "X", ForeignTable: new("T2"), ForeignColumns: []string{"ID"}, ForeignColumn: new("ID"),
			},
		},
	}
}

// A rollback adds back a constraint whose name the server chose without that
// name, so the server chooses one again. The name read belongs to the account
// the migration was generated from: written out, it creates a constraint of
// that name in another account, where the server may already hold it, and a
// later migration finds the constraint by a name that account never gave it
// (stokaro/ptah#6764).
func TestPlanBidirectionalSchemaDiff_OracleRestoresAGeneratedNameWithoutIt_HappyPath(t *testing.T) {
	c := qt.New(t)

	sql := planOracleRollback(c, platform.Oracle, generatedNameDiff(), generatedNameCatalog())

	c.Assert(sql, qt.Contains, "ALTER TABLE T1 ADD CHECK (v > 0);", qt.Commentf("rollback:\n%s", sql))
	c.Assert(sql, qt.Contains, "ALTER TABLE T1 ADD UNIQUE (A, B);", qt.Commentf("rollback:\n%s", sql))
	c.Assert(sql, qt.Contains, "ALTER TABLE T1 ADD FOREIGN KEY (X) REFERENCES T2 (ID);", qt.Commentf("rollback:\n%s", sql))
	c.Assert(sql, qt.Not(qt.Contains), "SYS_C")
}

// A constraint a declaration named is added back by that name.
func TestPlanBidirectionalSchemaDiff_OracleRestoresAGeneratedNameWithoutIt_FailurePath(t *testing.T) {
	c := qt.New(t)
	named := generatedNameDiff()
	current := generatedNameCatalog()
	for i := range named.ConstraintsRemoved {
		named.ConstraintsRemoved[i].GeneratedName = false
		current.Constraints[i].GeneratedName = false
	}

	sql := planOracleRollback(c, platform.Oracle, named, current)

	c.Assert(sql, qt.Contains, "ALTER TABLE T1 ADD CONSTRAINT SYS_C008872 CHECK (v > 0);", qt.Commentf("rollback:\n%s", sql))
	c.Assert(sql, qt.Contains, "ALTER TABLE T1 ADD CONSTRAINT SYS_C008876 UNIQUE (A, B);", qt.Commentf("rollback:\n%s", sql))
	c.Assert(sql, qt.Contains, "ALTER TABLE T1 ADD CONSTRAINT SYS_C008902 FOREIGN KEY (X) REFERENCES T2 (ID);", qt.Commentf("rollback:\n%s", sql))
}

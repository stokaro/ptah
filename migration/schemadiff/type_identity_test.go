package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// TestCompareColumnType_ReportsWhatTheSizeDoesNotSay reports a type that
// differs from the one the column holds in something other than its size: the
// sign or the zero fill of a MySQL number, the array marker of an interval, money
// against a decimal of its size, and Oracle's national character set and
// local time zone. Compared by size, the two read as one, and the column keeps
// the type nobody declared.
func TestCompareColumnType_ReportsWhatTheSizeDoesNotSay(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		held     string
		declared string
	}{
		{name: "MySQL an unsigned decimal", dialect: "mysql", held: "decimal(10,2)", declared: "decimal(10,2) unsigned"},
		{name: "MySQL an unsigned double", dialect: "mysql", held: "double", declared: "double unsigned"},
		{name: "MySQL a decimal's zero fill", dialect: "mysql", held: "decimal(10,2) unsigned", declared: "decimal(10,2) unsigned zerofill"},
		{name: "MySQL an integer's zero fill", dialect: "mysql", held: "int unsigned", declared: "int unsigned zerofill"},
		{name: "MariaDB an unsigned decimal", dialect: "mariadb", held: "decimal(10,2)", declared: "decimal(10,2) unsigned"},
		{name: "SQL Server money", dialect: "sqlserver", held: "decimal(19,4)", declared: "money"},
		{name: "SQL Server smallmoney", dialect: "sqlserver", held: "decimal(10,4)", declared: "smallmoney"},
		{name: "Oracle the national character set", dialect: "oracle", held: "VARCHAR2(10)", declared: "NVARCHAR2(10)"},
		{name: "Oracle the national character set and a unit", dialect: "oracle", held: "VARCHAR2(10 CHAR)", declared: "NVARCHAR2(10)"},
		{name: "Oracle a local time zone", dialect: "oracle", held: "TIMESTAMP(6)", declared: "TIMESTAMP(6) WITH LOCAL TIME ZONE"},
		{name: "Oracle a local time zone and a zone of its own", dialect: "oracle",
			held: "TIMESTAMP(6) WITH TIME ZONE", declared: "TIMESTAMP(6) WITH LOCAL TIME ZONE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, direction := range [][2]string{{test.held, test.declared}, {test.declared, test.held}} {
				c := qt.New(t)

				diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration(direction[1]), heldTemporalColumn(direction[0]),
					test.dialect, builtintest.Runtime())

				c.Assert(err, qt.IsNil)
				c.Assert(diff.TablesModified, qt.HasLen, 1, qt.Commentf("%s to %s", direction[0], direction[1]))
				c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
				c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes["type"], qt.Not(qt.Equals), "")
			}
		})
	}
}

// TestCompareColumnType_PostgresIntervalArray reports an interval that becomes
// an array of intervals, and the reverse, on the engines of the family.
func TestCompareColumnType_PostgresIntervalArray(t *testing.T) {
	for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			for _, direction := range [][2]string{{"interval", "interval[]"}, {"interval[]", "interval"}} {
				diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration(direction[1]), heldFormattedColumn(direction[0]),
					dialect, builtintest.Runtime())
				c.Assert(err, qt.IsNil)
				c.Assert(diff.TablesModified, qt.HasLen, 1, qt.Commentf("%s to %s", direction[0], direction[1]))
			}
		})
	}
}

// TestCompareColumnType_OneTypeInTwoSpellings plans nothing where the two
// spellings name one type.
func TestCompareColumnType_OneTypeInTwoSpellings(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		held     string
		declared string
	}{
		{name: "MySQL a bare unsigned decimal", dialect: "mysql", held: "decimal(10,0) unsigned", declared: "decimal unsigned"},
		{name: "MySQL a zero fill is unsigned", dialect: "mysql", held: "decimal(10,2) unsigned zerofill", declared: "decimal(10,2) zerofill"},
		{name: "MySQL an integer's zero fill is unsigned", dialect: "mysql", held: "int(10) unsigned zerofill", declared: "int zerofill"},
		{name: "MySQL an unsigned real", dialect: "mysql", held: "double unsigned", declared: "real unsigned"},
		{name: "SQL Server money", dialect: "sqlserver", held: "money", declared: "MONEY"},
		{name: "Oracle the national character set", dialect: "oracle", held: "NVARCHAR2(10)", declared: "nvarchar2(10)"},
		{name: "Oracle a local time zone", dialect: "oracle", held: "TIMESTAMP(6) WITH LOCAL TIME ZONE", declared: "TIMESTAMP WITH LOCAL TIME ZONE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration(test.declared), heldTemporalColumn(test.held),
				test.dialect, builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 0)
		})
	}
}

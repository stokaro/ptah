package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/tableref"
	"ptah.run/internal/typechange"
	"ptah.run/migration/schemadiff"
)

// heldColumnC answers the column t.c of type held for every name a statement
// writes, as a plan file's read of the target answers it.
func heldColumnC(held string) roundingscan.HeldColumn {
	return func(tableref.Ref, string) []roundingscan.Held {
		return []roundingscan.Held{{Table: "t", Column: "c", Type: held}}
	}
}

// TestCompareColumn_RecordsWhatAPlanFileReads compares a declaration with a
// database and reads the statement the plan writes for the same conversion as
// a saved plan's statements are read ([roundingscan.FromStatements]), and
// holds the two records equal. A type the server stores under another name,
// such as MySQL's BOOLEAN, is recorded as that name on both paths, and text the
// server parses into a type that keeps fewer digits is recorded unread on both.
func TestCompareColumn_RecordsWhatAPlanFileReads(t *testing.T) {
	tests := []struct {
		name           string
		dialect        string
		held, declared string
		statement      string
		want           difftypes.Rounding
	}{
		{"MySQL text under BOOLEAN", "mysql", "varchar(10)", "BOOLEAN", "ALTER TABLE t MODIFY COLUMN c BOOLEAN NULL",
			difftypes.Rounding{HeldType: "varchar(10)", DeclaredType: "tinyint", Unread: true}},
		{"MySQL a decimal under BOOLEAN", "mysql", "decimal(8,2)", "BOOLEAN", "ALTER TABLE t MODIFY COLUMN c BOOLEAN NULL",
			difftypes.Rounding{HeldType: "decimal(8,2)", DeclaredType: "tinyint"}},
		{"MariaDB a decimal under BOOL", "mariadb", "decimal(8,2)", "BOOL", "ALTER TABLE t MODIFY COLUMN c BOOL NULL",
			difftypes.Rounding{HeldType: "decimal(8,2)", DeclaredType: "tinyint"}},
		{"MySQL text under YEAR", "mysql", "varchar(10)", "YEAR", "ALTER TABLE t MODIFY COLUMN c YEAR NULL",
			difftypes.Rounding{HeldType: "varchar(10)", DeclaredType: "YEAR", Unread: true}},
		{"SQL Server text under bit", "sqlserver", "varchar(10)", "bit", "ALTER TABLE t ALTER COLUMN c bit NULL",
			difftypes.Rounding{HeldType: "varchar(10)", DeclaredType: "bit", Unread: true}},
		{"ClickHouse text in a map under a number", "clickhouse", "Map(String, String)", "Map(String, Float32)",
			"ALTER TABLE t MODIFY COLUMN c Map(String, Float32)",
			difftypes.Rounding{HeldType: "Map(String, String)", DeclaredType: "Map(String, Float32)", Unread: true}},
		{"ClickHouse text in a tuple under a number", "clickhouse", "Tuple(String)", "Tuple(Float32)",
			"ALTER TABLE t MODIFY COLUMN c Tuple(Float32)",
			difftypes.Rounding{HeldType: "Tuple(String)", DeclaredType: "Tuple(Float32)", Unread: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDialect(c.Context(), temporalDeclaration(test.declared),
				heldTemporalColumn(test.held), test.dialect, builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			changes, err := roundingscan.FromStatements(test.dialect, []string{test.statement}, heldColumnC(test.held),
				typechange.Domains{})
			c.Assert(err, qt.IsNil)

			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].Rounding, qt.DeepEquals, &test.want)
			c.Assert(changes, qt.DeepEquals, []roundingscan.Change{{
				Table: "t", Column: "c", HeldType: test.want.HeldType, DeclaredType: test.want.DeclaredType,
				Temporal: test.want.Temporal, Unread: test.want.Unread,
			}})
		})
	}
}

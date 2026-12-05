package roundingscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/internal/roundingscan"
)

var (
	// amounts is an array of decimals on ClickHouse.
	amounts = roundingscan.Change{Table: "prices", Column: "amounts", HeldType: "Array(Decimal(8, 3))", DeclaredType: "Array(Decimal(8, 1))"}
	// amount is the scalar beside it.
	amount = roundingscan.Change{Table: "prices", Column: "amount", HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"}
)

// TestChanges_ListsAClickHouseArray lists an array on ClickHouse beside the
// scalar change, in the order the comparison lists them, so the run reads the
// array's elements as it reads the scalar.
func TestChanges_ListsAClickHouseArray(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
		TableName: "prices", ColumnsModified: []difftypes.ColumnDiff{
			{ColumnName: "amounts", Rounding: &difftypes.Rounding{HeldType: "Array(Decimal(8, 3))", DeclaredType: "Array(Decimal(8, 1))"}},
			{ColumnName: "amount", Rounding: &difftypes.Rounding{HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"}},
		},
	}}}

	got := roundingscan.Changes(diff, "clickhouse")

	c.Assert(got, qt.DeepEquals, []roundingscan.Change{amounts, amount})
}

// TestChanges_ListsAChangeNoConditionReads lists a change on an engine that
// states conditions, but none for its kind, here an array spelling on SQL
// Server, so that Refuse refuses it rather than let the server convert it
// unread. Leaving it out is how an array on ClickHouse converted in silence.
func TestChanges_ListsAChangeNoConditionReads(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
		TableName: "prices", ColumnsModified: []difftypes.ColumnDiff{
			{ColumnName: "amounts", Rounding: &difftypes.Rounding{HeldType: "decimal(8,3)[]", DeclaredType: "decimal(8,1)[]"}},
		},
	}}}

	got := roundingscan.Changes(diff, "sqlserver")

	c.Assert(got, qt.DeepEquals, []roundingscan.Change{
		{Table: "prices", Column: "amounts", HeldType: "decimal(8,3)[]", DeclaredType: "decimal(8,1)[]"},
	})
	c.Assert(roundingscan.Check("sqlserver", got[0]), qt.ErrorMatches, `dialect "sqlserver" reads no value of such a change`)
}

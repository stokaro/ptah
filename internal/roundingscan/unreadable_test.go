package roundingscan_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/rundiag"
)

var (
	// amounts is an array ClickHouse converts with no condition that reads it.
	amounts = roundingscan.Change{Table: "prices", Column: "amounts", HeldType: "Array(Decimal(8, 3))", DeclaredType: "Array(Decimal(8, 1))"}
	// amount is the scalar beside it, which a condition reads.
	amount = roundingscan.Change{Table: "prices", Column: "amount", HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"}
)

// TestChanges_ListsAChangeNoConditionReads lists an array on ClickHouse beside the
// scalar change a condition reads, in the order the comparison lists them, so the
// run can warn of the array rather than convert it in silence.
func TestChanges_ListsAChangeNoConditionReads(t *testing.T) {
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

// TestUnreadable answers true only for a change a registered engine converts
// with no condition that reads it. An engine that refuses every such change
// (Oracle) or does not enforce a size (SQLite) states no condition at all, and
// an engine no descriptor describes is refused rather than warned of.
func TestUnreadable(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  roundingscan.Change
		want    bool
	}{
		{"a ClickHouse array", "clickhouse", amounts, true},
		{"a ClickHouse scalar", "clickhouse", amount, false},
		{"a PostgreSQL array", "postgres",
			roundingscan.Change{Table: "prices", Column: "amounts", HeldType: "numeric(8,3)[]", DeclaredType: "numeric(8,1)[]"}, false},
		{"an engine that refuses the conversion itself", "oracle",
			roundingscan.Change{Table: "PRICES", Column: "AMOUNT", HeldType: "NUMBER(8,3)", DeclaredType: "NUMBER(8,1)"}, false},
		{"a dialect nobody registered", "nosuchdialect", amounts, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingscan.Unreadable(test.dialect, test.change), qt.Equals, test.want)
		})
	}
}

// TestWarnUnread_WritesEachColumnBeforeThePlan pins that a run hears of each
// column no condition reads, with both types and what the server does to its
// values, when the warning is raised, since the plan converts it next.
func TestWarnUnread_WritesEachColumnBeforeThePlan(t *testing.T) {
	c := qt.New(t)
	var stream bytes.Buffer
	ctx := rundiag.With(c.Context(), rundiag.New(rundiag.Options{Stream: &stream}))
	events := roundingscan.Change{Table: "app.events", Column: "at", HeldType: "Array(DateTime64(6))", DeclaredType: "Array(DateTime64(3))", Temporal: true}

	roundingscan.WarnUnread(ctx, "clickhouse", []roundingscan.Change{amounts, events})

	c.Assert(stream.String(), qt.Equals, `warning: column "amounts" of table "prices" changes from Array(Decimal(8, 3)) `+
		`to Array(Decimal(8, 1)), which keeps fewer digits after the point, without a scan of the values the table holds, `+
		`because Ptah has no condition that reads such a change on clickhouse: the server rounds or cuts each value to the new digits
warning: column "at" of table "app.events" changes from Array(DateTime64(6)) to Array(DateTime64(3)), which keeps `+
		`fewer digits after the point, without a scan of the values the table holds, because Ptah has no condition that `+
		`reads such a change on clickhouse: the server rounds or cuts each value to the new digits
`)
}

// TestWarnUnread_NoChangeWritesNothing is the control: no change, no warning.
func TestWarnUnread_NoChangeWritesNothing(t *testing.T) {
	c := qt.New(t)
	var stream bytes.Buffer
	ctx := rundiag.With(c.Context(), rundiag.New(rundiag.Options{Stream: &stream}))

	roundingscan.WarnUnread(ctx, "clickhouse", nil)

	c.Assert(stream.String(), qt.Equals, "")
}

//go:build integration

package valuerounding_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// wideRangeColumns converts ClickHouse columns whose types span a wide range
// to types of a narrower one. Measured on 26.11, MODIFY COLUMN stores a Date32
// of 1950-01-01 as 2129-06-07 under Date, and a DateTime64(0) of 1950-01-01
// 10:00:00 as 2086-02-06 16:28:16 under DateTime, without an error.
var wideRangeColumns = []struct {
	name string
	// table holds the column at; outside inserts a row the narrower type
	// cannot hold, and inside one it can.
	table, outside, inside string
	desired, read          string
	// held is the row outside inserts, read back; kept the row inside
	// inserts, read back after the change.
	held, kept string
	refused    string
}{
	{
		name:    "a Date32 under Date",
		table:   "CREATE TABLE events (id Int32, at Date32) ENGINE = MergeTree ORDER BY id",
		outside: "INSERT INTO events VALUES (1, '1950-01-01')",
		inside:  "INSERT INTO events VALUES (1, '2024-01-01')",
		desired: "CREATE TABLE events (id Int32, at Date) ENGINE = MergeTree ORDER BY id;\n",
		read:    "SELECT toString(at) || '|' || toTypeName(at) FROM events",
		held:    "1950-01-01|Date32", kept: "2024-01-01|Date",
		refused: `column "at" of table "events" from Date32 to Date, where 1 row holds a value outside the range of the new type`,
	},
	{
		name:    "a DateTime64(0) under DateTime",
		table:   "CREATE TABLE events (id Int32, at DateTime64(0, 'UTC')) ENGINE = MergeTree ORDER BY id",
		outside: "INSERT INTO events VALUES (1, '1950-01-01 10:00:00')",
		inside:  "INSERT INTO events VALUES (1, '2024-01-01 10:00:01')",
		desired: "CREATE TABLE events (id Int32, at DateTime('UTC')) ENGINE = MergeTree ORDER BY id;\n",
		read:    "SELECT toString(at) || '|' || toTypeName(at) FROM events",
		held:    "1950-01-01 10:00:00|DateTime64(0, 'UTC')", kept: "2024-01-01 10:00:01|DateTime('UTC')",
		refused: `column "at" of table "events" from DateTime64(0, 'UTC') to DateTime('UTC'), where 1 row holds a value outside the range of the new type`,
	},
}

// TestSchemaApplyRefusesAWideRangeUnderANarrowerOneClickHouseE2E converts a
// value the narrower type cannot hold. The apply reads the rows first,
// refuses, and the value and the type stay.
func TestSchemaApplyRefusesAWideRangeUnderANarrowerOneClickHouseE2E(t *testing.T) {
	for _, column := range wideRangeColumns {
		t.Run(column.name, func(t *testing.T) {
			c := qt.New(t)
			target := clickHouseServer.scratch(c, column.table, column.outside)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, column.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains,
				"refusing a type change that holds fewer values than the type the column holds while the table holds values it would change")
			c.Assert(applied.Stderr, qt.Contains, column.refused)
			c.Assert(read(c, target, column.read), qt.Equals, column.held)
		})
	}
}

// TestSchemaApplyConvertsAWideRangeTheNarrowerOneHoldsClickHouseE2E is the
// control: a value inside the narrower range converts without
// --allow-value-rounding and reads back unchanged.
func TestSchemaApplyConvertsAWideRangeTheNarrowerOneHoldsClickHouseE2E(t *testing.T) {
	for _, column := range wideRangeColumns {
		t.Run(column.name, func(t *testing.T) {
			c := qt.New(t)
			target := clickHouseServer.scratch(c, column.table, column.inside)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, column.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(read(c, target, column.read), qt.Equals, column.kept)
		})
	}
}

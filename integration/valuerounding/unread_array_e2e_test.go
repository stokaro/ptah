//go:build integration

package valuerounding_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// unreadArray is the warning a run raises for the ClickHouse array below: no
// condition reads the values of an array on ClickHouse, so the plan converts it
// without a scan.
const unreadArray = `warning: column "amounts" of table "prices" changes from Array(Decimal(8, 3)) to ` +
	`Array(Decimal(8, 1)), which keeps fewer digits after the point, without a scan of the values the table holds, ` +
	`because Ptah has no condition that reads such a change on clickhouse: the server rounds or cuts each value to ` +
	`the new digits`

// TestSchemaApplyWarnsOfAClickHouseArrayNoConditionReadsE2E gives an array of
// decimals on ClickHouse a lower scale over values with digits past it. No
// condition reads an array there, so the run warns of the column before the
// plan, applies, and the server cuts each element. The decimal beside it is
// read as any other, and holds only values that fit. Without the warning the
// plan converts the array with nothing said.
func TestSchemaApplyWarnsOfAClickHouseArrayNoConditionReadsE2E(t *testing.T) {
	c := qt.New(t)
	target := engineNamed(c, "clickhouse").server.scratch(c,
		"CREATE TABLE prices (id Int32, amount Decimal(8, 3), amounts Array(Decimal(8, 3))) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO prices VALUES (1, 1.5, [1234.567, 1.5]), (2, 2.5, [])",
	)
	desired := "CREATE TABLE prices (id Int32, amount Decimal(8, 1), amounts Array(Decimal(8, 1))) " +
		"ENGINE = MergeTree ORDER BY id;\n"

	applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
	c.Assert(applied.Stderr, qt.Contains, unreadArray)
	c.Assert(applied.Stderr, qt.Not(qt.Contains), `column "amount" of table "prices" changes`)
	c.Assert(read(c, target, "SELECT arrayStringConcat(groupArray(concat(toString(amount), '|', toString(amounts))), ',') "+
		"FROM (SELECT * FROM prices ORDER BY id)"), qt.Equals, "1.5|[1234.5,1.5],2.5|[]")
}

// TestSchemaApplyPlanWarnsOfAClickHouseArrayNoConditionReadsE2E saves the plan
// that gives the array a lower scale while it holds no value past it, then
// writes one and applies the saved plan. The apply reads the plan's statements,
// warns of the array before the plan runs, and the server cuts the element.
// Without the warning the saved plan converts the array with nothing said,
// though the run that computed it warned.
func TestSchemaApplyPlanWarnsOfAClickHouseArrayNoConditionReadsE2E(t *testing.T) {
	c := qt.New(t)
	target := engineNamed(c, "clickhouse").server.scratch(c,
		"CREATE TABLE prices (id Int32, amounts Array(Decimal(8, 3))) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO prices VALUES (1, [1.5])",
	)
	desired := "CREATE TABLE prices (id Int32, amounts Array(Decimal(8, 1))) ENGINE = MergeTree ORDER BY id;\n"
	plan := filepath.Join(c.TempDir(), "array.plan.json")
	planned := ptah(c, "schema", "plan", "--db-url", target, "--schema-file", schemaFile(c, desired), "--save", "--output", plan)
	c.Assert(planned.ExitCode, qt.Equals, 0, outcome(planned))
	run(c, target, "INSERT INTO prices VALUES (2, [1234.567])")

	applied := ptah(c, "schema", "apply", "--db-url", target, "--plan", plan, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
	c.Assert(applied.Stderr, qt.Contains, `warning: column "amounts" of table "prices" changes from Array(Decimal(8, 3)) to `+
		`Array(Decimal(8, 1)), which keeps fewer digits after the point, without a scan of the values the table holds`)
	c.Assert(read(c, target, "SELECT arrayStringConcat(groupArray(toString(amounts)), ',') FROM (SELECT * FROM prices ORDER BY id)"),
		qt.Equals, "[1.5],[1234.5]")
}

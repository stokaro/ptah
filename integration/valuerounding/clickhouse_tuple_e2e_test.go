//go:build integration

package valuerounding_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseServer is the ClickHouse server, with a database of its own per
// test.
var clickHouseServer = server{engine: dbtarget.ClickHouse, create: "CREATE DATABASE `%[1]s`",
	drop: []string{"DROP DATABASE IF EXISTS `%[1]s` SYNC"}}

// reorderedTuple declares the elements of prices.pair in the other order,
// each keeping the type of its name's position: a lowers to one digit after
// the point and b rises to three.
const reorderedTuple = "CREATE TABLE prices (id Int32, pair Tuple(b Decimal(8, 3), a Decimal(8, 1))) " +
	"ENGINE = MergeTree ORDER BY id;\n"

// pairRead is prices.pair of each row, in the order of the ids.
const pairRead = "SELECT arrayStringConcat(groupArray(toString(pair)), ',') FROM (SELECT pair FROM prices ORDER BY id)"

// TestSchemaApplyReadsATupleByNameClickHouseE2E applies the reordered Tuple
// over a row whose a holds three digits after the point. ClickHouse converts a
// named Tuple by name, so a goes from Decimal(8, 3) to Decimal(8, 1): the apply
// refuses after reading the row, and the value stays. Paired by position, the
// change read as a wider a and a narrower b over values that fit, and the server
// stored (1.234, 5.6) as (5.6, 1.2).
func TestSchemaApplyReadsATupleByNameClickHouseE2E(t *testing.T) {
	c := qt.New(t)
	target := clickHouseServer.scratch(c,
		"CREATE TABLE prices (id Int32, pair Tuple(a Decimal(8, 3), b Decimal(8, 1))) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO prices VALUES (1, (1.234, 5.6))")

	applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, reorderedTuple), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
	c.Assert(applied.Stderr, qt.Contains, `column "pair" of table "prices" from Tuple(a Decimal(8, 3), b Decimal(8, 1)) to `+
		`Tuple(b Decimal(8, 3), a Decimal(8, 1)), where 1 row holds a value `+fewerDigits)
	c.Assert(read(c, target, pairRead), qt.Equals, "(1.234,5.6)")
}

// TestSchemaApplyConvertsATupleByNameClickHouseE2E is the control: over a row
// whose a fits one digit after the point, the reordered Tuple applies, and each
// value moves with its name.
func TestSchemaApplyConvertsATupleByNameClickHouseE2E(t *testing.T) {
	c := qt.New(t)
	target := clickHouseServer.scratch(c,
		"CREATE TABLE prices (id Int32, pair Tuple(a Decimal(8, 3), b Decimal(8, 1))) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO prices VALUES (1, (1.2, 5.6))")

	applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, reorderedTuple), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
	c.Assert(read(c, target, pairRead), qt.Equals, "(5.6,1.2)")
}

// TestSchemaApplyRefusesATupleOfOtherNamesClickHouseE2E declares a Tuple of
// another element than the column holds, over a row that has no digit to lose.
// The server drops the element the new Tuple does not name and fills the other
// with its default, which no condition reads, so the apply refuses unread and
// the value stays.
func TestSchemaApplyRefusesATupleOfOtherNamesClickHouseE2E(t *testing.T) {
	c := qt.New(t)
	target := clickHouseServer.scratch(c,
		"CREATE TABLE prices (id Int32, pair Tuple(a Decimal(8, 3))) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO prices VALUES (1, tuple(1.2))")
	desired := "CREATE TABLE prices (id Int32, pair Tuple(a Decimal(8, 1), b String)) ENGINE = MergeTree ORDER BY id;\n"

	applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
	c.Assert(applied.Stderr, qt.Contains, "refusing a type change from or to a type Ptah reads no values of")
	c.Assert(applied.Stderr, qt.Contains, `column "pair" of table "prices" from Tuple(a Decimal(8, 3)) to Tuple(a Decimal(8, 1), b String) `+
		`(the server converts Tuples whose element names do not match by a rule Ptah does not read)`)
	c.Assert(read(c, target, pairRead), qt.Equals, "(1.2)")
}

// TestSchemaApplyConvertsATupleOfOtherNamesByPositionClickHouseE2E declares a
// Tuple whose names the column's Tuple shares none of. ClickHouse converts such
// Tuples by position, so (7, 'x') stays (7, 'x'): the apply reads the change
// as one that keeps the values, and applies it.
func TestSchemaApplyConvertsATupleOfOtherNamesByPositionClickHouseE2E(t *testing.T) {
	c := qt.New(t)
	target := clickHouseServer.scratch(c,
		"CREATE TABLE prices (id Int32, pair Tuple(a Int32, b String)) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO prices VALUES (1, (7, 'x'))")
	desired := "CREATE TABLE prices (id Int32, pair Tuple(x Int32, y String)) ENGINE = MergeTree ORDER BY id;\n"

	applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
	c.Assert(read(c, target, `SELECT toString(pair) || '|' || replaceRegexpAll(toTypeName(pair), '\\s', '') FROM prices`), qt.Equals,
		"(7,'x')|Tuple(xInt32,yString)")
}

// TestSchemaApplyReadsATupleOfOtherNamesByPositionClickHouseE2E declares a
// Tuple of other names whose element keeps one digit after the point, over a
// row with three. Paired by position, as the server converts it, the change
// rounds the element: the apply refuses after reading the row, and the value
// stays.
func TestSchemaApplyReadsATupleOfOtherNamesByPositionClickHouseE2E(t *testing.T) {
	c := qt.New(t)
	target := clickHouseServer.scratch(c,
		"CREATE TABLE prices (id Int32, pair Tuple(a Decimal(8, 3))) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO prices VALUES (1, tuple(1.234))")
	desired := "CREATE TABLE prices (id Int32, pair Tuple(x Decimal(8, 1))) ENGINE = MergeTree ORDER BY id;\n"

	applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
	c.Assert(applied.Stderr, qt.Contains, `column "pair" of table "prices" from Tuple(a Decimal(8, 3)) to Tuple(x Decimal(8, 1)), `+
		`where 1 row holds a value `+fewerDigits)
	c.Assert(read(c, target, pairRead), qt.Equals, "(1.234)")
}

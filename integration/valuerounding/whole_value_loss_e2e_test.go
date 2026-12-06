//go:build integration

package valuerounding_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A timestamp or a date put under a time of day loses its date, and an integer
// put under a type that holds fewer values loses the value itself: ClickHouse
// wraps it into the new type's range and SQL Server stores every number other
// than 0 under bit as 1. Each engine below converts these without an error.
// Row 1 holds a value each change takes something from, and row 2 holds NULL
// times and integers every new type holds, which no change counts.

// The wording a refused column carries for each kind.
const (
	noDate     = "whose date the new type removes"
	outOfRange = "outside the range of the new type, which the server stores as another value without an error"
)

// wholeValueEngines are the engines whose servers convert such a change without
// an error.
var wholeValueEngines = []roundingEngine{
	{
		name:     "postgres",
		server:   postgresServer,
		table:    "CREATE TABLE prices (id int PRIMARY KEY, at timestamp(6), zoned timestamptz)",
		desired:  "CREATE TABLE prices (id int PRIMARY KEY, at time(6), zoned timetz);\n",
		digits:   "INSERT INTO prices VALUES (1, '2024-01-01 10:00:00.5', '2024-01-01 10:00:00+00'), (2, NULL, NULL)",
		fits:     "INSERT INTO prices VALUES (2, NULL, NULL)",
		readBack: "SELECT string_agg(concat_ws('|', id, coalesce(at::text, 'NULL'), coalesce(zoned::text, 'NULL')), ',' ORDER BY id) FROM prices",
		held:     "1|2024-01-01 10:00:00.5|2024-01-01 10:00:00+00,2|NULL|NULL",
		fitted:   "2|NULL|NULL",
		refused: []string{
			`column "at" of table "public.prices" from timestamp to time(6), where 1 row holds a value ` + noDate,
			`column "zoned" of table "public.prices" from timestamptz to timetz, where 1 row holds a value ` + noDate,
		},
	},
	{
		name:     "mysql",
		server:   server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:    "CREATE TABLE prices (id INT PRIMARY KEY, at DATETIME(6), day DATE)",
		desired:  "CREATE TABLE prices (id INT PRIMARY KEY, at TIME(6), day TIME);\n",
		digits:   "INSERT INTO prices VALUES (1, '2024-01-01 10:00:00.5', '2024-01-01'), (2, NULL, NULL)",
		fits:     "INSERT INTO prices VALUES (2, NULL, NULL)",
		readBack: "SELECT GROUP_CONCAT(CONCAT_WS('|', id, IFNULL(at, 'NULL'), IFNULL(day, 'NULL')) ORDER BY id SEPARATOR ',') FROM prices",
		held:     "1|2024-01-01 10:00:00.500000|2024-01-01,2|NULL|NULL",
		fitted:   "2|NULL|NULL",
		refused: []string{
			`column "at" of table "prices" from datetime(6) to TIME(6), where 1 row holds a value ` + noDate,
			`column "day" of table "prices" from date to TIME, where 1 row holds a value ` + noDate,
		},
	},
	{
		name:     "mariadb",
		server:   server{engine: dbtarget.MariaDBAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:    "CREATE TABLE prices (id INT PRIMARY KEY, at DATETIME(6), day DATE)",
		desired:  "CREATE TABLE prices (id INT PRIMARY KEY, at TIME(6), day TIME);\n",
		digits:   "INSERT INTO prices VALUES (1, '2024-01-01 10:00:00.5', '2024-01-01'), (2, NULL, NULL)",
		fits:     "INSERT INTO prices VALUES (2, NULL, NULL)",
		readBack: "SELECT GROUP_CONCAT(CONCAT_WS('|', id, IFNULL(at, 'NULL'), IFNULL(day, 'NULL')) ORDER BY id SEPARATOR ',') FROM prices",
		held:     "1|2024-01-01 10:00:00.500000|2024-01-01,2|NULL|NULL",
		fitted:   "2|NULL|NULL",
		refused: []string{
			`column "at" of table "prices" from datetime(6) to TIME(6), where 1 row holds a value ` + noDate,
			`column "day" of table "prices" from date to TIME, where 1 row holds a value ` + noDate,
		},
	},
	{
		name:    "sqlserver",
		server:  sqlServerServer,
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, at DATETIME2(7), flag INT)",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, at TIME(7), flag BIT);\n",
		digits:  "INSERT INTO prices VALUES (1, '2024-01-01 10:00:00.5', 5), (2, NULL, 1)",
		fits:    "INSERT INTO prices VALUES (2, NULL, 1)",
		readBack: "SELECT STRING_AGG(CONCAT_WS('|', id, ISNULL(CONVERT(varchar(40), at, 121), 'NULL'), flag), ',') " +
			"WITHIN GROUP (ORDER BY id) FROM prices",
		held:   "1|2024-01-01 10:00:00.5000000|5,2|NULL|1",
		fitted: "2|NULL|1",
		refused: []string{
			`column "at" of table "prices" from DATETIME2 to TIME(7), where 1 row holds a value ` + noDate,
			`column "flag" of table "prices" from INT to BIT, where 1 row holds a value ` + outOfRange,
		},
	},
	{
		name:   "clickhouse",
		server: server{engine: dbtarget.ClickHouse, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s` SYNC"}},
		table: "CREATE TABLE prices (id Int32, small Int64, flipped Int32, at Nullable(DateTime64(3)), pair Tuple(a Int32, b String)) " +
			"ENGINE = MergeTree ORDER BY id",
		desired: "CREATE TABLE prices (id Int32, small Int8, flipped UInt64, at Nullable(Time64(3)), pair Tuple(a UInt32, b String)) " +
			"ENGINE = MergeTree ORDER BY id;\n",
		digits: "INSERT INTO prices VALUES (1, 300, -5, '2024-01-01 10:00:00.5', (-3, 'x')), (2, 7, 5, NULL, (3, 'y'))",
		fits:   "INSERT INTO prices VALUES (2, 7, 5, NULL, (3, 'y'))",
		readBack: "SELECT arrayStringConcat(groupArray(concat(toString(id), '|', toString(small), '|', toString(flipped), '|', " +
			"ifNull(toString(at), 'NULL'), '|', toString(pair))), ',') FROM (SELECT * FROM prices ORDER BY id)",
		held:   "1|300|-5|2024-01-01 10:00:00.500|(-3,'x'),2|7|5|NULL|(3,'y')",
		fitted: "2|7|5|NULL|(3,'y')",
		refused: []string{
			`column "small" of table "prices" from Int64 to Int8, where 1 row holds a value ` + outOfRange,
			`column "flipped" of table "prices" from Int32 to UInt64, where 1 row holds a value ` + outOfRange,
			`column "at" of table "prices" from DateTime64(3) to Time64(3), where 1 row holds a value ` + noDate,
			`column "pair" of table "prices" from Tuple(a Int32, b String) to Tuple(a UInt32, b String), where 1 row holds a value ` +
				outOfRange,
		},
	},
}

// TestSchemaApplyRefusesAWholeValueLossE2E applies the change over a row each
// new type takes something from. The run names each column with the types, the
// rows that would change and what the change takes from them, exits 2, and
// every value reads back as it was. Without a rule for these changes the server
// converted them: the date went, 300 read back as 44 and 5 as 1.
func TestSchemaApplyRefusesAWholeValueLossE2E(t *testing.T) {
	for _, engine := range wholeValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.digits)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			for _, column := range engine.refused {
				c.Assert(applied.Stderr, qt.Contains, column)
			}
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.held)
		})
	}
}

// TestSchemaApplyChangesWholeValuesEveryTypeKeepsE2E is the control: over NULL
// times and integers each new type holds, the same change applies and the
// values read back unchanged.
func TestSchemaApplyChangesWholeValuesEveryTypeKeepsE2E(t *testing.T) {
	for _, engine := range wholeValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.fits)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.fitted)
		})
	}
}

// TestSchemaApplyRefusesASignedIntegerUnderUInt256UnreadE2E converts a
// ClickHouse Int256 holding -1 to UInt256. MODIFY COLUMN stores -1 as
// 2^256 - 1 without an error, and the round trip reads it back as -1, so no
// condition can count the row: the apply refuses the change unread, and the
// value stays.
func TestSchemaApplyRefusesASignedIntegerUnderUInt256UnreadE2E(t *testing.T) {
	c := qt.New(t)
	target := clickHouseServer.scratch(c, "CREATE TABLE prices (id Int32, big Int256) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO prices VALUES (1, -1)")
	desired := "CREATE TABLE prices (id Int32, big UInt256) ENGINE = MergeTree ORDER BY id;\n"

	applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
	c.Assert(applied.Stderr, qt.Contains, "refusing a type change from or to a type Ptah reads no values of")
	c.Assert(applied.Stderr, qt.Contains, `column "big" of table "prices" from Int256 to UInt256 `+
		`(a negative value stored under UInt256 reads back as itself, so no condition can count it)`)
	c.Assert(read(c, target, "SELECT toString(big) || '|' || toTypeName(big) FROM prices"), qt.Equals, "-1|Int256")
}

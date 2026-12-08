//go:build integration

package valuerounding_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// timeAsNumberEngines are the servers whose ALTER converts a time to a number
// in place, rounding or cutting what the number has no room for: MySQL and
// MariaDB store a DATETIME(6) as the digits of its date and time, which a
// DOUBLE holds to 1/256 of a second at that size, and ClickHouse stores a
// DateTime as its seconds, which a Float32 holds in steps of 128 seconds:
// 1704103201 is stored as 1704103168. PostgreSQL and SQL Server refuse such
// an ALTER themselves.
var timeAsNumberEngines = []struct {
	name   string
	server server
	// table holds the column at, and rounds a row the number does not keep,
	// and keeps one it does.
	table, rounds, keeps string
	// desired converts at to the number named in refused.
	desired string
	// read reads at back as text.
	read string
	// held is at before any change, as read reads it, of the row rounds
	// inserts; kept is the row keeps inserts, read back after the change.
	held, kept string
	// refused is how the refusal names the column and its two types.
	refused string
}{
	{
		name:    "mysql",
		server:  server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE events (id INT PRIMARY KEY, at DATETIME(6))",
		rounds:  "INSERT INTO events VALUES (1, '2024-01-01 10:00:01.123456')",
		keeps:   "INSERT INTO events VALUES (1, '2024-01-01 10:00:01.125')",
		desired: "CREATE TABLE events (id INT PRIMARY KEY, at DOUBLE);\n",
		read:    "SELECT CAST(at AS CHAR) FROM events",
		held:    "2024-01-01 10:00:01.123456", kept: "20240101100001.125",
		refused: `column "at" of table "events" from datetime(6) to DOUBLE, where 1 row holds a value the number does not keep`,
	},
	{
		name:    "mariadb",
		server:  server{engine: dbtarget.MariaDBAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE events (id INT PRIMARY KEY, at DATETIME(6))",
		rounds:  "INSERT INTO events VALUES (1, '2024-01-01 10:00:01.123456')",
		keeps:   "INSERT INTO events VALUES (1, '2024-01-01 10:00:01.125')",
		desired: "CREATE TABLE events (id INT PRIMARY KEY, at DOUBLE);\n",
		read:    "SELECT CAST(at AS CHAR) FROM events",
		held:    "2024-01-01 10:00:01.123456", kept: "20240101100001.125",
		refused: `column "at" of table "events" from datetime(6) to DOUBLE, where 1 row holds a value the number does not keep`,
	},
	{
		name:    "clickhouse",
		server:  server{engine: dbtarget.ClickHouse, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s` SYNC"}},
		table:   "CREATE TABLE events (id Int32, at DateTime('UTC')) ENGINE = MergeTree ORDER BY id",
		rounds:  "INSERT INTO events VALUES (1, '2024-01-01 10:00:01')",
		keeps:   "INSERT INTO events VALUES (1, '2024-01-01 09:59:28')",
		desired: "CREATE TABLE events (id Int32, at Float32) ENGINE = MergeTree ORDER BY id;\n",
		read:    "SELECT toString(toUInt32(at)) FROM events",
		held:    "1704103201", kept: "1704103168",
		refused: `column "at" of table "events" from DateTime('UTC') to Float32, where 1 row holds a value the number does not keep`,
	},
}

// timeAsNumberRefusal is how a refusal names a time converted to a number.
const timeAsNumberRefusal = "refusing a type change that converts a time to a number while the table holds values it would change"

// TestSchemaApplyRefusesATimeTheNumberRoundsE2E converts a column of times to
// a number while it holds a time the number does not keep: the apply reads
// the rows, refuses, and the value reads back unchanged.
func TestSchemaApplyRefusesATimeTheNumberRoundsE2E(t *testing.T) {
	for _, engine := range timeAsNumberEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.rounds)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, timeAsNumberRefusal)
			c.Assert(applied.Stderr, qt.Contains, engine.refused)
			c.Assert(read(c, target, engine.read), qt.Equals, engine.held)
		})
	}
}

// TestSchemaApplyConvertsATimeTheNumberKeepsE2E is the control: over a time
// the number holds exactly, the same change applies, and the number reads
// back as the time's own reckoning on the engine.
func TestSchemaApplyConvertsATimeTheNumberKeepsE2E(t *testing.T) {
	for _, engine := range timeAsNumberEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.keeps)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(read(c, target, engine.read), qt.Equals, engine.kept)
		})
	}
}

// textUnderNumberEngines are servers that parse text into a number in place
// and round what the number does not keep: '0.1234567891' is stored as
// 0.123457 under MySQL's and MariaDB's FLOAT, as 0.12345679 under
// ClickHouse's Float32 and as 0.1234568 under SQL Server's real. The same
// holds for a type that is no number by its name: MySQL and MariaDB store
// BOOLEAN and BOOL as TINYINT, so '1.5' becomes 2, MySQL stores '5' as 2005
// under YEAR, SQL Server stores '5' as 1 under bit, and ClickHouse parses the
// text inside a Map or a Tuple as it parses a String. No pair of types says
// which digits the text holds, so a plan counts every value that is not NULL.
var textUnderNumberEngines = []struct {
	name                string
	server              server
	table, row, desired string
	read, held, refused string
	// empty leaves the column with no value that is not NULL: a row whose
	// column is NULL, or no row where the column cannot hold NULL.
	empty string
	// readType reads the column's type, which is converted after the change.
	readType, converted string
}{
	{
		name:    "mysql",
		server:  server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, amount VARCHAR(40))",
		row:     "INSERT INTO prices VALUES (1, '0.1234567891')",
		empty:   "INSERT INTO prices VALUES (1, NULL)",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, amount FLOAT);\n",
		read:    "SELECT amount FROM prices", held: "0.1234567891",
		refused: `column "amount" of table "prices" from varchar(40) to FLOAT (the server parses text into a number or a time`,
		readType: "SELECT DATA_TYPE FROM information_schema.COLUMNS " +
			"WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'prices' AND COLUMN_NAME = 'amount'",
		converted: "float",
	},
	{
		name:    "mariadb",
		server:  server{engine: dbtarget.MariaDBAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, amount VARCHAR(40))",
		row:     "INSERT INTO prices VALUES (1, '0.1234567891')",
		empty:   "INSERT INTO prices VALUES (1, NULL)",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, amount FLOAT);\n",
		read:    "SELECT amount FROM prices", held: "0.1234567891",
		refused: `column "amount" of table "prices" from varchar(40) to FLOAT (the server parses text into a number or a time`,
		readType: "SELECT DATA_TYPE FROM information_schema.COLUMNS " +
			"WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'prices' AND COLUMN_NAME = 'amount'",
		converted: "float",
	},
	{
		name:    "clickhouse",
		server:  server{engine: dbtarget.ClickHouse, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s` SYNC"}},
		table:   "CREATE TABLE prices (id Int32, amount Nullable(String)) ENGINE = MergeTree ORDER BY id",
		row:     "INSERT INTO prices VALUES (1, '0.1234567891')",
		empty:   "INSERT INTO prices VALUES (1, NULL)",
		desired: "CREATE TABLE prices (id Int32, amount Nullable(Float32)) ENGINE = MergeTree ORDER BY id;\n",
		read:    "SELECT toString(amount) FROM prices", held: "0.1234567891",
		refused:  `column "amount" of table "prices" from String to Float32 (the server parses text into a number or a time`,
		readType: "SELECT toTypeName(amount) FROM prices", converted: "Nullable(Float32)",
	},
	{
		name:    "sqlserver",
		server:  sqlServerServer,
		table:   "CREATE TABLE prices (id int PRIMARY KEY, amount nvarchar(40))",
		row:     "INSERT INTO prices VALUES (1, N'0.1234567891')",
		empty:   "INSERT INTO prices VALUES (1, NULL)",
		desired: "CREATE TABLE prices (id int PRIMARY KEY, amount real);\n",
		read:    "SELECT amount FROM prices", held: "0.1234567891",
		refused:   `column "amount" of table "prices" from NVARCHAR(40) to real (the server parses text into a number or a time`,
		readType:  "SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'prices' AND COLUMN_NAME = 'amount'",
		converted: "real",
	},
	{
		name:    "mysql boolean",
		server:  server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, amount VARCHAR(40))",
		row:     "INSERT INTO prices VALUES (1, '1.5')",
		empty:   "INSERT INTO prices VALUES (1, NULL)",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, amount BOOLEAN);\n",
		read:    "SELECT amount FROM prices", held: "1.5",
		refused: `column "amount" of table "prices" from varchar(40) to tinyint (the server parses text into a number or a time`,
		readType: "SELECT DATA_TYPE FROM information_schema.COLUMNS " +
			"WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'prices' AND COLUMN_NAME = 'amount'",
		converted: "tinyint",
	},
	{
		name:    "mariadb bool",
		server:  server{engine: dbtarget.MariaDBAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, amount VARCHAR(40))",
		row:     "INSERT INTO prices VALUES (1, '1.5')",
		empty:   "INSERT INTO prices VALUES (1, NULL)",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, amount BOOL);\n",
		read:    "SELECT amount FROM prices", held: "1.5",
		refused: `column "amount" of table "prices" from varchar(40) to tinyint (the server parses text into a number or a time`,
		readType: "SELECT DATA_TYPE FROM information_schema.COLUMNS " +
			"WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'prices' AND COLUMN_NAME = 'amount'",
		converted: "tinyint",
	},
	{
		name:    "mysql year",
		server:  server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, amount VARCHAR(40))",
		row:     "INSERT INTO prices VALUES (1, '5')",
		empty:   "INSERT INTO prices VALUES (1, NULL)",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, amount YEAR);\n",
		read:    "SELECT amount FROM prices", held: "5",
		refused: `column "amount" of table "prices" from varchar(40) to YEAR (the server parses text into a number or a time`,
		readType: "SELECT DATA_TYPE FROM information_schema.COLUMNS " +
			"WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'prices' AND COLUMN_NAME = 'amount'",
		converted: "year",
	},
	{
		name:    "sqlserver bit",
		server:  sqlServerServer,
		table:   "CREATE TABLE prices (id int PRIMARY KEY, amount varchar(10))",
		row:     "INSERT INTO prices VALUES (1, '5')",
		empty:   "INSERT INTO prices VALUES (1, NULL)",
		desired: "CREATE TABLE prices (id int PRIMARY KEY, amount bit);\n",
		read:    "SELECT amount FROM prices", held: "5",
		refused:   `column "amount" of table "prices" from VARCHAR(10) to bit (the server parses text into a number or a time`,
		readType:  "SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'prices' AND COLUMN_NAME = 'amount'",
		converted: "bit",
	},
	{
		name:    "clickhouse map",
		server:  server{engine: dbtarget.ClickHouse, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s` SYNC"}},
		table:   "CREATE TABLE prices (id Int32, amount Map(String, String)) ENGINE = MergeTree ORDER BY id",
		row:     "INSERT INTO prices VALUES (1, map('k', '0.1234567891'))",
		empty:   "TRUNCATE TABLE prices",
		desired: "CREATE TABLE prices (id Int32, amount Map(String, Float32)) ENGINE = MergeTree ORDER BY id;\n",
		read:    "SELECT toString(amount) FROM prices", held: "{'k':'0.1234567891'}",
		refused:   `column "amount" of table "prices" from Map(String, String) to Map(String, Float32) (the server parses text into a number or a time`,
		readType:  "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 'prices' AND name = 'amount'",
		converted: "Map(String, Float32)",
	},
	{
		name:    "clickhouse tuple",
		server:  server{engine: dbtarget.ClickHouse, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s` SYNC"}},
		table:   "CREATE TABLE prices (id Int32, amount Tuple(String)) ENGINE = MergeTree ORDER BY id",
		row:     "INSERT INTO prices VALUES (1, tuple('0.1234567891'))",
		empty:   "TRUNCATE TABLE prices",
		desired: "CREATE TABLE prices (id Int32, amount Tuple(Float32)) ENGINE = MergeTree ORDER BY id;\n",
		read:    "SELECT toString(amount) FROM prices", held: "('0.1234567891')",
		refused:   `column "amount" of table "prices" from Tuple(String) to Tuple(Float32) (the server parses text into a number or a time`,
		readType:  "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 'prices' AND name = 'amount'",
		converted: "Tuple(Float32)",
	},
}

// TestSchemaApplyRefusesTextUnderANumberE2E converts a column of text holding
// a value to a number. The apply counts every value that is not NULL, refuses
// with the count, names why and the request that makes it, and the text reads
// back unchanged.
func TestSchemaApplyRefusesTextUnderANumberE2E(t *testing.T) {
	for _, engine := range textUnderNumberEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.row)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, unreadRefusal)
			c.Assert(applied.Stderr, qt.Contains, engine.refused)
			c.Assert(applied.Stderr, qt.Contains, "where 1 row holds a value that Ptah cannot tell the new type keeps")
			c.Assert(applied.Stderr, qt.Contains, "or ask for the change with --allow-value-rounding")
			c.Assert(read(c, target, engine.read), qt.Equals, engine.held)
		})
	}
}

// TestSchemaApplyConvertsTextUnderANumberOverNoValueE2E converts a column of
// text whose only row holds NULL to a number, without --allow-value-rounding.
// The count of values that are not NULL is zero, so the apply converts the
// column. A count of every row would refuse it.
func TestSchemaApplyConvertsTextUnderANumberOverNoValueE2E(t *testing.T) {
	for _, engine := range textUnderNumberEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.empty)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(read(c, target, engine.readType), qt.Equals, engine.converted)
		})
	}
}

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
// 0.123457 under MySQL's and MariaDB's FLOAT and as 0.12345679 under
// ClickHouse's Float32.
var textUnderNumberEngines = []struct {
	name                string
	server              server
	table, row, desired string
	read, held, refused string
}{
	{
		name:    "mysql",
		server:  server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, amount VARCHAR(40))",
		row:     "INSERT INTO prices VALUES (1, '0.1234567891')",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, amount FLOAT);\n",
		read:    "SELECT amount FROM prices", held: "0.1234567891",
		refused: `column "amount" of table "prices" from varchar(40) to FLOAT (the server parses text into a number or a time`,
	},
	{
		name:    "mariadb",
		server:  server{engine: dbtarget.MariaDBAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, amount VARCHAR(40))",
		row:     "INSERT INTO prices VALUES (1, '0.1234567891')",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, amount FLOAT);\n",
		read:    "SELECT amount FROM prices", held: "0.1234567891",
		refused: `column "amount" of table "prices" from varchar(40) to FLOAT (the server parses text into a number or a time`,
	},
	{
		name:    "clickhouse",
		server:  server{engine: dbtarget.ClickHouse, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s` SYNC"}},
		table:   "CREATE TABLE prices (id Int32, amount String) ENGINE = MergeTree ORDER BY id",
		row:     "INSERT INTO prices VALUES (1, '0.1234567891')",
		desired: "CREATE TABLE prices (id Int32, amount Float32) ENGINE = MergeTree ORDER BY id;\n",
		read:    "SELECT toString(amount) FROM prices", held: "0.1234567891",
		refused: `column "amount" of table "prices" from String to Float32 (the server parses text into a number or a time`,
	},
}

// TestSchemaApplyRefusesTextUnderANumberE2E converts a column of text to a
// number. No pair of types says which digits the text holds, so the apply
// refuses the change as one Ptah reads no values of, names why and the request
// that makes it, and the text reads back unchanged.
func TestSchemaApplyRefusesTextUnderANumberE2E(t *testing.T) {
	for _, engine := range textUnderNumberEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.row)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, "refusing a type change from or to a type Ptah reads no values of")
			c.Assert(applied.Stderr, qt.Contains, engine.refused)
			c.Assert(read(c, target, engine.read), qt.Equals, engine.held)
		})
	}
}

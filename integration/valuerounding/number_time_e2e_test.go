//go:build integration

package valuerounding_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// numberAsTimeEngines are the servers whose ALTER converts a number to a time
// in place, reading it in a reckoning of their own and rounding or cutting
// what the time does not keep. MySQL and MariaDB read the digits of a date
// and a time and round or cut the fraction of a second: 20240101100001.625
// is stored as 10:00:02 on MySQL and 10:00:01 on MariaDB. ClickHouse reads
// seconds since 1970 and cuts the fraction. SQL Server reads days since 1900
// under datetime, whose step is 1/300 of a second, so 1.0000001 days reads
// back as 1.0000001157407408. PostgreSQL refuses such an ALTER itself.
var numberAsTimeEngines = []struct {
	name   string
	server server
	// table holds the column at, and rounds a row the time does not keep,
	// and keeps one it does.
	table, rounds, keeps string
	// desired converts at to the time named in refused.
	desired string
	// readNumber reads at back as text before the change, and readTime after.
	readNumber, readTime string
	// held is at before any change, of the row rounds inserts; kept is the
	// row keeps inserts, read back after the change.
	held, kept string
	// refused is how the refusal names the column and its two types.
	refused string
}{
	{
		name:       "mysql",
		server:     server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:      "CREATE TABLE events (id INT PRIMARY KEY, at DOUBLE)",
		rounds:     "INSERT INTO events VALUES (1, 20240101100001.625)",
		keeps:      "INSERT INTO events VALUES (1, 20240101100001)",
		desired:    "CREATE TABLE events (id INT PRIMARY KEY, at DATETIME);\n",
		readNumber: "SELECT CAST(at AS CHAR) FROM events", readTime: "SELECT CAST(at AS CHAR) FROM events",
		held: "20240101100001.625", kept: "2024-01-01 10:00:01",
		refused: `column "at" of table "events" from double to DATETIME, where 1 row holds a value the time does not keep`,
	},
	{
		name:       "mariadb",
		server:     server{engine: dbtarget.MariaDBAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:      "CREATE TABLE events (id INT PRIMARY KEY, at DOUBLE)",
		rounds:     "INSERT INTO events VALUES (1, 20240101100001.625)",
		keeps:      "INSERT INTO events VALUES (1, 20240101100001)",
		desired:    "CREATE TABLE events (id INT PRIMARY KEY, at DATETIME);\n",
		readNumber: "SELECT CAST(at AS CHAR) FROM events", readTime: "SELECT CAST(at AS CHAR) FROM events",
		held: "20240101100001.625", kept: "2024-01-01 10:00:01",
		refused: `column "at" of table "events" from double to DATETIME, where 1 row holds a value the time does not keep`,
	},
	{
		name:       "clickhouse",
		server:     clickHouseServer,
		table:      "CREATE TABLE events (id Int32, at Float64) ENGINE = MergeTree ORDER BY id",
		rounds:     "INSERT INTO events VALUES (1, 1704103201.5)",
		keeps:      "INSERT INTO events VALUES (1, 1704103201)",
		desired:    "CREATE TABLE events (id Int32, at DateTime) ENGINE = MergeTree ORDER BY id;\n",
		readNumber: "SELECT toString(at) FROM events", readTime: "SELECT toString(toUnixTimestamp(at)) FROM events",
		held: "1704103201.5", kept: "1704103201",
		refused: `column "at" of table "events" from Float64 to DateTime, where 1 row holds a value the time does not keep`,
	},
	{
		name:       "sqlserver",
		server:     sqlServerServer,
		table:      "CREATE TABLE events (id int PRIMARY KEY, at float)",
		rounds:     "INSERT INTO events VALUES (1, 1.0000001)",
		keeps:      "INSERT INTO events VALUES (1, 45000.5)",
		desired:    "CREATE TABLE events (id int PRIMARY KEY, at datetime);\n",
		readNumber: "SELECT CAST(CAST(at AS decimal(18,7)) AS varchar(40)) FROM events",
		readTime:   "SELECT CONVERT(varchar(30), at, 121) FROM events",
		held:       "1.0000001", kept: "2023-03-17 12:00:00.000",
		refused: `column "at" of table "events" from FLOAT to datetime, where 1 row holds a value the time does not keep`,
	},
}

// TestSchemaApplyRefusesANumberUnderATimeE2E converts a number the time does
// not keep to a time. The apply reads the rows first, refuses, names the
// change and the request that makes it, and the number reads back unchanged.
func TestSchemaApplyRefusesANumberUnderATimeE2E(t *testing.T) {
	for _, engine := range numberAsTimeEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.rounds)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains,
				"refusing a type change that converts a number to a time while the table holds values it would change")
			c.Assert(applied.Stderr, qt.Contains, engine.refused)
			c.Assert(applied.Stderr, qt.Contains, "or ask for the change with --allow-value-rounding")
			c.Assert(read(c, target, engine.readNumber), qt.Equals, engine.held)
		})
	}
}

// TestSchemaApplyConvertsANumberTheTimeKeepsE2E is the control: a number the
// time keeps converts without --allow-value-rounding, and reads back as the
// time it names.
func TestSchemaApplyConvertsANumberTheTimeKeepsE2E(t *testing.T) {
	for _, engine := range numberAsTimeEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.keeps)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(read(c, target, engine.readTime), qt.Equals, engine.kept)
		})
	}
}

//go:build integration

package valuerounding_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// mysqlFamily are the MySQL and MariaDB servers, each with a database of its
// own per test.
var mysqlFamily = []struct {
	name   string
	server server
}{
	{name: "mysql", server: server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}}},
	{name: "mariadb", server: server{engine: dbtarget.MariaDBAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}}},
}

// TestSchemaApplyRefusesAFloatOfDigitsE2E converts a decimal of three digits
// after the point to DOUBLE(10,2), FLOAT(10,2) and REAL(10,2), which round a
// value to two digits on every write. No CAST reads such a type, so the apply
// counts every value that is not NULL and refuses, and 12.345 stays. Read as a
// lower scale, the condition casts the value to DOUBLE, which keeps 12.345,
// and the server stores 12.35 with exit 0.
//
// REAL is a synonym the server stores as double, so the refusal names the
// column's new type double(10,2), as SHOW CREATE TABLE prints it.
func TestSchemaApplyRefusesAFloatOfDigitsE2E(t *testing.T) {
	for _, engine := range mysqlFamily {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, "CREATE TABLE prices (id INT PRIMARY KEY, a DECIMAL(10,3), b DECIMAL(10,3), r DECIMAL(10,3))",
				"INSERT INTO prices VALUES (1, 12.345, 12.345, 12.345)")
			desired := "CREATE TABLE prices (id INT PRIMARY KEY, a DOUBLE(10,2), b FLOAT(10,2), r REAL(10,2));\n"

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, unreadRefusal)
			c.Assert(applied.Stderr, qt.Contains, `column "a" of table "prices" from decimal(10,3) to DOUBLE(10,2) `+
				`(MySQL's FLOAT(M,D), DOUBLE(M,D) and REAL(M,D) round a value on every write, and no CAST reads them)`)
			c.Assert(applied.Stderr, qt.Contains, `column "b" of table "prices" from decimal(10,3) to FLOAT(10,2)`)
			c.Assert(applied.Stderr, qt.Contains, `column "r" of table "prices" from decimal(10,3) to double(10,2)`)
			c.Assert(read(c, target, "SELECT CONCAT_WS('|', a, b, r) FROM prices"), qt.Equals, "12.345|12.345|12.345")
		})
	}
}

// TestSchemaApplyKeepsADecimalUnderAWideFloatE2E converts a decimal holding
// 12345678.125 to FLOAT(30), which the server stores as DOUBLE and which keeps
// the value. The condition casts to DOUBLE, finds no row, and the apply runs.
// Cast to FLOAT, the condition read the value as 12345678 and refused a change
// that keeps it.
func TestSchemaApplyKeepsADecimalUnderAWideFloatE2E(t *testing.T) {
	for _, engine := range mysqlFamily {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, "CREATE TABLE prices (id INT PRIMARY KEY, amount DECIMAL(20,3))",
				"INSERT INTO prices VALUES (1, 12345678.125)")
			desired := "CREATE TABLE prices (id INT PRIMARY KEY, amount FLOAT(30));\n"

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(read(c, target, "SELECT CONCAT(amount, '|', DATA_TYPE) FROM prices, information_schema.COLUMNS "+
				"WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'prices' AND COLUMN_NAME = 'amount'"), qt.Equals, "12345678.125|double")
		})
	}
}

// TestSchemaApplyRefusesADecimalUnderANarrowFloatE2E is the control: under
// FLOAT(20), a float of 24 bits, the server stores 12345678.125 as 12345678,
// so the apply refuses and the value stays.
func TestSchemaApplyRefusesADecimalUnderANarrowFloatE2E(t *testing.T) {
	for _, engine := range mysqlFamily {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, "CREATE TABLE prices (id INT PRIMARY KEY, amount DECIMAL(20,3))",
				"INSERT INTO prices VALUES (1, 12345678.125)")
			desired := "CREATE TABLE prices (id INT PRIMARY KEY, amount FLOAT(20));\n"

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, `column "amount" of table "prices" from decimal(20,3) to FLOAT(20), where 1 row holds`)
			c.Assert(read(c, target, "SELECT CAST(amount AS CHAR) FROM prices"), qt.Equals, "12345678.125")
		})
	}
}

// TestSchemaApplyWidensAFloatOfDigitsE2E converts two FLOAT(10,2) columns
// holding 12.5, one to DOUBLE and one to FLOAT(12,2). The server stores a
// FLOAT(10,2) as a 24-bit float already rounded to two digits, and each new
// type keeps every such value, so the apply runs and the values stay. Read as
// a type no condition reads, each change was refused.
func TestSchemaApplyWidensAFloatOfDigitsE2E(t *testing.T) {
	for _, engine := range mysqlFamily {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, "CREATE TABLE prices (id INT PRIMARY KEY, wide FLOAT(10,2), more FLOAT(10,2))",
				"INSERT INTO prices VALUES (1, 12.5, 12.5)")
			desired := "CREATE TABLE prices (id INT PRIMARY KEY, wide DOUBLE, more FLOAT(12,2));\n"

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(read(c, target, "SELECT CONCAT(wide, '|', more) FROM prices"), qt.Equals, "12.5|12.50")
		})
	}
}

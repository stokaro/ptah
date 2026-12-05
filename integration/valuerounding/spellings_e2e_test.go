//go:build integration

package valuerounding_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// spelledConversion is a statement that converts amount, a column that holds a
// value with digits past the new type, as an engine lets a statement spell the
// conversion and the type: a synonym, a quoted type name, an executable
// comment, a lock timeout before the operation.
type spelledConversion struct {
	name   string
	engine string
	// table creates prices, and digits inserts the row whose amount the
	// conversion would change. fits inserts a row every type keeps, so a plan
	// saved before digits is saved over a table that holds rows, as the plan's
	// fingerprint records.
	table, digits, fits string
	// desired is the schema the plan is made from: for a saved plan, one that
	// converts amount, so the plan has records to remove and a statement to
	// replace; for an edit, one that adds a column, so the edit has a statement
	// to follow.
	desired string
	// statement converts amount.
	statement string
	// amounts reads every amount back, and held is what it answers before
	// anything converts them.
	amounts, held string
	// refused is what the refusal says of the conversion: the two types and
	// the rows read, which a refusal of a conversion this build cannot read
	// does not say.
	refused string
}

// MySQL and MariaDB tables and reads that more than one conversion below uses.
const (
	decimalPrices       = "CREATE TABLE prices (id INT PRIMARY KEY, amount DECIMAL(8,3))"
	decimalPricesDigits = "INSERT INTO prices VALUES (1, 1234.567)"
	decimalPricesFits   = "INSERT INTO prices VALUES (4, 1.5)"
	mysqlPricesNote     = "CREATE TABLE prices (id INT PRIMARY KEY, amount DECIMAL(8,3), note TEXT);\n"
	mysqlPricesNarrow   = "CREATE TABLE prices (id INT PRIMARY KEY, amount DECIMAL(8,1));\n"
	mysqlPricesAmounts  = "SELECT GROUP_CONCAT(amount ORDER BY id) FROM prices"
	sqlServerNarrow     = "CREATE TABLE prices (id INT PRIMARY KEY, amount DECIMAL(8,1));\n"
	sqlServerAmounts    = "SELECT STRING_AGG(CAST(amount AS varchar(20)), ',') WITHIN GROUP (ORDER BY id) FROM prices"
)

// sqlServerBatch is a saved plan's statement that runs a conversion of amount
// on SQL Server, in a T-SQL batch whose first word is not the ALTER's.
func sqlServerBatch(name, statement string) spelledConversion {
	return spelledConversion{
		name: name, engine: "sqlserver", table: decimalPrices, digits: decimalPricesDigits, fits: decimalPricesFits,
		desired: sqlServerNarrow, statement: statement,
		amounts: sqlServerAmounts, held: "1234.567,1.500", refused: "to decimal(8,1), where 1 row holds",
	}
}

// TestSchemaApplyReadsATypeAsTheEngineSpellsItE2E saves a plan, replaces its
// statements and records with one statement that converts amount in a spelling
// the engine accepts, and applies it over a row with digits past the new type.
// The apply refuses, and the value reads back as it was. Read as written, DEC,
// "numeric" and BFloat16 named no type this build reads, the statement inside
// the executable comment was a comment, a T-SQL batch was read by its first
// word, and the server rounded the value.
func TestSchemaApplyReadsATypeAsTheEngineSpellsItE2E(t *testing.T) {
	conversions := []spelledConversion{
		{
			name: "a MySQL synonym of DECIMAL", engine: "mysql",
			table: decimalPrices, digits: decimalPricesDigits, fits: decimalPricesFits,
			desired: mysqlPricesNarrow, statement: "ALTER TABLE `prices` MODIFY COLUMN `amount` DEC(8,1) NULL;",
			amounts: mysqlPricesAmounts, held: "1234.567,1.500", refused: "from decimal(8,3) to decimal(8,1), where 1 row holds",
		},
		{
			name: "a MySQL executable comment", engine: "mysql",
			table: decimalPrices, digits: decimalPricesDigits, fits: decimalPricesFits,
			desired:   mysqlPricesNarrow,
			statement: "/*!80000 ALTER TABLE prices MODIFY COLUMN amount decimal(8,1) */;",
			amounts:   mysqlPricesAmounts, held: "1234.567,1.500", refused: "from decimal(8,3) to decimal(8,1), where 1 row holds",
		},
		{
			name: "a PostgreSQL type name in quotes", engine: "postgres",
			table: pricesTable, digits: pricesDigits, fits: pricesFits,
			desired:   pricesNarrow,
			statement: `ALTER TABLE prices ALTER COLUMN amount TYPE "numeric"(8,1);`,
			amounts:   pricesAmounts, held: "1234.567,1.500", refused: "from numeric(8,3) to numeric(8,1), where 1 row holds",
		},
		{
			name: "ClickHouse BFloat16", engine: "clickhouse",
			table:     "CREATE TABLE prices (id Int32, amount Float32) ENGINE = MergeTree ORDER BY id",
			digits:    "INSERT INTO prices VALUES (1, 1.2345)",
			fits:      "INSERT INTO prices VALUES (4, 1.5)",
			desired:   "CREATE TABLE prices (id Int32, amount Decimal(8, 1)) ENGINE = MergeTree ORDER BY id;\n",
			statement: "ALTER TABLE prices MODIFY COLUMN amount BFloat16;",
			amounts:   "SELECT arrayStringConcat(groupArray(toString(amount)), ',') FROM (SELECT amount FROM prices ORDER BY id)",
			held:      "1.2345,1.5", refused: "from Float32 to BFloat16, where 1 row holds",
		},
		sqlServerBatch("a SQL Server SET before the ALTER", "SET NOCOUNT ON\nALTER TABLE prices ALTER COLUMN amount decimal(8,1)"),
		sqlServerBatch("a SQL Server ADD before the ALTER",
			"ALTER TABLE prices ADD note int\nALTER TABLE prices ALTER COLUMN amount decimal(8,1)"),
		sqlServerBatch("a SQL Server ALTER an IF runs", "IF 1 = 1 ALTER TABLE prices ALTER COLUMN amount decimal(8,1)"),
	}
	for _, conversion := range conversions {
		t.Run(conversion.name, func(t *testing.T) {
			c := qt.New(t)
			target := engineNamed(c, conversion.engine).server.scratch(c, conversion.table, conversion.fits)
			plan := savedPlanWithStatements(c, target, conversion.desired, conversion.statement)
			run(c, target, conversion.digits)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--plan", plan, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, conversion.refused)
			c.Assert(read(c, target, conversion.amounts), qt.Equals, conversion.held)
		})
	}
}

// TestSchemaApplyReadsEditedSQLAsTheEngineSpellsItE2E applies a schema that
// adds a column, with an editor that appends a statement converting amount in a
// spelling the engine accepts, over a row with digits past the new type. The
// edited SQL is read again, refused, and the value reads back as it was. Read
// as written, a SQL Server type name in brackets named no type this build
// reads, MariaDB's NOWAIT hid the operation after it, and the server rounded
// the value.
func TestSchemaApplyReadsEditedSQLAsTheEngineSpellsItE2E(t *testing.T) {
	conversions := []spelledConversion{
		{
			name: "a SQL Server type name in brackets", engine: "sqlserver", table: decimalPrices, digits: decimalPricesDigits,
			desired:   "CREATE TABLE prices (id INT PRIMARY KEY, amount DECIMAL(8,3), note NVARCHAR(10));\n",
			statement: "ALTER TABLE [dbo].[prices] ALTER COLUMN [amount] [decimal](8, 1) NULL;",
			amounts:   sqlServerAmounts,
			held:      "1234.567", refused: "to decimal(8, 1), where 1 row holds",
		},
		{
			name: "a SQL Server ALTER in a TRY block", engine: "sqlserver", table: decimalPrices, digits: decimalPricesDigits,
			desired:   "CREATE TABLE prices (id INT PRIMARY KEY, amount DECIMAL(8,3), note NVARCHAR(10));\n",
			statement: "BEGIN TRY ALTER TABLE prices ALTER COLUMN amount decimal(8,1) END TRY BEGIN CATCH THROW; END CATCH;",
			amounts:   sqlServerAmounts, held: "1234.567", refused: "to decimal(8,1), where 1 row holds",
		},
		{
			name: "MariaDB WAIT with a fraction", engine: "mariadb", table: decimalPrices, digits: decimalPricesDigits,
			desired: mysqlPricesNote, statement: "ALTER TABLE prices WAIT 1.5 MODIFY amount DECIMAL(8,1);",
			amounts: mysqlPricesAmounts, held: "1234.567", refused: "from decimal(8,3) to DECIMAL(8,1), where 1 row holds",
		},
		{
			name: "MariaDB NOWAIT", engine: "mariadb", table: decimalPrices, digits: decimalPricesDigits,
			desired: mysqlPricesNote, statement: "ALTER TABLE prices NOWAIT MODIFY amount DECIMAL(8,1);",
			amounts: mysqlPricesAmounts, held: "1234.567", refused: "from decimal(8,3) to DECIMAL(8,1), where 1 row holds",
		},
	}
	for _, conversion := range conversions {
		t.Run(conversion.name, func(t *testing.T) {
			c := qt.New(t)
			target := engineNamed(c, conversion.engine).server.scratch(c, conversion.table, conversion.digits)
			dir := c.TempDir()
			appended := filepath.Join(dir, "appended.sql")
			c.Assert(os.WriteFile(appended, []byte(conversion.statement+"\n"), 0o600), qt.IsNil)
			editor := filepath.Join(dir, "append.sh")
			script := fmt.Sprintf("#!/bin/sh\ncat \"$1\" %q > \"$1.new\" && mv \"$1.new\" \"$1\"\n", appended)
			c.Assert(os.WriteFile(editor, []byte(script), 0o700), qt.IsNil) // #nosec G306 -- the editor must be executable
			options := clirun.Options{Dir: dir, Env: append(os.Environ(), "VISUAL="+editor, "PTAH_ALLOW_NONINTERACTIVE_EDIT=1")}

			refused := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file",
				schemaFile(c, conversion.desired), "--edit", "--auto-approve")

			c.Assert(refused.ExitCode, qt.Equals, 2, outcome(refused))
			c.Assert(refused.Stderr, qt.Contains, conversion.refused)
			c.Assert(read(c, target, conversion.amounts), qt.Equals, conversion.held)
		})
	}
}

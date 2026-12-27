package roundingscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/tableref"
	"ptah.run/internal/typechange"
)

// heldIn answers, for each "table.column" of columns whose names differ from
// the statement's only in letter case, the column as the key spells it, under
// the table's name as the statement wrote it, and nothing for any other.
func heldIn(columns map[string]string) roundingscan.HeldColumn {
	return func(table tableref.Ref, column string) []roundingscan.Held {
		name := table.Name
		if table.Qualified {
			name = table.Schema + "." + table.Name
		}
		var matches []roundingscan.Held
		for key, typ := range columns {
			heldTable, heldColumn, _ := strings.Cut(key, ".")
			if strings.EqualFold(heldTable, table.Name) && strings.EqualFold(heldColumn, column) {
				matches = append(matches, roundingscan.Held{Table: name, Column: heldColumn, Type: typ})
			}
		}
		return matches
	}
}

// TestFromStatements_HappyPath reads the conversions a plan's statements make
// as the dialect's parser reads them, whatever else the plan holds, and lists
// each one that would change a stored value.
func TestFromStatements_HappyPath(t *testing.T) {
	rows := []struct {
		name       string
		dialect    string
		statements []string
		held       map[string]string
		want       []roundingscan.Change
	}{
		{
			name:    "a lower scale among other statements",
			dialect: "postgres",
			statements: []string{
				"CREATE FUNCTION one() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;",
				`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,1);`,
			},
			held: map[string]string{"prices.amount": "numeric(8,3)"},
			want: []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "a PostgreSQL type quoted with its catalog name",
			dialect:    "postgres",
			statements: []string{`ALTER TABLE prices ALTER COLUMN amount TYPE "numeric"(8,1)`},
			held:       map[string]string{"prices.amount": "numeric(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:    "a column widened, then narrowed below what it held",
			dialect: "postgres",
			statements: []string{
				`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,3);`,
				`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,2);`,
			},
			held: map[string]string{"prices.amount": "numeric(8,1)"},
			want: []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,2)"}},
		},
		{
			name:       "a zone removed",
			dialect:    "postgres",
			statements: []string{`ALTER TABLE "events" ALTER COLUMN "at" TYPE timestamp(6);`},
			held:       map[string]string{"events.at": "timestamptz(6)"},
			want:       []roundingscan.Change{{Table: "events", Column: "at", HeldType: "timestamptz(6)", DeclaredType: "timestamp(6)", Temporal: true}},
		},
		{
			name:       "MySQL MODIFY COLUMN",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` decimal(8,1) NULL;"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "SQL Server ALTER COLUMN",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE [prices] ALTER COLUMN [amount] DECIMAL(8,1) NULL;"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "DECIMAL(8,1)"}},
		},
		{
			name:       "ClickHouse parentheses with one operation",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices (MODIFY COLUMN amount Decimal(8, 1))"},
			held:       map[string]string{"prices.amount": "Decimal(8, 3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"}},
		},
		{
			name:       "ClickHouse parentheses with an earlier addition",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices (ADD COLUMN b Int8), (MODIFY COLUMN amount Decimal(8, 1))"},
			held:       map[string]string{"prices.amount": "Decimal(8, 3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"}},
		},
		{
			name:       "a ClickHouse type with a TTL after it",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount Decimal(8, 1) TTL d + INTERVAL 1 DAY"},
			held:       map[string]string{"prices.amount": "Decimal(8, 3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"}},
		},
		{
			name:       "a MySQL type with a position after it",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` decimal(8,1) NULL FIRST"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "MySQL a time under a number",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE `prices` MODIFY COLUMN `at` double NULL"},
			held:       map[string]string{"prices.at": "datetime(6)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "at", HeldType: "datetime(6)", DeclaredType: "double", Temporal: true}},
		},
		{
			name:       "MySQL CHANGE COLUMN reads the values of the old column",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE `prices` CHANGE COLUMN `amount` `net` decimal(8,1) NOT NULL"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "MariaDB ALTER ONLINE TABLE",
			dialect:    "mariadb",
			statements: []string{"ALTER ONLINE TABLE `prices` MODIFY COLUMN `amount` decimal(8,1)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "names written without quotes in another case",
			dialect:    "postgres",
			statements: []string{"ALTER TABLE PRICES ALTER COLUMN AMOUNT TYPE numeric(8,1)"},
			held:       map[string]string{"prices.amount": "numeric(8,3)"},
			want:       []roundingscan.Change{{Table: "PRICES", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "a SQL Server name with its database",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE [shop].[dbo].[prices] ALTER COLUMN [amount] DECIMAL(8,1) NULL"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "dbo.prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "DECIMAL(8,1)"}},
		},
		{
			name:       "a conversion behind another statement in the same text",
			dialect:    "postgres",
			statements: []string{`SELECT 1; ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,1)`},
			held:       map[string]string{"prices.amount": "numeric(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:    "a conversion beside an operation the parser has no form for",
			dialect: "postgres",
			statements: []string{
				`ALTER TABLE "prices" ALTER COLUMN "id" DROP IDENTITY, ALTER COLUMN "amount" TYPE numeric(8,1)`,
			},
			held: map[string]string{"prices.amount": "numeric(8,3)", "prices.id": "bigint"},
			want: []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		}, {
			name:       "a column narrowed and widened back",
			dialect:    "postgres",
			statements: []string{`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,1)`, `ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,3)`},
			held:       map[string]string{"prices.amount": "numeric(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "a MySQL synonym of DECIMAL",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` DEC(8,1) NULL"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "MySQL FIXED",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount FIXED(8,1)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "MySQL MIDDLEINT",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount MIDDLEINT"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "mediumint"}},
		},
		{
			name:       "a MySQL synonym before UNSIGNED",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount INT4 UNSIGNED"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "int UNSIGNED"}},
		},
		{
			name:       "a MySQL executable comment, read whatever version it names",
			dialect:    "mysql",
			statements: []string{"/*!80000 ALTER TABLE prices MODIFY COLUMN amount decimal(8,1) */"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "a MariaDB executable comment",
			dialect:    "mariadb",
			statements: []string{"/*M!100500 ALTER TABLE prices MODIFY COLUMN amount decimal(8,1) */"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "MariaDB NOWAIT",
			dialect:    "mariadb",
			statements: []string{"ALTER TABLE prices NOWAIT MODIFY amount DECIMAL(8,1)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "DECIMAL(8,1)"}},
		},
		{
			name:       "MariaDB WAIT with a timeout",
			dialect:    "mariadb",
			statements: []string{"ALTER TABLE prices WAIT 5 MODIFY amount DECIMAL(8,1)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "DECIMAL(8,1)"}},
		},
		{
			name:       "MariaDB WAIT with a fraction",
			dialect:    "mariadb",
			statements: []string{"ALTER TABLE prices WAIT 1.5 MODIFY amount DECIMAL(8,1)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "DECIMAL(8,1)"}},
		},
		{
			name:       "MariaDB WAIT with a hexadecimal number",
			dialect:    "mariadb",
			statements: []string{"ALTER TABLE prices WAIT 0x5 MODIFY amount DECIMAL(8,1)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "DECIMAL(8,1)"}},
		},
		{
			name:       "MariaDB WAIT with an exponent",
			dialect:    "mariadb",
			statements: []string{"ALTER TABLE prices WAIT 1e1 MODIFY amount DECIMAL(8,1)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "DECIMAL(8,1)"}},
		},
		{
			name:       "MariaDB WAIT with a fraction without digits before the point",
			dialect:    "mariadb",
			statements: []string{"ALTER TABLE prices WAIT .5 MODIFY amount DECIMAL(8,1)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "DECIMAL(8,1)"}},
		},
		{
			name:       "a PostgreSQL synonym of numeric",
			dialect:    "postgres",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount TYPE dec(8,1)"},
			held:       map[string]string{"prices.amount": "numeric(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "a PostgreSQL type name in quotes",
			dialect:    "postgres",
			statements: []string{`ALTER TABLE prices ALTER COLUMN amount TYPE "numeric"(8,1)`},
			held:       map[string]string{"prices.amount": "numeric(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "a PostgreSQL array written with ARRAY",
			dialect:    "postgres",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,1) ARRAY"},
			held:       map[string]string{"prices.amount": "numeric(8,3)[]"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)[]", DeclaredType: "numeric(8,1)[]"}},
		},
		{
			name:       "a PostgreSQL array written with ARRAY and a size",
			dialect:    "postgres",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,1) ARRAY[3]"},
			held:       map[string]string{"prices.amount": "numeric(8,3)[]"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)[]", DeclaredType: "numeric(8,1)[]"}},
		},
		{
			name:       "a PostgreSQL array written with a size",
			dialect:    "postgres",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,1)[3]"},
			held:       map[string]string{"prices.amount": "numeric(8,3)[]"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)[]", DeclaredType: "numeric(8,1)[]"}},
		},
		{
			name:       "a SQL Server type name in brackets",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE [prices] ALTER COLUMN [amount] [decimal](8, 1) NULL"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8, 1)"}},
		},
		{
			name:       "a SQL Server synonym of decimal",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount dec(8,1)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "a SQL Server float in brackets",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount [float]"},
			held:       map[string]string{"prices.amount": "decimal(18,9)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(18,9)", DeclaredType: "float"}},
		},
		{
			name:       "a SQL Server datetime2 in brackets",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount [datetime2](0)"},
			held:       map[string]string{"prices.amount": "datetime2(7)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "datetime2(7)", DeclaredType: "datetime2(0)", Temporal: true}},
		},
		{
			name:       "SQL Server index options after the type",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount decimal(8,1) WITH (ONLINE = ON)"},
			held:       map[string]string{"prices.amount": "decimal(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		},
		{
			name:       "a SQL Server SET before the ALTER",
			dialect:    "sqlserver",
			statements: []string{"SET NOCOUNT ON\nALTER TABLE prices ALTER COLUMN amount decimal(10,1)"},
			held:       map[string]string{"prices.amount": "decimal(10,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}},
		},
		{
			name:       "a SQL Server ADD before the ALTER",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE prices ADD note int\nALTER TABLE prices ALTER COLUMN amount decimal(10,1)"},
			held:       map[string]string{"prices.amount": "decimal(10,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}},
		},
		{
			name:       "a SQL Server ALTER an IF runs",
			dialect:    "sqlserver",
			statements: []string{"IF 1 = 1 ALTER TABLE prices ALTER COLUMN amount decimal(10,1)"},
			held:       map[string]string{"prices.amount": "decimal(10,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}},
		},
		{
			name:       "a SQL Server ALTER an ELSE runs",
			dialect:    "sqlserver",
			statements: []string{"IF 1 = 0 PRINT 'no' ELSE ALTER TABLE prices ALTER COLUMN amount decimal(10,1)"},
			held:       map[string]string{"prices.amount": "decimal(10,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}},
		},
		{
			name:       "a SQL Server ALTER a WHILE runs",
			dialect:    "sqlserver",
			statements: []string{"WHILE 1 = 0 ALTER TABLE prices ALTER COLUMN amount decimal(10,1)"},
			held:       map[string]string{"prices.amount": "decimal(10,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}},
		},
		{
			name:       "a SQL Server ALTER in a TRY block",
			dialect:    "sqlserver",
			statements: []string{"BEGIN TRY ALTER TABLE prices ALTER COLUMN amount decimal(10,1) END TRY BEGIN CATCH THROW; END CATCH"},
			held:       map[string]string{"prices.amount": "decimal(10,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}},
		},
		{
			name:       "a SQL Server PRINT before the ALTER",
			dialect:    "sqlserver",
			statements: []string{"PRINT 'x' ALTER TABLE prices ALTER COLUMN amount decimal(10,1)"},
			held:       map[string]string{"prices.amount": "decimal(10,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}},
		},
		{
			name:       "a SQL Server ALTER an EXEC of a literal runs",
			dialect:    "sqlserver",
			statements: []string{"EXEC('ALTER TABLE prices ALTER COLUMN amount decimal(10,1)')"},
			held:       map[string]string{"prices.amount": "decimal(10,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}},
		},
		{
			name:       "ClickHouse BFloat16",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount BFloat16"},
			held:       map[string]string{"prices.amount": "Float32"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "Float32", DeclaredType: "BFloat16"}},
		},
		{
			name:       "a ClickHouse alias of Decimal",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount DEC(8, 1)"},
			held:       map[string]string{"prices.amount": "Decimal(8, 3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"}},
		},
		{
			name:       "a ClickHouse alias of two words",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount DOUBLE PRECISION"},
			held:       map[string]string{"prices.amount": "Decimal(18, 9)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "Decimal(18, 9)", DeclaredType: "Float64"}},
		},
		{
			name:       "a ClickHouse tuple element named like an alias",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount Tuple(text DEC(8, 1))"},
			held:       map[string]string{"prices.amount": "Tuple(text Decimal(8, 3))"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "Tuple(text Decimal(8, 3))", DeclaredType: "Tuple(text Decimal(8, 1))"}},
		},
		{
			name:       "the values of a ClickHouse map",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount Map(String, Decimal(8, 1))"},
			held:       map[string]string{"prices.amount": "Map(String, Decimal(8, 3))"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "Map(String, Decimal(8, 3))", DeclaredType: "Map(String, Decimal(8, 1))"}},
		},
		{
			name:       "a ClickHouse variant, which the scan refuses",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount Variant(Decimal(8, 1), String)"},
			held:       map[string]string{"prices.amount": "Variant(Decimal(8, 3), String)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "Variant(Decimal(8, 3), String)", DeclaredType: "Variant(Decimal(8, 1), String)"}},
		},
		{
			name:       "a table created only if missing, which the database holds",
			dialect:    "postgres",
			statements: []string{"CREATE TABLE IF NOT EXISTS prices (id int, amount numeric(8,3))", "ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,1)"},
			held:       map[string]string{"prices.amount": "numeric(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "a column added only if missing, which the table holds",
			dialect:    "postgres",
			statements: []string{"ALTER TABLE prices ADD COLUMN IF NOT EXISTS amount numeric(8,3), ALTER COLUMN amount TYPE numeric(8,1)"},
			held:       map[string]string{"prices.amount": "numeric(8,3)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "a MySQL decimal under BOOLEAN, which the server stores as tinyint",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` BOOLEAN NULL"},
			held:       map[string]string{"prices.amount": "decimal(8,2)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,2)", DeclaredType: "tinyint"}},
		},
		{
			name:       "a MySQL decimal under TINYINT(1)",
			dialect:    "mysql",
			statements: []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` TINYINT(1) NULL"},
			held:       map[string]string{"prices.amount": "decimal(8,2)"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "decimal(8,2)", DeclaredType: "TINYINT(1)"}},
		},
		{
			name:       "a SQL Server integer under bit",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE [prices] ALTER COLUMN [amount] bit NULL"},
			held:       map[string]string{"prices.amount": "int"},
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "int", DeclaredType: "bit"}},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			changes, err := roundingscan.FromStatements(row.dialect, row.statements, heldIn(row.held), typechange.Domains{})

			c.Assert(err, qt.IsNil)
			c.Assert(changes, qt.DeepEquals, row.want)
		})
	}
}

// TestFromStatements_NoChange lists no conversion where no stored value would
// change: a wider type, a column the database does not hold yet, a statement
// that changes no type, an engine that refuses the conversion itself, and text
// under a type of the user's, which holds no number Ptah reads.
func TestFromStatements_NoChange(t *testing.T) {
	rows := []struct {
		name       string
		dialect    string
		statements []string
		held       map[string]string
	}{
		{"a wider scale", "postgres", []string{`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE numeric(8,3);`}, map[string]string{"prices.amount": "numeric(8,1)"}},
		{"a column the plan adds", "postgres", []string{
			`ALTER TABLE "prices" ADD COLUMN "net" numeric(8,3);`,
			`ALTER TABLE "prices" ALTER COLUMN "net" TYPE numeric(8,1);`,
		}, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"an ALTER TABLE the parser does not read, with no word that changes a type", "postgres", []string{
			`ALTER TABLE "prices" ENABLE ROW LEVEL SECURITY;`,
		}, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"only a default", "postgres", []string{`ALTER TABLE "prices" ALTER COLUMN "amount" SET DEFAULT 1;`}, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"an engine that refuses the conversion itself", "oracle", []string{`ALTER TABLE "PRICES" MODIFY ("AMOUNT" NUMBER(8,1));`}, map[string]string{"PRICES.AMOUNT": "NUMBER(8,3)"}},
		{"no statements", "postgres", nil, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"text under a PostgreSQL type of the user's named like Oracle's number, read as no type at all", "postgres",
			[]string{`ALTER TABLE "prices" ALTER COLUMN "amount" TYPE number;`}, map[string]string{"prices.amount": "text"}},
		{"a table the plan creates", "postgres", []string{
			`CREATE TABLE "drafts" ("amount" numeric(8,3));`,
			`ALTER TABLE "drafts" ALTER COLUMN "amount" TYPE numeric(8,1);`,
		}, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"a ClickHouse TTL", "clickhouse", []string{"ALTER TABLE prices MODIFY TTL d + INTERVAL 1 DAY"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse setting", "clickhouse", []string{"ALTER TABLE prices MODIFY SETTING index_granularity = 8192"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse sorting key", "clickhouse", []string{"ALTER TABLE prices MODIFY ORDER BY amount"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse sampling key", "clickhouse", []string{"ALTER TABLE prices MODIFY SAMPLE BY amount"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse table comment", "clickhouse", []string{"ALTER TABLE prices MODIFY COMMENT 'x'"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse codec removed", "clickhouse", []string{"ALTER TABLE prices MODIFY COLUMN amount REMOVE CODEC"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse column TTL removed", "clickhouse", []string{"ALTER TABLE prices MODIFY COLUMN amount REMOVE TTL"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse TTL on an unchanged type", "clickhouse", []string{"ALTER TABLE prices MODIFY COLUMN amount Decimal(8, 3) TTL d + INTERVAL 1 DAY"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse codec set", "clickhouse", []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` CODEC(ZSTD(1));"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse column added with a new sorting key", "clickhouse", []string{
			"ALTER TABLE `prices` ADD COLUMN `region` String, MODIFY ORDER BY (`id`, `region`);",
		}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a MySQL character set and collation on an unchanged type", "mysql", []string{
			"ALTER TABLE `notes` MODIFY COLUMN `body` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL;",
		}, map[string]string{"notes.body": "varchar(20)"}},
		{"an identity dropped", "postgres", []string{`ALTER TABLE "prices" ALTER COLUMN "id" DROP IDENTITY`}, map[string]string{"prices.id": "bigint"}},
		{"a generation expression set", "postgres", []string{`ALTER TABLE "prices" ALTER COLUMN "net" SET EXPRESSION AS (amount * 2)`}, map[string]string{"prices.net": "numeric(8,3)"}},
		{"an identity made ALWAYS", "postgres", []string{`ALTER TABLE "prices" ALTER COLUMN "id" SET GENERATED ALWAYS`}, map[string]string{"prices.id": "bigint"}},
		{"a MySQL character set on an unchanged type", "mysql", []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` decimal(8,3) NULL COMMENT 'x' FIRST"}, map[string]string{"prices.amount": "decimal(8,3)"}},
		{"a ClickHouse column moved after another", "clickhouse", []string{"ALTER TABLE prices MODIFY COLUMN amount AFTER id"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a ClickHouse column moved first", "clickhouse", []string{"ALTER TABLE prices MODIFY COLUMN amount FIRST"}, map[string]string{"prices.amount": "Decimal(8, 3)"}},
		{"a MariaDB executable comment, which MySQL skips", "mysql", []string{"/*M!100500 ALTER TABLE prices MODIFY COLUMN amount decimal(8,1) */"}, map[string]string{"prices.amount": "decimal(8,3)"}},
		{"a table created only if missing, which the database does not hold", "postgres", []string{
			"CREATE TABLE IF NOT EXISTS drafts (amount numeric(8,3))",
			"ALTER TABLE drafts ALTER COLUMN amount TYPE numeric(8,1)",
		}, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"a table created, then created again only if missing", "postgres", []string{
			"CREATE TABLE prices (amount numeric(8,3))",
			"CREATE TABLE IF NOT EXISTS prices (amount numeric(8,3))",
			"ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,1)",
		}, map[string]string{"prices.amount": "numeric(8,3)"}},
		{"a type that holds no digits under another", "postgres", []string{"ALTER TABLE prices ALTER COLUMN note TYPE jsonb USING to_jsonb(note)"}, map[string]string{"prices.note": "varchar(10)"}},
		{"a ClickHouse variant extended", "clickhouse", []string{"ALTER TABLE prices MODIFY COLUMN amount Variant(Decimal(8, 3), String, Int64)"}, map[string]string{"prices.amount": "Variant(Decimal(8, 3), String)"}},
		{"a ClickHouse map of an integer widened", "clickhouse", []string{"ALTER TABLE prices MODIFY COLUMN amount Map(String, Int64)"}, map[string]string{"prices.amount": "Map(String, Int32)"}},
		{"a ClickHouse tuple of text under one of LowCardinality text", "clickhouse", []string{"ALTER TABLE prices MODIFY COLUMN amount Tuple(LowCardinality(String))"}, map[string]string{"prices.amount": "Tuple(String)"}},
		{"a MySQL BOOLEAN under text", "mysql", []string{"ALTER TABLE `prices` MODIFY COLUMN `flag` varchar(10) NULL"}, map[string]string{"prices.flag": "tinyint(1)"}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			changes, err := roundingscan.FromStatements(row.dialect, row.statements, heldIn(row.held), typechange.Domains{})

			c.Assert(err, qt.IsNil)
			c.Assert(changes, qt.HasLen, 0)
		})
	}
}

// TestFromStatements_FailurePath refuses a plan whose conversions cannot be
// read, and one that converts a column whose values cannot be found: what it
// converts, or which values the conversion changes, cannot be told.
func TestFromStatements_FailurePath(t *testing.T) {
	rows := []struct {
		name       string
		dialect    string
		statements []string
		wantErr    string
	}{
		{
			name:       "an unreadable operation",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices (MODIFY COLUMN amount Decimal(8, 1)) EXTRA"},
			wantErr:    `statement 1 of the plan alters a table in a form this build cannot read, .*an ALTER TABLE operation must start with a keyword`,
		},
		{
			name:       "a type followed by words that can continue it",
			dialect:    "clickhouse",
			statements: []string{"ALTER TABLE prices MODIFY COLUMN amount Decimal(8, 1) DEFAULT 0", "ALTER TABLE prices MODIFY COLUMN amount Decimal(8, 1) WITH ZONE"},
			wantErr:    `statement 2 of the plan alters a table in a form this build cannot read, so it cannot tell whether a column type change rounds stored values: it changes the type of column amount in a form this build cannot read: .*`,
		},
		{
			name:       "a column the database does not hold",
			dialect:    "postgres",
			statements: []string{`ALTER TABLE "prices" ALTER COLUMN "amounts" TYPE numeric(8,1)`},
			wantErr:    `statement 1 of the plan converts column "amounts" of table "prices", which the database does not hold under that name and no earlier statement creates, so Ptah cannot read the values it would convert`,
		},
		{
			name:    "a column an earlier statement renames",
			dialect: "postgres",
			statements: []string{
				`ALTER TABLE "prices" RENAME COLUMN "amount" TO "net"`,
				`ALTER TABLE "prices" ALTER COLUMN "net" TYPE numeric(8,1)`,
			},
			wantErr: `statement 2 of the plan converts column "net" of table "prices", which the database does not hold under that name .*`,
		},
		{
			name:       "a table name of four parts",
			dialect:    "postgres",
			statements: []string{`ALTER TABLE a.b.c.prices ALTER COLUMN amount TYPE numeric(8,1)`},
			wantErr:    `statement 1 of the plan alters the table a.b.c.prices, a name this build cannot place in a schema, .*`,
		},
		{
			name:       "a SQL Server batch whose statements cannot be told apart",
			dialect:    "sqlserver",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount decimal(10,1) END"},
			wantErr:    `statement 1 of the plan cannot be read, so the column types it converts cannot be told: cannot find the T-SQL statement boundaries: an END that closes no BEGIN at offset .*`,
		},
		{
			name:       "an ALTER TABLE whose table cannot be read",
			dialect:    "postgres",
			statements: []string{`ALTER TABLE`},
			wantErr:    `statement 1 of the plan alters a table in a form this build cannot read, .*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			changes, err := roundingscan.FromStatements(row.dialect, row.statements, heldIn(map[string]string{"prices.amount": "numeric(8,3)"}), typechange.Domains{})

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(changes, qt.IsNil)
		})
	}
}

// TestFromStatements_ListsAConversionItCannotReadAsUnread lists a conversion
// from or to a type this build reads no values of, where either type holds
// digits, and text the server parses into a number or a time, as unread: no
// comparison says whether a value survives, so the scan and the check count
// every non-NULL value.
func TestFromStatements_ListsAConversionItCannotReadAsUnread(t *testing.T) {
	rows := []struct {
		name                   string
		dialect                string
		statement              string
		held                   string
		wantHeld, wantDeclared string
	}{
		{"a decimal under a boolean", "postgres", "ALTER TABLE prices ALTER COLUMN amount TYPE boolean USING amount <> 0", "numeric(8,3)",
			"numeric(8,3)", "boolean"},
		{"a domain under a decimal", "postgres", "ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,1)", "price", "price", "numeric(8,1)"},
		{"a PostgreSQL domain named like Oracle's number", "postgres", "ALTER TABLE prices ALTER COLUMN amount TYPE number", "numeric(8,3)",
			"numeric(8,3)", "number"},
		{"a PostgreSQL domain named like MySQL's datetime", "postgres", "ALTER TABLE prices ALTER COLUMN amount TYPE datetime",
			"timestamp(6) without time zone", "timestamp(6) without time zone", "datetime"},
		{"a PostgreSQL domain quoted as float", "postgres", `ALTER TABLE prices ALTER COLUMN amount TYPE "float"`, "numeric(8,3)",
			"numeric(8,3)", `"float"`},
		{"a PostgreSQL column of a domain named number", "postgres", "ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,1)", "number",
			"number", "numeric(8,1)"},
		{"a ClickHouse decimal under Dynamic", "clickhouse", "ALTER TABLE prices MODIFY COLUMN amount Dynamic", "Decimal(8, 3)",
			"Decimal(8, 3)", "Dynamic"},
		{"a SQL Server type this build does not know", "sqlserver", "ALTER TABLE prices ALTER COLUMN amount sql_variant", "decimal(8,3)",
			"decimal(8,3)", "sql_variant"},
		{"MySQL text under a float", "mysql", "ALTER TABLE prices MODIFY COLUMN amount float NULL", "varchar(40)", "varchar(40)", "float"},
		{"PostgreSQL text under a timestamp", "postgres", "ALTER TABLE prices ALTER COLUMN amount TYPE timestamp(0) USING amount::timestamp(0)",
			"text", "text", "timestamp(0)"},
		{"MySQL text under BOOLEAN, which the server stores as tinyint", "mysql", "ALTER TABLE prices MODIFY COLUMN amount BOOLEAN NULL",
			"varchar(10)", "varchar(10)", "tinyint"},
		{"MariaDB text under BOOL, which the server stores as tinyint", "mariadb", "ALTER TABLE prices MODIFY COLUMN amount BOOL",
			"varchar(10)", "varchar(10)", "tinyint"},
		{"MySQL text under YEAR", "mysql", "ALTER TABLE prices MODIFY COLUMN amount YEAR NULL", "varchar(10)", "varchar(10)", "YEAR"},
		{"SQL Server text under bit", "sqlserver", "ALTER TABLE prices ALTER COLUMN amount bit NULL", "varchar(10)", "varchar(10)", "bit"},
		{"SQL Server national text under bit", "sqlserver", "ALTER TABLE prices ALTER COLUMN amount bit", "nvarchar(10)", "nvarchar(10)", "bit"},
		{"ClickHouse text in a map under a number", "clickhouse", "ALTER TABLE prices MODIFY COLUMN amount Map(String, Float32)",
			"Map(String, String)", "Map(String, String)", "Map(String, Float32)"},
		{"ClickHouse text in a tuple under a number", "clickhouse", "ALTER TABLE prices MODIFY COLUMN amount Tuple(Float32)",
			"Tuple(String)", "Tuple(String)", "Tuple(Float32)"},
		{"ClickHouse text in an array under a number", "clickhouse", "ALTER TABLE prices MODIFY COLUMN amount Array(Float32)",
			"Array(String)", "Array(String)", "Array(Float32)"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			changes, err := roundingscan.FromStatements(row.dialect, []string{row.statement},
				heldIn(map[string]string{"prices.amount": row.held}), typechange.Domains{})

			c.Assert(err, qt.IsNil)
			c.Assert(changes, qt.DeepEquals, []roundingscan.Change{
				{Table: "prices", Column: "amount", HeldType: row.wantHeld, DeclaredType: row.wantDeclared, Unread: true},
			})
		})
	}
}

// heldDomains is a database that holds the domain public.mydec over
// numeric(8,1), the domain public.wide over numeric(8,3), and a domain named
// twin in two schemas off the search path, which names public alone.
var heldDomains = typechange.HeldDomains([]schemaext.DefinedType{
	domainType("public", "mydec", "numeric(8,1)"),
	domainType("public", "wide", "numeric(8,3)"),
	domainType("a", "twin", "numeric(8,1)"),
	domainType("b", "twin", "numeric(8,1)"),
}, typechange.Session{DefaultSchema: "public", SearchPath: []string{"public"}, Read: []string{"public", "a", "b"}})

// billingDomains is a read of the schema billing alone, which holds the domain
// billing.amt over numeric(12,3), on a session whose search path is public: a
// name written without a schema is looked up in public, which was not read.
var billingDomains = typechange.HeldDomains([]schemaext.DefinedType{domainType("billing", "amt", "numeric(12,3)")},
	typechange.Session{DefaultSchema: "public", SearchPath: []string{"public"}, Read: []string{"billing"}})

// domainType is the domain schema.name over base, as a read defines it.
func domainType(schema, name, base string) schemaext.DefinedType {
	return schemaext.DefinedType{
		ID: objectidentity.ID{
			Kind: objectidentity.KindDomain, Schema: objectidentity.Part{Source: schema}, Name: objectidentity.Part{Source: name},
		},
		References: []string{base},
	}
}

// TestFromStatementsDomains_HappyPath reads a conversion from or to a domain as
// a conversion of its base type: the base type the database holds, or the one a
// CREATE DOMAIN earlier in the plan declares, which takes the place of the
// database's. A domain that resolves to a type that keeps every value lists
// nothing.
func TestFromStatementsDomains_HappyPath(t *testing.T) {
	rows := []struct {
		name       string
		statements []string
		held       string
		want       []roundingscan.Change
	}{
		{
			name:       "into a domain the database holds",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount TYPE mydec"},
			held:       "numeric(8,3)",
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "into a domain named with its schema",
			statements: []string{`ALTER TABLE prices ALTER COLUMN amount TYPE "public"."MYDEC"`},
			held:       "numeric(8,3)",
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "out of a domain the column holds",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,1)"},
			held:       "public.wide",
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "into a domain the plan creates",
			statements: []string{"CREATE DOMAIN narrow AS dec(8,1) NOT NULL CHECK (VALUE > 0)", "ALTER TABLE prices ALTER COLUMN amount TYPE narrow"},
			held:       "numeric(8,3)",
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
		{
			name:       "into a domain the plan creates over one the database holds",
			statements: []string{"CREATE DOMAIN public.stacked mydec", "ALTER TABLE prices ALTER COLUMN amount TYPE stacked[]"},
			held:       "numeric(8,3)[]",
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)[]", DeclaredType: "numeric(8,1)[]"}},
		},
		{
			name:       "into a domain the plan creates again over a wider type",
			statements: []string{"DROP DOMAIN mydec", "CREATE DOMAIN mydec AS numeric(8,3)", "ALTER TABLE prices ALTER COLUMN amount TYPE mydec"},
			held:       "numeric(8,3)",
		},
		{
			name:       "into a built-in named through pg_catalog",
			statements: []string{"ALTER TABLE prices ALTER COLUMN amount TYPE pg_catalog.numeric(8,1)"},
			held:       "numeric(8,3)",
			want:       []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			changes, err := roundingscan.FromStatements("postgres", row.statements,
				heldIn(map[string]string{"prices.amount": row.held}), heldDomains)

			c.Assert(err, qt.IsNil)
			c.Assert(changes, qt.DeepEquals, row.want)
		})
	}
}

// TestFromStatementsDomains_ListsAnUnresolvedDomainAsUnread lists as unread a
// conversion into a domain whose base type cannot be known, whose check counts
// every non-NULL value: one neither the database nor the plan
// declares, one named without its schema whose schemas are off the search
// path, and one named without its schema where the first schema of the search
// path was not read, which may hold a type of that name the server finds.
func TestFromStatementsDomains_ListsAnUnresolvedDomainAsUnread(t *testing.T) {
	rows := []struct {
		name, statement string
		domains         typechange.Domains
		wantTable       string
		wantDeclared    string
	}{
		{"a domain nobody declares", "ALTER TABLE prices ALTER COLUMN amount TYPE price", heldDomains, "prices", "price"},
		{"a domain two schemas off the path hold", "ALTER TABLE prices ALTER COLUMN amount TYPE twin", heldDomains, "prices", "twin"},
		{"a domain the search path may find in a schema not read", "ALTER TABLE billing.prices ALTER COLUMN amount TYPE amt",
			billingDomains, "billing.prices", "amt"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			changes, err := roundingscan.FromStatements("postgres", []string{row.statement},
				heldIn(map[string]string{"prices.amount": "numeric(8,3)"}), row.domains)

			c.Assert(err, qt.IsNil)
			c.Assert(changes, qt.DeepEquals, []roundingscan.Change{
				{Table: row.wantTable, Column: "amount", HeldType: "numeric(8,3)", DeclaredType: row.wantDeclared, Unread: true},
			})
		})
	}
}

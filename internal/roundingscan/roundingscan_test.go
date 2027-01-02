package roundingscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/planrefusal"
	"ptah.run/internal/roundingscan"
)

// quotedColumn is the column c as each engine's scan quotes it.
var quotedColumn = map[string]string{
	"postgres": `"c"`, "cockroachdb": `"c"`, "yugabytedb": `"c"`, "mysql": "`c`", "mariadb": "`c`",
	"sqlserver": "[c]", "clickhouse": "`c`", "oracle": `"c"`, "sqlite": `"c"`,
}

// TestCondition_HappyPath renders the condition each engine's descriptor states: the
// server's own CAST to the declared type, spelled as that CAST takes it. PostgreSQL
// compares a decimal as an unlimited numeric and temporal precision in the declared
// type's domain. A removed zone instead counts every non-NULL value. SQL Server
// compares precision at seven digits, and ClickHouse lets the CAST read a NULL.
func TestCondition_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  roundingscan.Change
		want    string
	}{
		{"PostgreSQL a scale", "postgres",
			roundingscan.Change{HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
			`CAST("c" AS numeric) IS DISTINCT FROM CAST("c" AS numeric(8,1))`},
		{"PostgreSQL a negative scale", "postgres",
			roundingscan.Change{HeldType: "numeric(5,2)", DeclaredType: "numeric(5,-2)"},
			`CAST("c" AS numeric) IS DISTINCT FROM CAST("c" AS numeric(5,-2))`},
		{"PostgreSQL money", "postgres",
			roundingscan.Change{HeldType: "money", DeclaredType: "numeric(12,1)"},
			`CAST("c" AS numeric) IS DISTINCT FROM CAST("c" AS numeric(12,1))`},
		{"PostgreSQL an interval's fields", "postgres",
			roundingscan.Change{HeldType: "interval", DeclaredType: "interval hour", Temporal: true},
			`CAST("c" AS interval) IS DISTINCT FROM CAST("c" AS interval hour)`},
		{"PostgreSQL an interval's precision after its fields", "postgres",
			roundingscan.Change{HeldType: "interval day to second(6)", DeclaredType: "interval day to second(0)", Temporal: true},
			`CAST("c" AS interval) IS DISTINCT FROM CAST("c" AS interval day to second(0))`},
		{"PostgreSQL a time zone dropped", "postgres",
			roundingscan.Change{HeldType: "timestamptz", DeclaredType: "timestamp(0)", Temporal: true},
			`"c" IS NOT NULL`},
		{"PostgreSQL a precision before the time zone", "postgres",
			roundingscan.Change{HeldType: "timestamp(6) with time zone", DeclaredType: "timestamp(3) with time zone", Temporal: true},
			`CAST("c" AS timestamp with time zone) IS DISTINCT FROM CAST("c" AS timestamp(3) with time zone)`},
		{"PostgreSQL a serial", "postgres",
			roundingscan.Change{HeldType: "numeric(8,3)", DeclaredType: "bigserial"},
			`CAST("c" AS numeric) IS DISTINCT FROM CAST("c" AS bigint)`},
		{"CockroachDB whole seconds", "cockroachdb",
			roundingscan.Change{HeldType: "TIMESTAMP(6)", DeclaredType: "timestamp(0)", Temporal: true},
			`CAST("c" AS timestamp) IS DISTINCT FROM CAST("c" AS timestamp(0))`},
		{"CockroachDB a time zone dropped", "cockroachdb",
			roundingscan.Change{HeldType: "timetz", DeclaredType: "TIME(0)", Temporal: true},
			`"c" IS NOT NULL`},
		{"YugabyteDB an integer", "yugabytedb",
			roundingscan.Change{HeldType: "numeric(8,3)", DeclaredType: "integer"},
			`CAST("c" AS numeric) IS DISTINCT FROM CAST("c" AS integer)`},
		{"MySQL a scale", "mysql",
			roundingscan.Change{HeldType: "decimal(8,3)", DeclaredType: "NUMERIC(8,1)"},
			"`c` <> CAST(`c` AS DECIMAL(8,1))"},
		{"MySQL an integer with its display width", "mysql",
			roundingscan.Change{HeldType: "decimal(8,3)", DeclaredType: "INT(11)"},
			"`c` <> CAST(`c` AS SIGNED)"},
		{"MySQL an unsigned integer", "mysql",
			roundingscan.Change{HeldType: "decimal(8,3)", DeclaredType: "bigint unsigned"},
			"`c` <> CAST(`c` AS UNSIGNED)"},
		{"MySQL a timestamp", "mysql",
			roundingscan.Change{HeldType: "timestamp(6)", DeclaredType: "TIMESTAMP(3)", Temporal: true},
			"`c` <> CAST(`c` AS DATETIME(3))"},
		{"MariaDB a bare time", "mariadb",
			roundingscan.Change{HeldType: "time(6)", DeclaredType: "time", Temporal: true},
			"`c` <> CAST(`c` AS TIME)"},
		{"SQL Server a scale", "sqlserver",
			roundingscan.Change{HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"},
			"[c] <> CAST([c] AS decimal(8,1))"},
		{"SQL Server datetime", "sqlserver",
			roundingscan.Change{HeldType: "datetime2(3)", DeclaredType: "datetime", Temporal: true},
			"CAST([c] AS datetime2(7)) <> CAST(CAST([c] AS datetime) AS datetime2(7))"},
		{"SQL Server smalldatetime", "sqlserver",
			roundingscan.Change{HeldType: "DATETIME2(0)", DeclaredType: "SMALLDATETIME", Temporal: true},
			"CAST([c] AS datetime2(7)) <> CAST(CAST([c] AS SMALLDATETIME) AS datetime2(7))"},
		{"SQL Server an offset dropped", "sqlserver",
			roundingscan.Change{HeldType: "DATETIMEOFFSET", DeclaredType: "DATETIME2(0)", Temporal: true},
			"[c] IS NOT NULL"},
		{"SQL Server a date dropped", "sqlserver",
			roundingscan.Change{HeldType: "datetime2(7)", DeclaredType: "time(7)", Temporal: true},
			"[c] IS NOT NULL"},
		{"PostgreSQL a date dropped", "postgres",
			roundingscan.Change{HeldType: "timestamp(6) without time zone", DeclaredType: "time(6)", Temporal: true},
			`"c" IS NOT NULL`},
		{"PostgreSQL an array whose dates go", "postgres",
			roundingscan.Change{HeldType: "timestamp(6) without time zone[]", DeclaredType: "time(6)[]", Temporal: true},
			`cardinality(array_remove("c", NULL)) > 0`},
		{"MySQL a date dropped", "mysql",
			roundingscan.Change{HeldType: "date", DeclaredType: "TIME", Temporal: true},
			"`c` IS NOT NULL"},
		{"ClickHouse a date dropped", "clickhouse",
			roundingscan.Change{HeldType: "DateTime64(3)", DeclaredType: "Time64(3)", Temporal: true},
			"`c` IS NOT NULL"},
		{"SQL Server an offset kept", "sqlserver",
			roundingscan.Change{HeldType: "DATETIMEOFFSET", DeclaredType: "DATETIMEOFFSET(3)", Temporal: true},
			"CAST([c] AS datetimeoffset(7)) <> CAST(CAST([c] AS DATETIMEOFFSET(3)) AS datetimeoffset(7))"},
		{"SQL Server a time", "sqlserver",
			roundingscan.Change{HeldType: "time", DeclaredType: "time(0)", Temporal: true},
			"CAST([c] AS time(7)) <> CAST(CAST([c] AS time(0)) AS time(7))"},
		{"ClickHouse a decimal", "clickhouse",
			roundingscan.Change{HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"},
			"`c` != CAST(assumeNotNull(`c`) AS Decimal(8, 1))"},
		{"ClickHouse milliseconds in a time zone", "clickhouse",
			roundingscan.Change{HeldType: "DateTime64(6, 'UTC')", DeclaredType: "DateTime64(3, 'Asia/Kolkata')", Temporal: true},
			"`c` != CAST(assumeNotNull(`c`) AS DateTime64(3, 'Asia/Kolkata'))"},
		{"ClickHouse milliseconds of a Nullable column", "clickhouse",
			roundingscan.Change{HeldType: "Nullable(DateTime64(6))", DeclaredType: "Nullable(DateTime64(3))", Temporal: true},
			"`c` != CAST(assumeNotNull(`c`) AS Nullable(DateTime64(3)))"},
	}
	tests = append(tests, roundTrips...)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := roundingscan.Condition(test.dialect, quotedColumn[test.dialect], test.change)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// roundTrips are the changes whose loss shows when the converted value is read back
// in the type the column holds: a number under a floating-point type, a float under
// a decimal or an integer, a timestamp under a date, and on the PostgreSQL family
// an array, element by element. Each
// engine reads the value back in its own domain: PostgreSQL in the held type with
// no size, MySQL and SQL Server an integer as a decimal wide enough for the float,
// ClickHouse in the held type with its arguments. An array that removes a zone
// counts the rows holding an element that is not NULL.
var roundTrips = []struct {
	name    string
	dialect string
	change  roundingscan.Change
	want    string
}{
	{"PostgreSQL a decimal under double precision", "postgres",
		roundingscan.Change{HeldType: "numeric(20,9)", DeclaredType: "double precision"},
		`CAST("c" AS numeric) IS DISTINCT FROM CAST(CAST("c" AS double precision) AS numeric)`},
	{"PostgreSQL bigint under double precision", "postgres",
		roundingscan.Change{HeldType: "bigint", DeclaredType: "double precision"},
		`CAST("c" AS bigint) IS DISTINCT FROM CAST(CAST("c" AS double precision) AS bigint)`},
	{"PostgreSQL a timestamp under a date", "postgres",
		roundingscan.Change{HeldType: "timestamp(6) without time zone", DeclaredType: "date", Temporal: true},
		`CAST("c" AS timestamp without time zone) IS DISTINCT FROM CAST(CAST("c" AS date) AS timestamp without time zone)`},
	{"PostgreSQL an array with a lower scale", "postgres",
		roundingscan.Change{HeldType: "numeric(8,3)[]", DeclaredType: "numeric(8,1)[]"},
		`CAST("c" AS numeric[]) IS DISTINCT FROM CAST(CAST("c" AS numeric(8,1)[]) AS numeric[])`},
	{"PostgreSQL an array with fewer fractional-second digits", "postgres",
		roundingscan.Change{HeldType: "timestamp(6) without time zone[]", DeclaredType: "timestamp(0)[]", Temporal: true},
		`CAST("c" AS timestamp without time zone[]) IS DISTINCT FROM CAST(CAST("c" AS timestamp(0)[]) AS timestamp without time zone[])`},
	{"PostgreSQL an array whose zone goes", "postgres",
		roundingscan.Change{HeldType: "timestamp with time zone[]", DeclaredType: "timestamp[]", Temporal: true},
		`cardinality(array_remove("c", NULL)) > 0`},
	{"CockroachDB a decimal under FLOAT8", "cockroachdb",
		roundingscan.Change{HeldType: "DECIMAL(20,9)", DeclaredType: "FLOAT8"},
		`CAST("c" AS DECIMAL) IS DISTINCT FROM CAST(CAST("c" AS FLOAT8) AS DECIMAL)`},
	{"YugabyteDB an array of timestamps under dates", "yugabytedb",
		roundingscan.Change{HeldType: "timestamp(6) without time zone[]", DeclaredType: "date[]", Temporal: true},
		`CAST("c" AS timestamp without time zone[]) IS DISTINCT FROM CAST(CAST("c" AS date[]) AS timestamp without time zone[])`},
	{"MySQL a decimal under DOUBLE", "mysql",
		roundingscan.Change{HeldType: "decimal(20,9)", DeclaredType: "DOUBLE"},
		"`c` <> CAST(CAST(`c` AS DOUBLE) AS DECIMAL(20,9))"},
	{"MySQL FLOAT(30) under FLOAT(20) reads back as the DOUBLE it holds", "mysql",
		roundingscan.Change{HeldType: "float(30)", DeclaredType: "FLOAT(20)"},
		"`c` <> CAST(CAST(`c` AS FLOAT) AS DOUBLE)"},
	{"MySQL an unsigned bigint under DOUBLE PRECISION", "mysql",
		roundingscan.Change{HeldType: "bigint unsigned", DeclaredType: "DOUBLE PRECISION"},
		"`c` <> CAST(CAST(`c` AS DOUBLE) AS DECIMAL(65,0))"},
	{"MySQL an integer under FLOAT with a precision", "mysql",
		roundingscan.Change{HeldType: "int", DeclaredType: "FLOAT(10)"},
		"`c` <> CAST(CAST(`c` AS FLOAT) AS DECIMAL(65,0))"},
	{"MySQL a datetime under a date", "mysql",
		roundingscan.Change{HeldType: "datetime(6)", DeclaredType: "DATE", Temporal: true},
		"`c` <> CAST(CAST(`c` AS DATE) AS DATETIME(6))"},
	{"MariaDB a timestamp under a date", "mariadb",
		roundingscan.Change{HeldType: "timestamp(6)", DeclaredType: "date", Temporal: true},
		"`c` <> CAST(CAST(`c` AS date) AS DATETIME(6))"},
	{"SQL Server bigint under real", "sqlserver",
		roundingscan.Change{HeldType: "BIGINT", DeclaredType: "REAL"},
		"CAST([c] AS decimal(38,0)) <> CAST(CAST([c] AS REAL) AS decimal(38,0))"},
	{"SQL Server money under float", "sqlserver",
		roundingscan.Change{HeldType: "MONEY", DeclaredType: "FLOAT"},
		"CAST([c] AS decimal(19,4)) <> CAST(CAST([c] AS FLOAT) AS decimal(19,4))"},
	{"SQL Server a decimal under float", "sqlserver",
		roundingscan.Change{HeldType: "DECIMAL(20,9)", DeclaredType: "FLOAT"},
		"CAST([c] AS decimal(20,9)) <> CAST(CAST([c] AS FLOAT) AS decimal(20,9))"},
	{"SQL Server a datetime under a date", "sqlserver",
		roundingscan.Change{HeldType: "DATETIME", DeclaredType: "DATE", Temporal: true},
		"CAST([c] AS datetime2(7)) <> CAST(CAST([c] AS DATE) AS datetime2(7))"},
	{"ClickHouse a decimal under Float64", "clickhouse",
		roundingscan.Change{HeldType: "Decimal(20, 9)", DeclaredType: "Float64"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Float64) AS Decimal(20, 9))"},
	{"ClickHouse Int64 under Float64", "clickhouse",
		roundingscan.Change{HeldType: "Int64", DeclaredType: "Float64"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Float64) AS Int256)"},
	{"ClickHouse Int32 under UInt64", "clickhouse",
		roundingscan.Change{HeldType: "Int32", DeclaredType: "UInt64"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS UInt64) AS Int256)"},
	{"ClickHouse a Nullable Int64 under Int8", "clickhouse",
		roundingscan.Change{HeldType: "Nullable(Int64)", DeclaredType: "Nullable(Int8)"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Nullable(Int8)) AS Int256)"},
	{"ClickHouse a tuple member under UInt32", "clickhouse",
		roundingscan.Change{HeldType: "Tuple(a Int32, b FixedString(8))", DeclaredType: "Tuple(a UInt32, b FixedString(8))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Tuple(a UInt32, b FixedString(8))) AS Tuple(a Int256, b FixedString(8)))"},
	{"ClickHouse a reordered tuple", "clickhouse",
		roundingscan.Change{HeldType: "Tuple(a Decimal(8, 3), b Decimal(8, 1))", DeclaredType: "Tuple(b Decimal(8, 3), a Decimal(8, 1))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Tuple(b Decimal(8, 3), a Decimal(8, 1))) AS Tuple(a Decimal(8, 3), b Decimal(8, 1)))"},
	{"ClickHouse a Nested element", "clickhouse",
		roundingscan.Change{HeldType: "Nested(a Decimal(8, 3), b String)", DeclaredType: "Nested(a Decimal(8, 1), b String)"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Array(Tuple(a Decimal(8, 1), b String))) AS Array(Tuple(a Decimal(8, 3), b String)))"},
	{"ClickHouse a map key under Int8", "clickhouse",
		roundingscan.Change{HeldType: "Map(Int64, Nullable(Int32))", DeclaredType: "Map(Int8, Nullable(Int32))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Map(Int8, Nullable(Int32))) AS Map(Int256, Nullable(Int256)))"},
	{"SQL Server int under bit", "sqlserver",
		roundingscan.Change{HeldType: "int", DeclaredType: "bit"},
		"CAST([c] AS decimal(38,0)) <> CAST(CAST([c] AS bit) AS decimal(38,0))"},
	{"ClickHouse a DateTime64 under a date", "clickhouse",
		roundingscan.Change{HeldType: "DateTime64(6, 'UTC')", DeclaredType: "Date", Temporal: true},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Date) AS DateTime64(6, 'UTC'))"},
	{"PostgreSQL double precision under a decimal", "postgres",
		roundingscan.Change{HeldType: "double precision", DeclaredType: "numeric(20,9)"},
		`CAST("c" AS double precision) IS DISTINCT FROM CAST(CAST("c" AS numeric(20,9)) AS double precision)`},
	{"PostgreSQL real under an integer", "postgres",
		roundingscan.Change{HeldType: "real", DeclaredType: "integer"},
		`CAST("c" AS real) IS DISTINCT FROM CAST(CAST("c" AS integer) AS real)`},
	{"MySQL DOUBLE under a decimal", "mysql",
		roundingscan.Change{HeldType: "double", DeclaredType: "DECIMAL(20,9)"},
		"`c` <> CAST(CAST(`c` AS DECIMAL(20,9)) AS DOUBLE)"},
	{"MariaDB FLOAT under an integer", "mariadb",
		roundingscan.Change{HeldType: "float", DeclaredType: "int"},
		"`c` <> CAST(CAST(`c` AS SIGNED) AS FLOAT)"},
	{"SQL Server float under a decimal", "sqlserver",
		roundingscan.Change{HeldType: "FLOAT", DeclaredType: "DECIMAL(20,9)"},
		"CAST([c] AS FLOAT) <> CAST(CAST([c] AS DECIMAL(20,9)) AS FLOAT)"},
	{"ClickHouse Float64 under a decimal", "clickhouse",
		roundingscan.Change{HeldType: "Float64", DeclaredType: "Decimal(20, 9)"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Decimal(20, 9)) AS Float64)"},
	{"ClickHouse a Nullable float under a decimal", "clickhouse",
		roundingscan.Change{HeldType: "Nullable(Float64)", DeclaredType: "Nullable(Decimal(10, 2))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Nullable(Decimal(10, 2))) AS Float64)"},
	{"ClickHouse a Nullable decimal under a float", "clickhouse",
		roundingscan.Change{HeldType: "Nullable(Decimal(20, 10))", DeclaredType: "Nullable(Float32)"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Nullable(Float32)) AS Decimal(20, 10))"},
	{"ClickHouse a Nullable DateTime64 under a date", "clickhouse",
		roundingscan.Change{HeldType: "Nullable(DateTime64(6))", DeclaredType: "Nullable(Date)", Temporal: true},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Nullable(Date)) AS DateTime64(6))"},
	{"ClickHouse a LowCardinality float under a decimal", "clickhouse",
		roundingscan.Change{HeldType: "LowCardinality(Nullable(Float64))", DeclaredType: "Nullable(Decimal(10, 1))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Nullable(Decimal(10, 1))) AS Float64)"},
	{"ClickHouse an array of decimals", "clickhouse",
		roundingscan.Change{HeldType: "Array(Decimal(8, 3))", DeclaredType: "Array(Decimal(8, 1))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Array(Decimal(8, 1))) AS Array(Decimal(8, 3)))"},
	{"ClickHouse an array of Nullable decimals", "clickhouse",
		roundingscan.Change{HeldType: "Array(Nullable(Decimal(8, 3)))", DeclaredType: "Array(Nullable(Decimal(8, 1)))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Array(Nullable(Decimal(8, 1)))) AS Array(Nullable(Decimal(8, 3))))"},
	{"ClickHouse an array of arrays of DateTime64", "clickhouse",
		roundingscan.Change{HeldType: "Array(Array(DateTime64(6)))", DeclaredType: "Array(Array(DateTime64(3)))", Temporal: true},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Array(Array(DateTime64(3)))) AS Array(Array(DateTime64(6))))"},
	{"ClickHouse an array of floats under decimals", "clickhouse",
		roundingscan.Change{HeldType: "Array(Float64)", DeclaredType: "Array(Decimal(10, 2))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Array(Decimal(10, 2))) AS Array(Float64))"},
	{"ClickHouse a LowCardinality DateTime under a date", "clickhouse",
		roundingscan.Change{HeldType: "LowCardinality(Nullable(DateTime))", DeclaredType: "LowCardinality(Nullable(Date))", Temporal: true},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS LowCardinality(Nullable(Date))) AS DateTime)"},
	{"ClickHouse the values of a map", "clickhouse",
		roundingscan.Change{HeldType: "Map(String, Decimal(8, 3))", DeclaredType: "Map(String, Decimal(8, 1))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Map(String, Decimal(8, 1))) AS Map(String, Decimal(8, 3)))"},
	{"ClickHouse a named tuple, compared in the type it holds", "clickhouse",
		roundingscan.Change{HeldType: "Tuple(a Nullable(Decimal(8, 3)), b FixedString(4))", DeclaredType: "Tuple(a Nullable(Decimal(8, 1)), b FixedString(4))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Tuple(a Nullable(Decimal(8, 1)), b FixedString(4))) AS " +
			"Tuple(a Nullable(Decimal(8, 3)), b FixedString(4)))"},
	{"ClickHouse an array of maps", "clickhouse",
		roundingscan.Change{HeldType: "Array(Map(String, Decimal(8, 3)))", DeclaredType: "Array(Map(String, Decimal(8, 1)))"},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Array(Map(String, Decimal(8, 1)))) AS Array(Map(String, Decimal(8, 3))))"},
	{"MySQL a DATETIME under DOUBLE, read back without NULL", "mysql",
		roundingscan.Change{HeldType: "datetime(6)", DeclaredType: "DOUBLE", Temporal: true},
		"NOT (`c` <=> CAST(CAST(`c` AS DOUBLE) AS DATETIME(6)))"},
	{"MySQL a TIME under FLOAT, read back in its digits", "mysql",
		roundingscan.Change{HeldType: "time(6)", DeclaredType: "FLOAT", Temporal: true},
		"NOT (`c` <=> CAST(CAST(`c` AS FLOAT) AS TIME(6)))"},
	{"MariaDB a DATETIME under BIGINT", "mariadb",
		roundingscan.Change{HeldType: "datetime", DeclaredType: "bigint", Temporal: true},
		"NOT (`c` <=> CAST(CAST(`c` AS SIGNED) AS DATETIME))"},
	{"ClickHouse a DateTime under Float32", "clickhouse",
		roundingscan.Change{HeldType: "DateTime", DeclaredType: "Float32", Temporal: true},
		"`c` != CAST(CAST(assumeNotNull(`c`) AS Float32) AS DateTime)"},
}

// TestCondition_FailurePath holds the engines no condition is rendered for, because the
// server refuses the conversion itself or a declared size is not enforced.
func TestCondition_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  roundingscan.Change
	}{
		{"Oracle a scale", "oracle", roundingscan.Change{HeldType: "NUMBER(8,3)", DeclaredType: "NUMBER(8,1)"}},
		{"Oracle fractional seconds", "oracle", roundingscan.Change{HeldType: "TIMESTAMP(6)", DeclaredType: "TIMESTAMP(0)", Temporal: true}},
		{"SQLite a scale", "sqlite", roundingscan.Change{HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"}},
		{"SQLite fractional seconds", "sqlite", roundingscan.Change{HeldType: "datetime", DeclaredType: "datetime", Temporal: true}},
		{"Oracle a number under a float", "oracle", roundingscan.Change{HeldType: "NUMBER(20,9)", DeclaredType: "BINARY_DOUBLE"}},
		{"SQL Server an array spelling", "sqlserver", roundingscan.Change{HeldType: "decimal(8,3)[]", DeclaredType: "decimal(8,1)[]"}},
		{"ClickHouse a type of a variant", "clickhouse",
			roundingscan.Change{HeldType: "Variant(Decimal(8, 3), String)", DeclaredType: "Variant(Decimal(8, 1), String)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := roundingscan.Condition(test.dialect, quotedColumn[test.dialect], test.change)

			c.Assert(err, qt.ErrorMatches, "no condition reads the values of such a change")
			c.Assert(got, qt.Equals, "")
		})
	}
}

// notTypes are spellings outside the type grammar. The first is the declared type
// that, spliced into the scan, ended its query and created a table on SQL Server.
var notTypes = []string{
	"DECIMAL(8,1)) THEN 1 END) FROM t; CREATE TABLE pwned (i int); SELECT COUNT(CASE WHEN 1 <> CAST(1 AS int",
	"numeric(8,1); DROP TABLE prices",
	"numeric(5,-)",
	"numeric(5,--2)",
	"int -- a comment",
	"int/**/",
	`"numeric"(8,1)`,
	"DateTime64(3, 'UTC'')",
	"numeric(8,1",
	"numeric(8.1)",
	"Nullable(Decimal(8, 1)) ; DROP TABLE prices",
	"Nullable(Decimal(8, 1)",
	"Nullable(Decimal(8, 1) -- )",
	"Nullable(DateTime64(3, 'UTC'')')",
	"A(B(C(D(E(1)))))",
	"Nullable()",
	"numeric(8,1)[3]",
	"numeric(8,1)[",
	"numeric(8,1)[]x",
	"",
}

// TestCondition_RefusesASpellingOutsideTheTypeGrammar renders nothing for a declared
// type outside the grammar, on an engine that would otherwise render the condition.
func TestCondition_RefusesASpellingOutsideTheTypeGrammar(t *testing.T) {
	for _, declared := range notTypes {
		t.Run(declared, func(t *testing.T) {
			c := qt.New(t)
			change := roundingscan.Change{HeldType: "DECIMAL(8,3)", DeclaredType: declared}

			got, err := roundingscan.Condition("sqlserver", "[c]", change)

			c.Assert(err, qt.ErrorIs, roundingscan.ErrNotAType)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// castRules list a spelling for some names, with and without their arguments.
var castRules = descriptor.Rounding{CastTypes: map[string]string{
	"int": "SIGNED", "int unsigned": "UNSIGNED", "timestamp": "DATETIME{args}", "numeric": "DECIMAL{args}",
	"float": "FLOAT", "double": "DOUBLE",
}}

// TestCastType_HappyPath holds the cast spellings to what a declared type turns into,
// and a type no spelling is listed for to itself.
func TestCastType_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		typ  string
		want string
	}{
		{"a name with its arguments dropped", "INT(11)", "SIGNED"},
		{"an unsigned name", "int(10) unsigned", "UNSIGNED"},
		{"the arguments kept", "timestamp(3)", "DATETIME(3)"},
		{"no arguments to keep", "TIMESTAMP", "DATETIME"},
		{"arguments after a space", "numeric (8, 1)", "DECIMAL(8, 1)"},
		{"a type not listed", " datetime(6) ", "datetime(6)"},
		{"trailing words", "timestamp(3) with time zone", "DATETIME(3)"},
		{"a quoted time zone", "DateTime64(3, 'America/New_York')", "DateTime64(3, 'America/New_York')"},
		{"an array keeps its brackets", "numeric(8,1)[]", "DECIMAL(8,1)[]"},
		{"an array of a listed name with words after it", "timestamp(3) with time zone[]", "DATETIME(3)[]"},
		{"a float of 24 bits", "FLOAT(24)", "FLOAT"},
		{"a float of 25 bits, which is a double", "FLOAT(25)", "DOUBLE"},
		{"a float of 53 bits, which is a double", "float(53)", "DOUBLE"},
		{"a float of digits, which is not a size in bits", "FLOAT(10,2)", "FLOAT"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := roundingscan.CastType(castRules, test.typ)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestCastType_FailurePath refuses a spelling outside the type grammar rather than
// writing it into a CAST unchanged.
func TestCastType_FailurePath(t *testing.T) {
	for _, typ := range notTypes {
		t.Run(typ, func(t *testing.T) {
			c := qt.New(t)

			got, err := roundingscan.CastType(castRules, typ)

			c.Assert(err, qt.ErrorIs, roundingscan.ErrNotAType)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// TestCheck_HappyPath accepts the records the comparison writes, as plans measured on
// each engine hold them: the held type as the catalog spells it, the declared type as
// the renderer reads it.
func TestCheck_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  roundingscan.Change
	}{
		{"PostgreSQL a scale", "postgres", roundingscan.Change{Table: "public.prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
		{"PostgreSQL a time zone dropped", "postgres", roundingscan.Change{Table: "public.prices", Column: "clock", HeldType: "timetz", DeclaredType: "time(0)", Temporal: true}},
		{"PostgreSQL an interval's fields", "postgres", roundingscan.Change{Table: "public.prices", Column: "hours", HeldType: "interval(0)", DeclaredType: "interval hour", Temporal: true}},
		{"CockroachDB an integer", "cockroachdb", roundingscan.Change{Table: "public.prices", Column: "whole", HeldType: "numeric(8,3)", DeclaredType: "int8"}},
		{"MySQL an unsigned integer", "mysql", roundingscan.Change{Table: "prices", Column: "whole", HeldType: "decimal(8,3) unsigned", DeclaredType: "INT UNSIGNED"}},
		{"MariaDB a datetime", "mariadb", roundingscan.Change{Table: "prices", Column: "at", HeldType: "datetime(6)", DeclaredType: "DATETIME", Temporal: true}},
		{"SQL Server money", "sqlserver", roundingscan.Change{Table: "prices", Column: "cash", HeldType: "MONEY", DeclaredType: "DECIMAL(12,1)"}},
		{"SQL Server an offset dropped", "sqlserver", roundingscan.Change{Table: "prices", Column: "local", HeldType: "DATETIMEOFFSET", DeclaredType: "DATETIME2(0)", Temporal: true}},
		{"ClickHouse a time zone", "clickhouse", roundingscan.Change{Table: "prices", Column: "at", HeldType: "DateTime64(6, 'UTC')", DeclaredType: "DateTime64(3, 'UTC')", Temporal: true}},
		{"ClickHouse a Nullable column", "clickhouse", roundingscan.Change{Table: "prices", Column: "maybe", HeldType: "Nullable(DateTime64(3))", DeclaredType: "Nullable(DateTime64(0))", Temporal: true}},
		{"ClickHouse a Nullable decimal", "clickhouse", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "Nullable(Decimal(8, 3))", DeclaredType: "Nullable(Decimal(8, 1))"}},
		{"PostgreSQL a decimal under a float", "postgres", roundingscan.Change{Table: "public.prices", Column: "amount", HeldType: "numeric(20,9)", DeclaredType: "double precision"}},
		{"MySQL a datetime under a date", "mysql", roundingscan.Change{Table: "prices", Column: "at", HeldType: "datetime(6)", DeclaredType: "DATE", Temporal: true}},
		{"CockroachDB an array whose zone goes", "cockroachdb", roundingscan.Change{Table: "public.events", Column: "at", HeldType: "TIMESTAMPTZ[]", DeclaredType: "TIMESTAMP[]", Temporal: true}},
		{"SQL Server an integer under real", "sqlserver", roundingscan.Change{Table: "prices", Column: "whole", HeldType: "INT", DeclaredType: "REAL"}},
		{"ClickHouse the values of a map", "clickhouse", roundingscan.Change{Table: "prices", Column: "amounts", HeldType: "Map(String, Decimal(8, 3))", DeclaredType: "Map(String, Decimal(8, 1))"}},
		{"ClickHouse an element of a tuple", "clickhouse", roundingscan.Change{Table: "prices", Column: "pair", HeldType: "Tuple(Decimal(8, 3), String)", DeclaredType: "Tuple(Decimal(8, 1), String)"}},
		{"MySQL a time under a number", "mysql", roundingscan.Change{Table: "prices", Column: "at", HeldType: "datetime(6)", DeclaredType: "DOUBLE", Temporal: true}},
		{"ClickHouse a time under a number", "clickhouse", roundingscan.Change{Table: "prices", Column: "at", HeldType: "DateTime", DeclaredType: "Float32", Temporal: true}},
		{"ClickHouse a wide date under a narrower one", "clickhouse", roundingscan.Change{Table: "prices", Column: "d", HeldType: "Date32", DeclaredType: "Date", Temporal: true}},
		{"MySQL a number under a time", "mysql", roundingscan.Change{Table: "prices", Column: "at", HeldType: "double", DeclaredType: "DATETIME", Temporal: true}},
		{"SQL Server a number under datetime", "sqlserver", roundingscan.Change{Table: "prices", Column: "at", HeldType: "float", DeclaredType: "datetime", Temporal: true}},
		{"MySQL text under a number, unread", "mysql", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "varchar(40)", DeclaredType: "FLOAT", Unread: true}},
		{"Oracle a record of no change, unread", "oracle", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "NUMBER(8,3)", DeclaredType: "NUMBER(8,3)", Unread: true}},
		{"PostgreSQL a domain named with its schema, unread", "postgres", roundingscan.Change{Table: "public.prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "billing.amount", Unread: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingscan.Check(test.dialect, test.change), qt.IsNil)
		})
	}
}

// TestCheck_FailurePath refuses a record the comparison could not have written: one
// edited in a plan file to carry SQL, to name a pair of types that keeps every digit,
// or to claim the other kind of type.
func TestCheck_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  roundingscan.Change
		want    string
	}{
		{"no table", "postgres", roundingscan.Change{Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
			`it names no table or column`},
		{"no column", "postgres", roundingscan.Change{Table: "prices", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
			`it names no table or column`},
		{"SQL in the declared type", "sqlserver", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "DECIMAL(8,3)",
			DeclaredType: "DECIMAL(8,1)) THEN 1 END) FROM t; CREATE TABLE pwned (i int); SELECT COUNT(CASE WHEN 1 <> CAST(1 AS int"},
			`the declared type is not a type spelling: .*`},
		{"SQL in the held type", "sqlserver", roundingscan.Change{Table: "prices", Column: "at", HeldType: "DATETIME2(7)); CREATE TABLE pwned (i int); --",
			DeclaredType: "DATETIME2(0)", Temporal: true},
			`the held type is not a type spelling: .*`},
		{"no held type", "postgres", roundingscan.Change{Table: "prices", Column: "amount", DeclaredType: "numeric(8,1)"},
			`the held type is not a type spelling: ""`},
		{"a scale raised", "postgres", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(8,1)", DeclaredType: "numeric(8,3)"},
			`numeric\(8,1\) under numeric\(8,3\) is not a change that alters a stored value without an error`},
		{"a text type", "postgres", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "varchar(10)", DeclaredType: "integer"},
			`varchar\(10\) under integer is not a change that alters a stored value without an error`},
		{"a decimal called temporal", "postgres", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)", Temporal: true},
			`numeric\(8,3\) under numeric\(8,1\) converts a number, and the record says a temporal type`},
		{"a temporal type called decimal", "postgres", roundingscan.Change{Table: "prices", Column: "at", HeldType: "timestamp(6)", DeclaredType: "timestamp(0)"},
			`timestamp\(6\) under timestamp\(0\) converts a temporal type, and the record says a number`},
		{"an engine that reads no value", "oracle", roundingscan.Change{Table: "PRICES", Column: "AMOUNT", HeldType: "NUMBER(8,3)", DeclaredType: "NUMBER(8,1)"},
			`dialect "oracle" reads no value of such a change`},
		{"a float called temporal", "postgres", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(20,9)", DeclaredType: "float8", Temporal: true},
			`numeric\(20,9\) under float8 converts a number, and the record says a temporal type`},
		{"a float that keeps every digit", "postgres", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(15,2)", DeclaredType: "float8"},
			`numeric\(15,2\) under float8 is not a change that alters a stored value without an error`},
		{"an array on an engine that reads none", "sqlserver", roundingscan.Change{Table: "prices", Column: "amounts", HeldType: "decimal(8,3)[]", DeclaredType: "decimal(8,1)[]"},
			`dialect "sqlserver" reads no value of such a change`},
		{"a dialect nobody registered", "nosuchdialect", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
			`dialect "nosuchdialect" has no descriptor, and its provider states no rounding conditions, so this build reads no value ` +
				`of such a change on it`},
		{"a ClickHouse variant", "clickhouse", roundingscan.Change{Table: "prices", Column: "either", HeldType: "Variant(Decimal(8, 3), String)", DeclaredType: "Variant(Decimal(8, 1), String)"},
			`dialect "clickhouse" reads no value of such a change`},
		{"a time under a number on an engine that refuses one", "postgres", roundingscan.Change{Table: "prices", Column: "at", HeldType: "timestamp(6)", DeclaredType: "double precision", Temporal: true},
			`timestamp\(6\) under double precision is not a change that alters a stored value without an error`},
		{"a time under a number called a number", "mysql", roundingscan.Change{Table: "prices", Column: "at", HeldType: "datetime(6)", DeclaredType: "DOUBLE"},
			`datetime\(6\) under DOUBLE converts a temporal type, and the record says a number`},
		{"a number under a time on an engine that refuses one", "postgres", roundingscan.Change{Table: "prices", Column: "at", HeldType: "bigint", DeclaredType: "timestamp(6)", Temporal: true},
			`bigint under timestamp\(6\) is not a change that alters a stored value without an error`},
		{"a number under datetime2 on SQL Server", "sqlserver", roundingscan.Change{Table: "prices", Column: "at", HeldType: "float", DeclaredType: "datetime2(7)", Temporal: true},
			`float under datetime2\(7\) is not a change that alters a stored value without an error`},
		{"an unread record whose type breaks the line", "mysql", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "varchar(40)", DeclaredType: "FLOAT\nDROP TABLE prices", Unread: true},
			`the declared type is not a type spelling: "FLOAT\\nDROP TABLE prices"`},
		{"an unread record of no held type", "mysql", roundingscan.Change{Table: "prices", Column: "amount", HeldType: " ", DeclaredType: "FLOAT", Unread: true},
			`the held type is not a type spelling: ""`},
		{"an unread record on a dialect nobody registered", "nosuchdialect", roundingscan.Change{Table: "prices", Column: "amount", HeldType: "varchar(40)", DeclaredType: "FLOAT", Unread: true},
			`dialect "nosuchdialect" has no descriptor, and its provider states no rounding conditions, so this build reads no value ` +
				`of such a change on it`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingscan.Check(test.dialect, test.change), qt.ErrorMatches, test.want)
		})
	}
}

// TestNames_HappyPath holds a record to the statement that converts its column, as each
// engine's plan writes it, and reads a quoted name by the engine's own quoting: a
// doubled quote on every engine, and a backslash escape on ClickHouse.
func TestNames_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		change  roundingscan.Change
	}{
		{"PostgreSQL", "postgres", `ALTER TABLE "public"."prices" ALTER COLUMN "amount" TYPE numeric(8,1)`,
			roundingscan.Change{Table: "public.prices", Column: "amount"}},
		{"SQL Server", "sqlserver", "ALTER TABLE [prices] ALTER COLUMN [amount] DECIMAL(8,1) NULL",
			roundingscan.Change{Table: "prices", Column: "amount"}},
		{"MySQL", "mysql", "ALTER TABLE `prices` MODIFY COLUMN `amount` DECIMAL(8,1)",
			roundingscan.Change{Table: "prices", Column: "amount"}},
		{"ClickHouse", "clickhouse", "ALTER TABLE `prices` MODIFY COLUMN `amount` Decimal(8, 1)",
			roundingscan.Change{Table: "prices", Column: "amount"}},
		{"ClickHouse unquoted", "clickhouse", "ALTER TABLE prices MODIFY COLUMN amount Decimal(8, 1)",
			roundingscan.Change{Table: "prices", Column: "amount"}},
		{"a name in another case", "postgres", `ALTER TABLE "public"."Prices" ALTER COLUMN "Amount" TYPE numeric(8,1)`,
			roundingscan.Change{Table: "public.prices", Column: "amount"}},
		{"a doubled double quote", "postgres", `ALTER TABLE "public"."prices" ALTER COLUMN "a""b" TYPE numeric(8,1)`,
			roundingscan.Change{Table: "public.prices", Column: `a"b`}},
		{"a doubled backquote", "mysql", "ALTER TABLE `prices` MODIFY COLUMN `a``b` DECIMAL(8,1)",
			roundingscan.Change{Table: "prices", Column: "a`b"}},
		{"a doubled bracket", "sqlserver", "ALTER TABLE [prices] ALTER COLUMN [a]]b] DECIMAL(8,1) NULL",
			roundingscan.Change{Table: "prices", Column: "a]b"}},
		{"a MySQL backslash is a character", "mysql", "ALTER TABLE `prices` MODIFY COLUMN `a\\b` DECIMAL(8,1)",
			roundingscan.Change{Table: "prices", Column: `a\b`}},
		{"a ClickHouse backslash escape", "clickhouse", "ALTER TABLE `p``q` MODIFY COLUMN `a\\\\b` Decimal(8, 1)",
			roundingscan.Change{Table: `"p` + "`" + `q"`, Column: `a\b`}},
		{"a ClickHouse comment marker", "clickhouse", "ALTER TABLE `prices` MODIFY COLUMN `c -- d` Decimal(8, 1)",
			roundingscan.Change{Table: "prices", Column: "c -- d"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingscan.Names(test.dialect, test.sql, test.change), qt.IsTrue)
		})
	}
}

// TestNames_FailurePath refuses a statement that does not name the record's column and
// table: a column of its own, a name that only starts with the column's, a column named
// in a literal or a comment, another table, and a name read by another engine's quoting.
func TestNames_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		change  roundingscan.Change
	}{
		{"another column", "postgres", `ALTER TABLE "public"."prices" ALTER COLUMN "amount" TYPE numeric(8,1)`,
			roundingscan.Change{Table: "public.prices", Column: "id"}},
		{"a longer name", "postgres", `ALTER TABLE "public"."prices" ALTER COLUMN "amounts" TYPE numeric(8,1)`,
			roundingscan.Change{Table: "public.prices", Column: "amount"}},
		{"a literal", "postgres", `COMMENT ON TABLE "public"."prices" IS 'amount'`,
			roundingscan.Change{Table: "public.prices", Column: "amount"}},
		{"a comment", "clickhouse", "ALTER TABLE prices MODIFY COLUMN c -- amount\n Decimal(8, 1)",
			roundingscan.Change{Table: "prices", Column: "amount"}},
		{"another table", "sqlserver", "ALTER TABLE [orders] ALTER COLUMN [amount] DECIMAL(8,1) NULL",
			roundingscan.Change{Table: "prices", Column: "amount"}},
		{"a table name that does not parse", "sqlserver", "ALTER TABLE [prices] ALTER COLUMN [amount] DECIMAL(8,1) NULL",
			roundingscan.Change{Table: "", Column: "amount"}},
		{"a part of a doubled quote", "mysql", "ALTER TABLE `prices` MODIFY COLUMN `a``b` DECIMAL(8,1)",
			roundingscan.Change{Table: "prices", Column: "a"}},
		{"an escaped backslash read as two", "clickhouse", "ALTER TABLE `prices` MODIFY COLUMN `a\\\\b` Decimal(8, 1)",
			roundingscan.Change{Table: "prices", Column: `a\\b`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingscan.Names(test.dialect, test.sql, test.change), qt.IsFalse)
		})
	}
}

// TestChanges_ListsEveryScannableRoundingInDiffOrder reads the columns the comparison
// marked, with the type the database holds and the type the plan converts to, and leaves
// out a type change that keeps every digit after the point.
func TestChanges_ListsEveryScannableRoundingInDiffOrder(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{
		{TableName: "public.prices", ColumnsModified: []difftypes.ColumnDiff{
			{ColumnName: "amount", Changes: map[string]string{"type": "numeric -> numeric(8,1)"},
				Rounding: &difftypes.Rounding{HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}},
			{ColumnName: "name", Changes: map[string]string{"type": "varchar(10) -> VARCHAR(3)"}, TypeNarrows: true},
		}},
		{TableName: "events", ColumnsModified: []difftypes.ColumnDiff{
			{ColumnName: "at", Changes: map[string]string{"type": "timestamp -> timestamp(3)"},
				Rounding: &difftypes.Rounding{Temporal: true, HeldType: "timestamp(6) without time zone", DeclaredType: "timestamp(3)"}},
			{ColumnName: "day", Changes: map[string]string{"type": "timestamp -> date"},
				Rounding: &difftypes.Rounding{Temporal: true, HeldType: "timestamp(6) without time zone", DeclaredType: "date"}},
			{ColumnName: "readings", Changes: map[string]string{"type": "numeric[] -> numeric(8,1)[]"},
				Rounding: &difftypes.Rounding{HeldType: "numeric(8,3)[]", DeclaredType: "numeric(8,1)[]"}},
		}},
	}}

	got := roundingscan.Changes(diff, "postgres")

	c.Assert(got, qt.DeepEquals, []roundingscan.Change{
		{Table: "public.prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
		{Table: "events", Column: "at", HeldType: "timestamp(6) without time zone", DeclaredType: "timestamp(3)", Temporal: true},
		{Table: "events", Column: "day", HeldType: "timestamp(6) without time zone", DeclaredType: "date", Temporal: true},
		{Table: "events", Column: "readings", HeldType: "numeric(8,3)[]", DeclaredType: "numeric(8,1)[]"},
	})
}

// TestChanges_HoldsNoneWhereNothingIsRead holds the nil diff a plan with nothing to
// compare has, and the engines whose descriptor states no condition: Oracle refuses the
// conversion itself, so a plan for it reads no row and warns of nothing, and SQLite does
// not enforce the declared size.
func TestChanges_HoldsNoneWhereNothingIsRead(t *testing.T) {
	marked := &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
		TableName: "PRICES", ColumnsModified: []difftypes.ColumnDiff{{
			ColumnName: "AMOUNT", Rounding: &difftypes.Rounding{HeldType: "NUMBER(8,3)", DeclaredType: "NUMBER(8,1)"},
		}},
	}}}
	tests := []struct {
		name    string
		diff    *difftypes.SchemaDiff
		dialect string
	}{
		{"a nil diff", nil, "postgres"},
		{"Oracle", marked, "oracle"},
		{"SQLite", marked, "sqlite"},
		{"a dialect nobody registered", nil, "nosuchdialect"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingscan.Changes(test.diff, test.dialect), qt.HasLen, 0)
		})
	}
}

// TestAssertion_HappyPath writes the SELECT a migration file carries for a change: the
// condition the scan counts, asked through EXISTS on the table as the scan names it,
// answering 1 while no row would change. A table the comparison names without a schema
// is read without one, where the connection resolves it.
func TestAssertion_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  roundingscan.Change
		want    string
	}{
		{"PostgreSQL a scale", "postgres",
			roundingscan.Change{Table: "public.prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
			`SELECT CASE WHEN EXISTS (SELECT 1 FROM "public"."prices" WHERE CAST("amount" AS numeric) IS DISTINCT FROM ` +
				`CAST("amount" AS numeric(8,1))) THEN 0 ELSE 1 END`},
		{"PostgreSQL a quoted name", "postgres",
			roundingscan.Change{Table: `public."odd ""name"""`, Column: `a"b`, HeldType: "timestamp(6)", DeclaredType: "timestamp(0)", Temporal: true},
			`SELECT CASE WHEN EXISTS (SELECT 1 FROM "public"."odd ""name""" WHERE CAST("a""b" AS timestamp) IS DISTINCT FROM ` +
				`CAST("a""b" AS timestamp(0))) THEN 0 ELSE 1 END`},
		{"MySQL an integer", "mysql",
			roundingscan.Change{Table: "prices", Column: "whole", HeldType: "decimal(8,3)", DeclaredType: "INT"},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM `prices` WHERE `whole` <> CAST(`whole` AS SIGNED)) THEN 0 ELSE 1 END"},
		{"SQL Server nvarchar under varchar", "sqlserver",
			roundingscan.Change{Table: "dbo.t", Column: "a", HeldType: "nvarchar(20)", DeclaredType: "varchar(20)"},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM [dbo].[t] WHERE CAST(RTRIM(CAST([a] AS nvarchar(max))) AS varbinary(max)) <> " +
				"CAST(RTRIM(CAST(CAST(CAST([a] AS nvarchar(max)) COLLATE DATABASE_DEFAULT AS varchar(20)) AS nvarchar(max))) AS varbinary(max))) " +
				"THEN 0 ELSE 1 END"},
		{"SQL Server datetime under varchar, in the session's language", "sqlserver",
			roundingscan.Change{Table: "dbo.t", Column: "at", HeldType: "datetime", DeclaredType: "varchar(25)"},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM [dbo].[t] WHERE CAST(RTRIM(CAST([at] AS nvarchar(max))) AS varbinary(max)) <> " +
				"CAST(RTRIM(CAST(CAST(CAST([at] AS nvarchar(max)) COLLATE DATABASE_DEFAULT AS varchar(25)) AS nvarchar(max))) AS varbinary(max))) " +
				"THEN 0 ELSE 1 END"},
		{"SQL Server datetime", "sqlserver",
			roundingscan.Change{Table: "dbo.prices", Column: "at", HeldType: "datetime2(3)", DeclaredType: "datetime", Temporal: true},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM [dbo].[prices] WHERE CAST([at] AS datetime2(7)) <> " +
				"CAST(CAST([at] AS datetime) AS datetime2(7))) THEN 0 ELSE 1 END"},
		{"ClickHouse a decimal", "clickhouse",
			roundingscan.Change{Table: "prices", Column: "amount", HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM `prices` WHERE `amount` != CAST(assumeNotNull(`amount`) AS Decimal(8, 1))) " +
				"THEN 0 ELSE 1 END"},
		{"ClickHouse a name the server reads an escape in", "clickhouse",
			roundingscan.Change{Table: "p`q", Column: `a\b -- c`, HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM `p``q` WHERE `a\\\\b -- c` != CAST(assumeNotNull(`a\\\\b -- c`) AS Decimal(8, 1))) " +
				"THEN 0 ELSE 1 END"},
		{"MySQL a backslash is a character", "mysql",
			roundingscan.Change{Table: "prices", Column: `a\b`, HeldType: "decimal(8,3)", DeclaredType: "INT"},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM `prices` WHERE `a\\b` <> CAST(`a\\b` AS SIGNED)) THEN 0 ELSE 1 END"},
		{"MySQL text under a number counts every value", "mysql",
			roundingscan.Change{Table: "prices", Column: "amount", HeldType: "varchar(40)", DeclaredType: "FLOAT", Unread: true},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM `prices` WHERE `amount` IS NOT NULL) THEN 0 ELSE 1 END"},
		{"SQL Server text under a number counts every value", "sqlserver",
			roundingscan.Change{Table: "dbo.prices", Column: "amount", HeldType: "nvarchar(40)", DeclaredType: "real", Unread: true},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM [dbo].[prices] WHERE [amount] IS NOT NULL) THEN 0 ELSE 1 END"},
		{"MySQL a number under a time, read null-safe", "mysql",
			roundingscan.Change{Table: "prices", Column: "at", HeldType: "double", DeclaredType: "DATETIME", Temporal: true},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM `prices` WHERE NOT (`at` <=> CAST(CAST(`at` AS DATETIME) AS DOUBLE))) THEN 0 ELSE 1 END"},
		{"ClickHouse a number under a time", "clickhouse",
			roundingscan.Change{Table: "events", Column: "at", HeldType: "Float64", DeclaredType: "DateTime", Temporal: true},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM `events` WHERE `at` != CAST(CAST(assumeNotNull(`at`) AS DateTime) AS Float64)) THEN 0 ELSE 1 END"},
		{"ClickHouse a wide date under a narrower one", "clickhouse",
			roundingscan.Change{Table: "events", Column: "d", HeldType: "Date32", DeclaredType: "Date", Temporal: true},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM `events` WHERE `d` != CAST(CAST(assumeNotNull(`d`) AS Date) AS Date32)) THEN 0 ELSE 1 END"},
		{"SQL Server a number under datetime", "sqlserver",
			roundingscan.Change{Table: "dbo.events", Column: "at", HeldType: "float", DeclaredType: "datetime", Temporal: true},
			"SELECT CASE WHEN EXISTS (SELECT 1 FROM [dbo].[events] WHERE CAST([at] AS float) <> CAST(CAST([at] AS datetime) AS float)) " +
				"THEN 0 ELSE 1 END"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := roundingscan.Assertion(test.dialect, test.change)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestAssertion_FailurePath refuses what the scan refuses: a change [roundingscan.Check]
// refuses writes no SELECT, so a type outside the grammar never reaches a migration file,
// and a table name that does not parse names nothing to read.
func TestAssertion_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  roundingscan.Change
		want    string
	}{
		{"SQL in the declared type", "postgres",
			roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)); DROP TABLE prices; --"},
			`read the values of column "amount" of table "prices": the declared type is not a type spelling: .*`},
		{"a scale raised", "mysql",
			roundingscan.Change{Table: "prices", Column: "amount", HeldType: "decimal(8,1)", DeclaredType: "decimal(8,3)"},
			`read the values of column "amount" of table "prices": decimal\(8,1\) under decimal\(8,3\) is not a change .*`},
		{"an engine that reads no value", "sqlite",
			roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
			`read the values of column "amount" of table "prices": dialect "sqlite" reads no value of such a change`},
		{"a table name that does not parse", "postgres",
			roundingscan.Change{Table: "a.b.c", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
			`read the values of column "amount" of table "a.b.c": the table name "a.b.c" does not parse`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := roundingscan.Assertion(test.dialect, test.change)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// TestPolicy_ReviewReadsNothingItNeedNot holds the two answers that need no database: a
// plan asked to round reads no row and keeps no change to read again, and a plan with no
// such change reads nothing and refuses nothing. Neither touches the connection, which is
// nil here.
func TestPolicy_ReviewReadsNothingItNeedNot(t *testing.T) {
	change := roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}
	tests := []struct {
		name    string
		policy  roundingscan.Policy
		changes []roundingscan.Change
	}{
		{name: "the rounding allowed", policy: roundingscan.Policy{Allowed: true, Request: "--allow-value-rounding"},
			changes: []roundingscan.Change{change}},
		{name: "no change", policy: roundingscan.Policy{Request: "--allow-value-rounding"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			read, err := test.policy.Review(c.Context(), nil, test.changes)

			c.Assert(err, qt.IsNil)
			c.Assert(read, qt.HasLen, 0)
		})
	}
}

// TestChanges_ListsEveryRoundingOnAnUnregisteredDialect lists each marked change on
// the engine of an executable provider, which no descriptor states a condition for or
// says refuses the conversion: [roundingscan.Refuse] refuses them rather than let the
// server round the values unread.
func TestChanges_ListsEveryRoundingOnAnUnregisteredDialect(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
		TableName: "prices", ColumnsModified: []difftypes.ColumnDiff{
			{ColumnName: "amount", Rounding: &difftypes.Rounding{HeldType: "Decimal(22,9)", DeclaredType: "Decimal(22,2)"}},
			{ColumnName: "name", Changes: map[string]string{"type": "Utf8 -> String"}},
		},
	}}}

	got := roundingscan.Changes(diff, "nosuchdialect")

	c.Assert(got, qt.DeepEquals, []roundingscan.Change{
		{Table: "prices", Column: "amount", HeldType: "Decimal(22,9)", DeclaredType: "Decimal(22,2)"},
	})
}

// TestUnread_RefusesEveryChangeOnAnUnregisteredDialect refuses, without a connection,
// each change on an engine whose values Ptah cannot read, names the column with both
// types and the way to ask for the change, and marks each column unread under --format json.
func TestUnread_RefusesEveryChangeOnAnUnregisteredDialect(t *testing.T) {
	c := qt.New(t)
	changes := []roundingscan.Change{
		{Table: "prices", Column: "amount", HeldType: "Decimal(22,9)", DeclaredType: "Decimal(22,2)"},
		{Table: "events", Column: "at", HeldType: "timestamptz", DeclaredType: "timestamp", Temporal: true},
	}

	err := roundingscan.Unread("nosuchdialect", changes, "--allow-value-rounding")

	var refused *planrefusal.RoundedValuesError
	c.Assert(err, qt.ErrorAs, &refused)
	c.Assert(refused.Columns, qt.DeepEquals, []planrefusal.RoundedValue{
		{Table: "prices", Column: "amount", HeldType: "Decimal(22,9)", DeclaredType: "Decimal(22,2)", Unread: true},
		{Table: "events", Column: "at", HeldType: "timestamptz", DeclaredType: "timestamp", Unread: true},
	})
	c.Assert(err, qt.ErrorMatches, `refusing a type change that can round or cut a value or remove a time zone `+
		`on nosuchdialect, an engine whose values Ptah cannot read: column "amount" of table "prices" from Decimal\(22,9\) `+
		`to Decimal\(22,2\); column "at" of table "events" from timestamptz to timestamp\. .* Nothing was changed; `+
		`ask for the change with --allow-value-rounding`)
}

// TestUnread_LeavesTheRestToTheScan returns nil where a descriptor decides: a
// registered engine, whose rows the scan reads, and no change at all.
func TestUnread_LeavesTheRestToTheScan(t *testing.T) {
	change := roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}
	tests := []struct {
		name    string
		dialect string
		changes []roundingscan.Change
	}{
		{"a registered engine", "postgres", []roundingscan.Change{change}},
		{"an engine that refuses the conversion itself", "oracle", []roundingscan.Change{change}},
		{"no change", "nosuchdialect", nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingscan.Unread(test.dialect, test.changes, "--allow-value-rounding"), qt.IsNil)
		})
	}
}

// TestWordingOf_SQLServerTimeText names a datetime under varchar by the text
// the session writes, and names the national types that hold any value's text
// in any language as the type to declare.
func TestWordingOf_SQLServerTimeText(t *testing.T) {
	c := qt.New(t)

	got := roundingscan.WordingOf("sqlserver", roundingscan.Change{Table: "t", Column: "at", HeldType: "datetime", DeclaredType: "varchar(34)"})

	c.Assert(got.Loss, qt.Equals, "writes each value as text in the session's language, cut to the length and to the code page "+
		"of the destination collation")
	c.Assert(got.Keep, qt.Equals, "declare nchar(25) or nvarchar(25), which hold the text of any value in any language,")
}

func TestCheck_HeldFloatWithDigits(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			for _, pair := range [][2]string{{"double(8,2)", "decimal(8,2)"}, {"float(8,2)", "decimal(10,2)"}, {"double(8,2)", "int"}} {
				change := roundingscan.Change{Table: "prices", Column: "amount", HeldType: pair[0], DeclaredType: pair[1]}
				c.Assert(roundingscan.Check(dialect, change), qt.IsNil)
				condition, err := roundingscan.Condition(dialect, "amount", change)
				c.Assert(err, qt.IsNil)
				c.Assert(condition, qt.Contains, "amount")
			}
		})
	}
}

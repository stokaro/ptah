//go:build integration

package valuerounding_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A decimal or an integer put under a floating-point type whose mantissa is
// shorter than its digits, a float put under a decimal, and a zone-free
// timestamp put under a date change a value with no scale of the held type
// lowered, and every engine below still converts them without an error: the
// first is stored as the nearest float, the second rounded or cut to the
// decimal's scale, the third keeps only its date. On the PostgreSQL family and
// ClickHouse an array is converted element by element, and on ClickHouse a Map
// and a Tuple are too, so each loses what its elements lose. These runs drive
// the shipped binary against each server and read the stored values back.
//
// Rows 1 to 3 hold values with more significant digits than a float keeps, a
// float with more digits after the point than the decimal, a time of day, and
// array elements with more digits, and row 4 values every new type keeps: a
// float holds 1.5 and 7 exactly, a decimal of one digit after the point holds
// 1.5, midnight keeps its date, and an array holding only NULL elements, or one
// digit after the point, loses nothing. Whether a row counts is what the server
// answers, so the counts differ where the servers do: CockroachDB keeps a FLOAT4
// in eight bytes, and only the integer past 2^53 changes; SQL Server reads
// 12345678.123456789 and 12.3456 back unchanged from the float it stores, at the
// scale the column held. The times differ as well: MySQL rounds 23:59:59.5 into
// the next day where the others cut it, and ClickHouse stores a date before 1970
// as 2149-06-06. ClickHouse cuts a float to the decimal's scale, 0.25 to 0.2,
// where the others round it. On ClickHouse three Nullable columns repeat a float
// under a decimal, a decimal under a float and a timestamp under a date, and
// hold NULL in row 2, which no change counts. The comparison names their types
// without Nullable; a saved plan reads them as the catalog and the statement
// spell them, and the scan reads each value back in the type Nullable wraps.

// lossRefusal is the start of what a run refused for more than one kind of loss
// says.
const lossRefusal = "refusing a type change that rounds, cuts or removes part of a value while the table holds " +
	"values it would change"

// The wording a refused or warned column carries for each kind.
const (
	fewerSignificantDigits = "with more significant digits than the new type keeps, which the server rounds without an error"
	noTimeOfDay            = "with a time of day other than midnight, which the server removes without an error"
	fewerDigits            = "with more digits, which the server rounds or cuts without an error"
	noZone                 = "whose time zone or offset the new type removes"
)

// lossEngines are the engines whose descriptor reads a value back in the type
// the column holds.
var lossEngines = []roundingEngine{
	{
		name:   "postgres",
		server: postgresServer,
		table: "CREATE TABLE prices (id int PRIMARY KEY, share double precision, ratio numeric(20,9), big bigint, at timestamp(6), " +
			"readings numeric(8,3)[], stamps timestamp(6)[], zoned timestamptz[])",
		desired: "CREATE TABLE prices (id int PRIMARY KEY, share numeric(8,1), ratio double precision, big real, at date, " +
			"readings numeric(8,1)[], stamps timestamp(0)[], zoned timestamp[]);\n",
		digits: "INSERT INTO prices VALUES " +
			"(1, 0.25, 1234567890.123456789, 16777217, '2024-01-01 10:00:00.5', '{1.234,2.5}', '{\"2024-01-01 10:00:00.987654\"}', '{\"2024-01-01 10:00:00+00\"}'), " +
			"(2, -1234.56, -9876543210.987654321, 123456789012345678, '2024-01-01 23:59:59.5', '{NULL,-1.25}', '{\"2024-01-01 10:00:00\",\"2024-01-01 10:00:00.4\"}', '{NULL,\"2024-01-01 10:00:00+02\"}'), " +
			"(3, 0.001, 12345678.123456789, -16777217, '1969-12-31 23:59:59.999999', '{1.05}', '{\"1969-12-31 23:59:59.5\"}', '{\"1969-12-31 23:59:59+00\"}'), " +
			"(4, 1.5, 1.5, 7, '2024-01-01 00:00:00', '{1.5,NULL}', '{\"2024-01-01 10:00:00\"}', '{NULL}')",
		fits: "INSERT INTO prices VALUES (4, 1.5, 1.5, 7, '2024-01-01 00:00:00', '{1.5,NULL}', '{\"2024-01-01 10:00:00\"}', '{NULL}')",
		readBack: "SELECT string_agg(concat_ws('|', share::text, ratio::text, big::text, at::text, readings::text, stamps::text, " +
			"zoned::text), ',' ORDER BY id) FROM prices",
		held: "0.25|1234567890.123456789|16777217|2024-01-01 10:00:00.5|{1.234,2.500}|{\"2024-01-01 10:00:00.987654\"}|{\"2024-01-01 10:00:00+00\"}," +
			"-1234.56|-9876543210.987654321|123456789012345678|2024-01-01 23:59:59.5|{NULL,-1.250}|{\"2024-01-01 10:00:00\",\"2024-01-01 10:00:00.4\"}|{NULL,\"2024-01-01 08:00:00+00\"}," +
			"0.001|12345678.123456789|-16777217|1969-12-31 23:59:59.999999|{1.050}|{\"1969-12-31 23:59:59.5\"}|{\"1969-12-31 23:59:59+00\"}," +
			"1.5|1.500000000|7|2024-01-01 00:00:00|{1.500,NULL}|{\"2024-01-01 10:00:00\"}|{NULL}",
		fitted: "1.5|1.5|7|2024-01-01|{1.5,NULL}|{\"2024-01-01 10:00:00\"}|{NULL}",
		rounded: "0.3|1234567890.1234567|1.6777216e+07|2024-01-01|{1.2,2.5}|{\"2024-01-01 10:00:01\"}|{\"2024-01-01 10:00:00\"}," +
			"-1234.6|-9876543210.987654|1.2345679e+17|2024-01-01|{NULL,-1.3}|{\"2024-01-01 10:00:00\",\"2024-01-01 10:00:00\"}|{NULL,\"2024-01-01 08:00:00\"}," +
			"0.0|12345678.12345679|-1.6777216e+07|1969-12-31|{1.1}|{\"1969-12-31 23:59:59\"}|{\"1969-12-31 23:59:59\"}," +
			"1.5|1.5|7|2024-01-01|{1.5,NULL}|{\"2024-01-01 10:00:00\"}|{NULL}",
		refused: []string{
			`column "share" of table "public.prices" from float8 to numeric(8,1), where 3 rows hold values ` + fewerDigits,
			`column "ratio" of table "public.prices" from numeric(20,9) to double precision, where 3 rows hold values ` + fewerSignificantDigits,
			`column "big" of table "public.prices" from int8 to real, where 3 rows hold values ` + fewerSignificantDigits,
			`column "at" of table "public.prices" from timestamp to date, where 3 rows hold values ` + noTimeOfDay,
			`column "readings" of table "public.prices" from numeric(8,3)[] to numeric(8,1)[], where 3 rows hold values ` + fewerDigits,
			`column "stamps" of table "public.prices" from timestamp(6) without time zone[] to timestamp(0)[], where 3 rows hold values ` + fewerDigits,
			`column "zoned" of table "public.prices" from timestamp with time zone[] to timestamp[], where 3 rows hold values ` + noZone,
		},
	},
	{
		name: "cockroachdb",
		server: server{engine: dbtarget.CockroachDB, create: `CREATE DATABASE "%[1]s"`,
			drop: []string{`DROP DATABASE IF EXISTS "%[1]s" CASCADE`}},
		table: "CREATE TABLE prices (id INT PRIMARY KEY, share FLOAT8, ratio DECIMAL(20,9), big INT8, at TIMESTAMP(6), " +
			"readings DECIMAL(8,3)[], zoned TIMESTAMPTZ[])",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, share DECIMAL(8,1), ratio FLOAT8, big FLOAT4, at DATE, readings DECIMAL(8,1)[], " +
			"zoned TIMESTAMP[]);\n",
		digits: "INSERT INTO prices VALUES " +
			"(1, 0.25, 1234567890.123456789, 16777217, '2024-01-01 10:00:00.5', ARRAY[1.234,2.5], ARRAY['2024-01-01 10:00:00+00']::TIMESTAMPTZ[]), " +
			"(2, -1234.56, -9876543210.987654321, 123456789012345678, '2024-01-01 23:59:59.5', ARRAY[NULL,-1.25], ARRAY[NULL,'2024-01-01 10:00:00+02']::TIMESTAMPTZ[]), " +
			"(3, 0.001, 12345678.123456789, -16777217, '1969-12-31 23:59:59.999999', ARRAY[1.05], ARRAY['1969-12-31 23:59:59+00']::TIMESTAMPTZ[]), " +
			"(4, 1.5, 1.5, 7, '2024-01-01 00:00:00', ARRAY[1.5,NULL], ARRAY[NULL]::TIMESTAMPTZ[])",
		fits: "INSERT INTO prices VALUES (4, 1.5, 1.5, 7, '2024-01-01 00:00:00', ARRAY[1.5,NULL], ARRAY[NULL]::TIMESTAMPTZ[])",
		readBack: "SELECT string_agg(concat_ws('|', share::STRING, ratio::STRING, big::STRING, at::STRING, readings::STRING, zoned::STRING), ',' " +
			"ORDER BY id) FROM prices",
		held:    "0.25|1234567890.123456789|16777217|2024-01-01 10:00:00.5|{1.234,2.500}|{\"2024-01-01 10:00:00+00\"},-1234.56|-9876543210.987654321|123456789012345678|2024-01-01 23:59:59.5|{NULL,-1.250}|{NULL,\"2024-01-01 08:00:00+00\"},0.001|12345678.123456789|-16777217|1969-12-31 23:59:59.999999|{1.050}|{\"1969-12-31 23:59:59+00\"},1.5|1.500000000|7|2024-01-01 00:00:00|{1.500,NULL}|{NULL}",
		fitted:  "1.5|1.5|7|2024-01-01|{1.5,NULL}|{NULL}",
		rounded: "0.3|1.2345678901234567e+09|1.6777217e+07|2024-01-01|{1.2,2.5}|{\"2024-01-01 10:00:00\"},-1234.6|-9.876543210987654e+09|1.2345678901234568e+17|2024-01-01|{NULL,-1.3}|{NULL,\"2024-01-01 08:00:00\"},0.0|1.234567812345679e+07|-1.6777217e+07|1969-12-31|{1.1}|{\"1969-12-31 23:59:59\"},1.5|1.5|7|2024-01-01|{1.5,NULL}|{NULL}",
		refused: []string{
			`column "share" of table "public.prices" from float8 to DECIMAL(8,1), where 3 rows hold values ` + fewerDigits,
			`column "at" of table "public.prices" from timestamp to DATE, where 3 rows hold values ` + noTimeOfDay,
			`column "big" of table "public.prices" from int8 to FLOAT4, where 1 row holds a value ` + fewerSignificantDigits,
			`column "ratio" of table "public.prices" from numeric(20,9) to FLOAT8, where 3 rows hold values ` + fewerSignificantDigits,
			`column "readings" of table "public.prices" from numeric(8,3)[] to DECIMAL(8,1)[], where 3 rows hold values ` + fewerDigits,
			`column "zoned" of table "public.prices" from timestamp with time zone[] to TIMESTAMP[], where 3 rows hold values ` + noZone,
		},
	},
	{
		name: "yugabytedb",
		server: server{engine: dbtarget.YugabyteDB, create: `CREATE DATABASE "%[1]s"`,
			drop: []string{`DROP DATABASE IF EXISTS "%[1]s" WITH (FORCE)`}},
		table: "CREATE TABLE prices (id int PRIMARY KEY, share double precision, ratio numeric(20,9), big bigint, at timestamp(6), " +
			"readings numeric(8,3)[], stamps timestamp(6)[], zoned timestamptz[])",
		desired: "CREATE TABLE prices (id int PRIMARY KEY, share numeric(8,1), ratio double precision, big real, at date, " +
			"readings numeric(8,1)[], stamps timestamp(0)[], zoned timestamp[]);\n",
		digits: "INSERT INTO prices VALUES " +
			"(1, 0.25, 1234567890.123456789, 16777217, '2024-01-01 10:00:00.5', '{1.234,2.5}', '{\"2024-01-01 10:00:00.987654\"}', '{\"2024-01-01 10:00:00+00\"}'), " +
			"(2, -1234.56, -9876543210.987654321, 123456789012345678, '2024-01-01 23:59:59.5', '{NULL,-1.25}', '{\"2024-01-01 10:00:00\",\"2024-01-01 10:00:00.4\"}', '{NULL,\"2024-01-01 10:00:00+02\"}'), " +
			"(3, 0.001, 12345678.123456789, -16777217, '1969-12-31 23:59:59.999999', '{1.05}', '{\"1969-12-31 23:59:59.5\"}', '{\"1969-12-31 23:59:59+00\"}'), " +
			"(4, 1.5, 1.5, 7, '2024-01-01 00:00:00', '{1.5,NULL}', '{\"2024-01-01 10:00:00\"}', '{NULL}')",
		fits: "INSERT INTO prices VALUES (4, 1.5, 1.5, 7, '2024-01-01 00:00:00', '{1.5,NULL}', '{\"2024-01-01 10:00:00\"}', '{NULL}')",
		readBack: "SELECT string_agg(concat_ws('|', share::text, ratio::text, big::text, at::text, readings::text, stamps::text, " +
			"zoned::text), ',' ORDER BY id) FROM prices",
		held:    "0.25|1234567890.123456789|16777217|2024-01-01 10:00:00.5|{1.234,2.500}|{\"2024-01-01 10:00:00.987654\"}|{\"2024-01-01 10:00:00+00\"},-1234.56|-9876543210.987654321|123456789012345678|2024-01-01 23:59:59.5|{NULL,-1.250}|{\"2024-01-01 10:00:00\",\"2024-01-01 10:00:00.4\"}|{NULL,\"2024-01-01 08:00:00+00\"},0.001|12345678.123456789|-16777217|1969-12-31 23:59:59.999999|{1.050}|{\"1969-12-31 23:59:59.5\"}|{\"1969-12-31 23:59:59+00\"},1.5|1.500000000|7|2024-01-01 00:00:00|{1.500,NULL}|{\"2024-01-01 10:00:00\"}|{NULL}",
		fitted:  "1.5|1.5|7|2024-01-01|{1.5,NULL}|{\"2024-01-01 10:00:00\"}|{NULL}",
		rounded: "0.3|1234567890.1234567|1.6777216e+07|2024-01-01|{1.2,2.5}|{\"2024-01-01 10:00:01\"}|{\"2024-01-01 10:00:00\"},-1234.6|-9876543210.987654|1.2345679e+17|2024-01-01|{NULL,-1.3}|{\"2024-01-01 10:00:00\",\"2024-01-01 10:00:00\"}|{NULL,\"2024-01-01 08:00:00\"},0.0|12345678.12345679|-1.6777216e+07|1969-12-31|{1.1}|{\"1969-12-31 23:59:59\"}|{\"1969-12-31 23:59:59\"},1.5|1.5|7|2024-01-01|{1.5,NULL}|{\"2024-01-01 10:00:00\"}|{NULL}",
		refused: []string{
			`column "share" of table "public.prices" from float8 to numeric(8,1), where 3 rows hold values ` + fewerDigits,
			`column "at" of table "public.prices" from timestamp to date, where 3 rows hold values ` + noTimeOfDay,
			`column "big" of table "public.prices" from int8 to real, where 3 rows hold values ` + fewerSignificantDigits,
			`column "ratio" of table "public.prices" from numeric(20,9) to double precision, where 3 rows hold values ` + fewerSignificantDigits,
			`column "readings" of table "public.prices" from numeric(8,3)[] to numeric(8,1)[], where 3 rows hold values ` + fewerDigits,
			`column "stamps" of table "public.prices" from timestamp(6) without time zone[] to timestamp(0)[], where 3 rows hold values ` + fewerDigits,
			`column "zoned" of table "public.prices" from timestamp with time zone[] to timestamp[], where 3 rows hold values ` + noZone,
		},
	},
	{
		name:    "mysql",
		server:  server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, share DOUBLE, ratio DECIMAL(20,9), big BIGINT, at DATETIME(6))",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, share DECIMAL(8,1), ratio DOUBLE, big FLOAT, at DATE);\n",
		digits: "INSERT INTO prices VALUES (1, 0.25, 1234567890.123456789, 16777217, '2024-01-01 10:00:00.5'), " +
			"(2, -1234.56, -9876543210.987654321, 123456789012345678, '2024-01-01 23:59:59.5'), " +
			"(3, 0.001, 12345678.123456789, -16777217, '1969-12-31 23:59:59.999999'), (4, 1.5, 1.5, 7, '2024-01-01 00:00:00')",
		fits:     "INSERT INTO prices VALUES (4, 1.5, 1.5, 7, '2024-01-01 00:00:00')",
		readBack: "SELECT GROUP_CONCAT(CONCAT_WS('|', share, ratio, big, at) ORDER BY id SEPARATOR ',') FROM prices",
		held:     "0.25|1234567890.123456789|16777217|2024-01-01 10:00:00.500000,-1234.56|-9876543210.987654321|123456789012345678|2024-01-01 23:59:59.500000,0.001|12345678.123456789|-16777217|1969-12-31 23:59:59.999999,1.5|1.500000000|7|2024-01-01 00:00:00.000000",
		fitted:   "1.5|1.5|7|2024-01-01",
		rounded:  "0.3|1234567890.1234567|16777200|2024-01-01,-1234.6|-9876543210.987654|1.23457e17|2024-01-02,0.0|12345678.12345679|-16777200|1970-01-01,1.5|1.5|7|2024-01-01",
		refused: []string{
			`column "share" of table "prices" from double to DECIMAL(8,1), where 3 rows hold values ` + fewerDigits,
			`column "at" of table "prices" from datetime(6) to DATE, where 3 rows hold values ` + noTimeOfDay,
			`column "big" of table "prices" from bigint to FLOAT, where 3 rows hold values ` + fewerSignificantDigits,
			`column "ratio" of table "prices" from decimal(20,9) to DOUBLE, where 3 rows hold values ` + fewerSignificantDigits,
		},
	},
	{
		name:    "mariadb",
		server:  server{engine: dbtarget.MariaDBAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, share DOUBLE, ratio DECIMAL(20,9), big BIGINT, at DATETIME(6))",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, share DECIMAL(8,1), ratio DOUBLE, big FLOAT, at DATE);\n",
		digits: "INSERT INTO prices VALUES (1, 0.25, 1234567890.123456789, 16777217, '2024-01-01 10:00:00.5'), " +
			"(2, -1234.56, -9876543210.987654321, 123456789012345678, '2024-01-01 23:59:59.5'), " +
			"(3, 0.001, 12345678.123456789, -16777217, '1969-12-31 23:59:59.999999'), (4, 1.5, 1.5, 7, '2024-01-01 00:00:00')",
		fits:     "INSERT INTO prices VALUES (4, 1.5, 1.5, 7, '2024-01-01 00:00:00')",
		readBack: "SELECT GROUP_CONCAT(CONCAT_WS('|', share, ratio, big, at) ORDER BY id SEPARATOR ',') FROM prices",
		held:     "0.25|1234567890.123456789|16777217|2024-01-01 10:00:00.500000,-1234.56|-9876543210.987654321|123456789012345678|2024-01-01 23:59:59.500000,0.001|12345678.123456789|-16777217|1969-12-31 23:59:59.999999,1.5|1.500000000|7|2024-01-01 00:00:00.000000",
		fitted:   "1.5|1.5|7|2024-01-01",
		rounded:  "0.3|1234567890.1234567|16777200|2024-01-01,-1234.6|-9876543210.987654|1.23457e17|2024-01-01,0.0|12345678.12345679|-16777200|1969-12-31,1.5|1.5|7|2024-01-01",
		refused: []string{
			`column "share" of table "prices" from double to DECIMAL(8,1), where 3 rows hold values ` + fewerDigits,
			`column "at" of table "prices" from datetime(6) to DATE, where 3 rows hold values ` + noTimeOfDay,
			`column "big" of table "prices" from bigint(20) to FLOAT, where 3 rows hold values ` + fewerSignificantDigits,
			`column "ratio" of table "prices" from decimal(20,9) to DOUBLE, where 3 rows hold values ` + fewerSignificantDigits,
		},
	},
	{
		name:    "sqlserver",
		server:  sqlServerServer,
		table:   "CREATE TABLE prices (id INT PRIMARY KEY, share FLOAT, ratio DECIMAL(20,9), big BIGINT, cash MONEY, at DATETIME2(7))",
		desired: "CREATE TABLE prices (id INT PRIMARY KEY, share DECIMAL(8,1), ratio FLOAT, big REAL, cash REAL, at DATE);\n",
		digits: "INSERT INTO prices VALUES (1, 0.25, 1234567890.123456789, 16777217, 922337203685477.5807, '2024-01-01 10:00:00.5'), " +
			"(2, -1234.56, -9876543210.987654321, 123456789012345678, 12.3456, '2024-01-01 23:59:59.9999999'), " +
			"(3, 0.001, 12345678.123456789, -16777217, -98765.4321, '1969-12-31 23:59:59.9999999'), " +
			"(4, 1.5, 1.5, 7, 5, '2024-01-01 00:00:00')",
		fits: "INSERT INTO prices VALUES (4, 1.5, 1.5, 7, 5, '2024-01-01 00:00:00')",
		readBack: "SELECT STRING_AGG(CONCAT_WS('|', CONVERT(varchar(60), share, 3), CONVERT(varchar(60), ratio, 3), CONVERT(varchar(60), big, 3), " +
			"CONVERT(varchar(60), cash, 3), CONVERT(varchar(40), at, 121)), ',') WITHIN GROUP (ORDER BY id) FROM prices",
		held:    "2.5000000000000000e-001|1234567890.123456789|16777217|922,337,203,685,477.58|2024-01-01 10:00:00.5000000,-1.2345599999999999e+003|-9876543210.987654321|123456789012345678|12.35|2024-01-01 23:59:59.9999999,1.0000000000000000e-003|12345678.123456789|-16777217|-98,765.43|1969-12-31 23:59:59.9999999,1.5000000000000000e+000|1.500000000|7|5.00|2024-01-01 00:00:00.0000000",
		fitted:  "1.5|1.5000000000000000e+000|7.0000000000000000e+000|5.0000000000000000e+000|2024-01-01",
		rounded: "0.3|1.2345678901234567e+009|1.6777216000000000e+007|9.2233718038528000e+014|2024-01-01,-1234.6|-9.8765432109876537e+009|1.2345679051908710e+017|1.2345600128173828e+001|2024-01-01,0.0|1.2345678123456789e+007|-1.6777216000000000e+007|-9.8765429687500000e+004|1969-12-31,1.5|1.5000000000000000e+000|7.0000000000000000e+000|5.0000000000000000e+000|2024-01-01",
		refused: []string{
			`column "share" of table "prices" from FLOAT to DECIMAL(8,1), where 3 rows hold values ` + fewerDigits,
			`column "at" of table "prices" from DATETIME2 to DATE, where 3 rows hold values ` + noTimeOfDay,
			`column "big" of table "prices" from BIGINT to REAL, where 3 rows hold values ` + fewerSignificantDigits,
			`column "cash" of table "prices" from MONEY to REAL, where 2 rows hold values ` + fewerSignificantDigits,
			`column "ratio" of table "prices" from DECIMAL(20,9) to FLOAT, where 2 rows hold values ` + fewerSignificantDigits,
		},
	},
	{
		name:   "clickhouse",
		server: server{engine: dbtarget.ClickHouse, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s` SYNC"}},
		table: "CREATE TABLE prices (id Int32, share Float64, ratio Decimal(20, 9), big Int64, at DateTime64(6), " +
			"maybe Nullable(Float64), part Nullable(Decimal(20, 9)), day Nullable(DateTime64(6)), " +
			"amounts Array(Nullable(Decimal(8, 3))), grid Array(Array(Decimal(8, 3))), quotes Map(String, Nullable(Decimal(8, 3))), " +
			"pair Tuple(a Decimal(8, 3), b String)) ENGINE = MergeTree ORDER BY id",
		desired: "CREATE TABLE prices (id Int32, share Decimal(8, 1), ratio Float64, big Float32, at Date, " +
			"maybe Nullable(Decimal(8, 1)), part Nullable(Float64), day Nullable(Date), " +
			"amounts Array(Nullable(Decimal(8, 1))), grid Array(Array(Decimal(8, 1))), quotes Map(String, Nullable(Decimal(8, 1))), " +
			"pair Tuple(a Decimal(8, 1), b String)) ENGINE = MergeTree ORDER BY id;\n",
		digits: "INSERT INTO prices VALUES " +
			"(1, 0.25, 1234567890.123456789, 16777217, '2024-01-01 10:00:00.5', 0.25, 1234567890.123456789, '2024-01-01 10:00:00.5', " +
			"[1234.567, NULL], [[1.25]], {'a': 1234.567, 'b': NULL}, (1.234, 'x')), " +
			"(2, -1234.56, -9876543210.987654321, 123456789012345678, '2024-01-01 23:59:59.5', NULL, NULL, NULL, [], [], {}, (2, 'y')), " +
			"(3, 0.001, 12345678.123456789, -16777217, '1969-12-31 23:59:59.5', 0.001, 12345678.123456789, '2024-01-02 12:00:00', " +
			"[0.001], [[], [2.555]], {'c': 0.001}, (0.001, 'w')), " +
			"(4, 1.5, 1.5, 7, '2024-01-01 00:00:00', 1.5, 1.5, '2024-01-01 00:00:00', [1.5, NULL], [[1.5]], {'a': 1.5, 'b': NULL}, " +
			"(1.5, 'z'))",
		fits: "INSERT INTO prices VALUES (4, 1.5, 1.5, 7, '2024-01-01 00:00:00', 1.5, 1.5, '2024-01-01 00:00:00', [1.5, NULL], [[1.5]], " +
			"{'a': 1.5, 'b': NULL}, (1.5, 'z'))",
		readBack: "SELECT arrayStringConcat(groupArray(concat(toString(share), '|', toString(ratio), '|', toString(big), '|', toString(at), '|', " +
			"ifNull(toString(maybe), 'NULL'), '|', ifNull(toString(part), 'NULL'), '|', ifNull(toString(day), 'NULL'), '|', " +
			"toString(amounts), '|', toString(grid), '|', toString(quotes), '|', toString(pair))), ',') " +
			"FROM (SELECT * FROM prices ORDER BY id)",
		held: "0.25|1234567890.123456789|16777217|2024-01-01 10:00:00.500000|0.25|1234567890.123456789|2024-01-01 10:00:00.500000|" +
			"[1234.567,NULL]|[[1.25]]|{'a':1234.567,'b':NULL}|(1.234,'x')," +
			"-1234.56|-9876543210.987654321|123456789012345678|2024-01-01 23:59:59.500000|NULL|NULL|NULL|[]|[]|{}|(2,'y')," +
			"0.001|12345678.123456789|-16777217|1969-12-31 23:59:59.500000|0.001|12345678.123456789|2024-01-02 12:00:00.000000|" +
			"[0.001]|[[],[2.555]]|{'c':0.001}|(0.001,'w')," +
			"1.5|1.5|7|2024-01-01 00:00:00.000000|1.5|1.5|2024-01-01 00:00:00.000000|[1.5,NULL]|[[1.5]]|{'a':1.5,'b':NULL}|(1.5,'z')",
		fitted: "1.5|1.5|7|2024-01-01|1.5|1.5|2024-01-01|[1.5,NULL]|[[1.5]]|{'a':1.5,'b':NULL}|(1.5,'z')",
		rounded: "0.2|1234567890.1234567|16777216|2024-01-01|0.2|1234567890.1234567|2024-01-01|[1234.5,NULL]|[[1.2]]|" +
			"{'a':1234.5,'b':NULL}|(1.2,'x')," +
			"-1234.5|-9876543210.987656|123456790000000000|2024-01-01|NULL|NULL|NULL|[]|[]|{}|(2,'y')," +
			"0|12345678.123456787|-16777216|2149-06-06|0|12345678.123456787|2024-01-02|[0]|[[],[2.5]]|{'c':0}|(0,'w')," +
			"1.5|1.5|7|2024-01-01|1.5|1.5|2024-01-01|[1.5,NULL]|[[1.5]]|{'a':1.5,'b':NULL}|(1.5,'z')",
		refused: []string{
			`column "share" of table "prices" from Float64 to Decimal(8, 1), where 3 rows hold values ` + fewerDigits,
			`column "at" of table "prices" from DateTime64(6) to Date, where 3 rows hold values ` + noTimeOfDay,
			`column "big" of table "prices" from Int64 to Float32, where 3 rows hold values ` + fewerSignificantDigits,
			`column "ratio" of table "prices" from Decimal(20, 9) to Float64, where 3 rows hold values ` + fewerSignificantDigits,
			`column "maybe" of table "prices" from Float64 to Decimal(8, 1), where 2 rows hold values ` + fewerDigits,
			`column "part" of table "prices" from Decimal(20, 9) to Float64, where 2 rows hold values ` + fewerSignificantDigits,
			`column "day" of table "prices" from DateTime64(6) to Date, where 2 rows hold values ` + noTimeOfDay,
			`column "amounts" of table "prices" from Array(Nullable(Decimal(8, 3))) to Array(Nullable(Decimal(8, 1))), where 2 rows hold values ` + fewerDigits,
			`column "grid" of table "prices" from Array(Array(Decimal(8, 3))) to Array(Array(Decimal(8, 1))), where 2 rows hold values ` + fewerDigits,
			`column "quotes" of table "prices" from Map(String, Nullable(Decimal(8, 3))) to Map(String, Nullable(Decimal(8, 1))), ` +
				`where 2 rows hold values ` + fewerDigits,
			`column "pair" of table "prices" from Tuple(a Decimal(8, 3), b String) to Tuple(a Decimal(8, 1), b String), ` +
				`where 2 rows hold values ` + fewerDigits,
		},
	},
}

// TestSchemaApplyRefusesAnotherKindOfLossE2E applies the change over rows the
// new types change. The run names each such column with the types, the rows
// that would change and what the change takes from them, exits 2, and every
// value reads back as it was.
func TestSchemaApplyRefusesAnotherKindOfLossE2E(t *testing.T) {
	for _, engine := range lossEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.digits)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, lossRefusal)
			for _, column := range engine.refused {
				c.Assert(applied.Stderr, qt.Contains, column)
			}
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.held)
		})
	}
}

// TestSchemaApplyChangesValuesEveryTypeKeepsE2E is the control: over a row
// each new type keeps, the same change applies, and the values read back
// unchanged under the new types.
func TestSchemaApplyChangesValuesEveryTypeKeepsE2E(t *testing.T) {
	for _, engine := range lossEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.fits)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.fitted)
		})
	}
}

// TestSchemaApplyChangesValuesOnRequestE2E asks for the change with
// --allow-value-rounding. The run warns of each column with what the change
// takes from its values, applies, and the values read back as the server
// stored them.
func TestSchemaApplyChangesValuesOnRequestE2E(t *testing.T) {
	for _, engine := range lossEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.digits)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired),
				"--auto-approve", "--allow-value-rounding")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, "which keeps fewer significant digits, without a scan of the values the table holds")
			c.Assert(applied.Stderr, qt.Contains, "which removes the time of day, without a scan of the values the table holds")
			c.Assert(applied.Stderr, qt.Contains, "which keeps fewer digits after the point, without a scan of the values the table holds")
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.rounded)
		})
	}
}

// TestMigrationsUpRefusesAnotherKindOfLossInsertedAfterGenerationE2E generates
// the file while no row would change, and inserts the rows the new types change
// before applying it. The file carries a check for each column, which reads the
// values back in the type the column holds; the run refuses and every value
// reads back as it was. Asked with --allow-value-rounding, the same file
// applies and the values read back as the server stored them.
func TestMigrationsUpRefusesAnotherKindOfLossInsertedAfterGenerationE2E(t *testing.T) {
	for _, engine := range lossEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.fits)
			dir, text := generated(c, engine, target)
			holdDigits(c, engine, target)

			refused := up(c, target, dir)
			held := read(c, target, engine.readBack)
			allowed := up(c, target, dir, "--allow-value-rounding")

			c.Assert(strings.Count(text, "-- +ptah check kind="), qt.Equals, len(engine.refused), qt.Commentf("%s", text))
			c.Assert(refused.ExitCode, qt.Equals, 2, outcome(refused))
			c.Assert(refused.Stderr, qt.Contains, checkRefusal)
			c.Assert(held, qt.Equals, engine.held)
			c.Assert(allowed.ExitCode, qt.Equals, 0, outcome(allowed))
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.rounded)
		})
	}
}

// TestSchemaApplyPlanReadsAnotherKindOfLossAgainE2E saves a plan while no row
// would change, and inserts the rows the new types change before applying it.
// The apply reads the rows again with the condition the saved types select,
// refuses, and every value reads back as it was.
func TestSchemaApplyPlanReadsAnotherKindOfLossAgainE2E(t *testing.T) {
	for _, engine := range lossEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.fits)
			plan := filepath.Join(c.TempDir(), "loss.plan.json")
			planned := ptah(c, "schema", "plan", "--db-url", target, "--schema-file", schemaFile(c, engine.desired),
				"--save", "--output", plan)
			c.Assert(planned.ExitCode, qt.Equals, 0, outcome(planned))
			holdDigits(c, engine, target)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--plan", plan, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, lossRefusal)
			c.Assert(applied.Stderr, qt.Contains, "The plan found no such value when it read the table")
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.held)
		})
	}
}

// TestCompatSchemaApplyRefusesAnotherKindOfLossE2E is the refusal through
// `ptah-compat schema apply`, which exits 1 as the community binary exits on an
// error, and the change through PTAH_ALLOW_VALUE_ROUNDING=1, after which the
// values read back as the server stored them.
func TestCompatSchemaApplyRefusesAnotherKindOfLossE2E(t *testing.T) {
	c := qt.New(t)
	engine := lossEngines[0]
	target := engine.server.scratch(c, engine.table, engine.digits)
	dev := engine.server.scratch(c)
	args := []string{"schema", "apply", "-u", target, "--to", "file://" + filepath.ToSlash(schemaFile(c, engine.desired)),
		"--dev-url", dev, "--auto-approve"}

	refused := compat(c, nil, args...)
	held := read(c, target, engine.readBack)
	allowed := compat(c, []string{"PTAH_ALLOW_VALUE_ROUNDING=1"}, args...)

	c.Assert(refused.ExitCode, qt.Equals, 1, outcome(refused))
	c.Assert(refused.Stderr, qt.Contains, lossRefusal)
	c.Assert(refused.Stderr, qt.Contains, engine.refused[0])
	c.Assert(refused.Stderr, qt.Contains, "PTAH_ALLOW_VALUE_ROUNDING=1")
	c.Assert(held, qt.Equals, engine.held)
	c.Assert(allowed.ExitCode, qt.Equals, 0, outcome(allowed))
	c.Assert(read(c, target, engine.readBack), qt.Equals, engine.rounded)
}

// widenedLossHistory writes an Atlas-format directory that creates events with a
// date, an array of one digit after the point and a decimal of three, and then
// widens them to a timestamp, an array of three digits and a float, with no down
// file, applies it through the surface, and inserts a row the narrower types
// change. It returns the target and the directory.
func widenedLossHistory(c *qt.C, surface derivedSurface) (target, dir string) {
	c.Helper()
	dir = c.TempDir()
	root, err := os.OpenRoot(dir)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(root.Close(), qt.IsNil) })
	c.Assert(root.WriteFile("20240101000001_create_events.sql",
		[]byte("CREATE TABLE events (id int PRIMARY KEY, day date, readings numeric(8,1)[], share numeric(6,3));\n"),
		0o600), qt.IsNil)
	c.Assert(root.WriteFile("20240101000002_widen_events.sql",
		[]byte("ALTER TABLE events ALTER COLUMN day TYPE timestamp(6), ALTER COLUMN readings TYPE numeric(8,3)[], "+
			"ALTER COLUMN share TYPE double precision;\n"),
		0o600), qt.IsNil)
	hashRollbackDirectory(c, dir)
	target = postgresServer.scratch(c)
	applied := surface.run(c, target, dir, "", surface.apply, nil)
	c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
	run(c, target, "INSERT INTO events VALUES (1, '2024-01-01 10:30:00', '{1.234,NULL}', 0.12345)")
	return target, dir
}

// TestMigrationsDownPlanRefusesAnotherKindOfLossE2E derives the rollback of a
// date widened to a timestamp, an array widened to more digits and a decimal
// widened to a float, over a row written since. The derived ALTER would drop the
// time of day, round the element and round the float, so the command refuses
// before any statement runs, and the columns keep their types and the row its
// values.
func TestMigrationsDownPlanRefusesAnotherKindOfLossE2E(t *testing.T) {
	const events = "SELECT concat_ws('|', day::text, readings::text, share::text) FROM events"
	for _, surface := range derivedSurfaces {
		t.Run(surface.name, func(t *testing.T) {
			c := qt.New(t)
			target, dir := widenedLossHistory(c, surface)
			shadow := postgresServer.scratch(c)

			result := surface.run(c, target, dir, shadow, slices.Concat(surface.rollbackSurface.down, surface.plan), nil)

			c.Assert(result.ExitCode, qt.Equals, surface.failure, outcome(result))
			c.Assert(result.Stderr, qt.Contains, lossRefusal)
			c.Assert(result.Stderr, qt.Contains, `column "day" of table "public.events" from timestamp to date, `+
				`where 1 row holds a value `+noTimeOfDay)
			c.Assert(result.Stderr, qt.Contains, `column "readings" of table "public.events" from numeric(8,3)[] to `+
				`numeric(8,1)[], where 1 row holds a value `+fewerDigits)
			c.Assert(result.Stderr, qt.Contains, `column "share" of table "public.events" from float8 to NUMERIC(6,3), `+
				`where 1 row holds a value `+fewerDigits)
			c.Assert(result.Stdout, qt.Not(qt.Contains), "Derived rollback plan")
			c.Assert(read(c, target, events), qt.Equals, "2024-01-01 10:30:00|{1.234,NULL}|0.12345")
		})
	}
}

// TestSchemaApplyReadsAWrappedTypeFromThePlanStatementsClickHouseE2E saves a
// plan while no row would change, removes its rounding records and inserts the
// rows the new types change. The apply reads the plan's statements against the
// types the catalog holds, so a Nullable column reaches the scan as
// Nullable(Float64) under Nullable(Decimal(8, 1)), and each value is read back
// in the type Nullable wraps. The apply refuses, names each column, and every
// value reads back as it was. Read back in the wrapper itself, the condition
// is no statement the server takes, and the apply fails without naming a
// column.
func TestSchemaApplyReadsAWrappedTypeFromThePlanStatementsClickHouseE2E(t *testing.T) {
	c := qt.New(t)
	engine := lossEngineNamed(c, "clickhouse")
	target := engine.server.scratch(c, engine.table, engine.fits)
	plan := planOf(c, engine, target)
	dropKey(c, plan, "roundings")
	holdDigits(c, engine, target)

	applied := ptah(c, "schema", "apply", "--db-url", target, "--plan", plan, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
	c.Assert(applied.Stderr, qt.Contains, lossRefusal)
	for _, refused := range engine.refused {
		column, _, _ := strings.Cut(refused, " from ")
		c.Assert(applied.Stderr, qt.Contains, column)
	}
	c.Assert(read(c, target, engine.readBack), qt.Equals, engine.held)
}

// TestSchemaApplyRefusesAChangeInsideAClickHouseVariantE2E applies a schema
// that lowers the scale of a type a Variant holds, over a row of that type. No
// condition reads the values of a Variant: measured on 26.11, the server
// refuses to cast one to a Variant of other types, so the round trip fails. The
// apply refuses, names the column, and the value reads back as it was. Read as
// a change that keeps every value, the plan ran its MODIFY COLUMN, which the
// server refused part of the way through a mutation.
func TestSchemaApplyRefusesAChangeInsideAClickHouseVariantE2E(t *testing.T) {
	c := qt.New(t)
	target := lossEngineNamed(c, "clickhouse").server.scratch(c,
		"CREATE TABLE prices (id Int32, either Variant(Decimal(8, 3), String)) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO prices VALUES (1, CAST(1234.567 AS Decimal(8, 3)))")
	schema := schemaFile(c,
		"CREATE TABLE prices (id Int32, either Variant(Decimal(8, 1), String)) ENGINE = MergeTree ORDER BY id;\n")

	applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, outcome(applied))
	c.Assert(applied.Stderr, qt.Contains, `read the values of column "either" of table "prices": dialect "clickhouse" reads `+
		`no value of such a change`)
	c.Assert(read(c, target, "SELECT toString(either) FROM prices"), qt.Equals, "1234.567")
}

// lossEngineNamed is the engine of lossEngines with the name.
func lossEngineNamed(c *qt.C, name string) roundingEngine {
	c.Helper()
	at := slices.IndexFunc(lossEngines, func(engine roundingEngine) bool { return engine.name == name })
	c.Assert(at, qt.Not(qt.Equals), -1, qt.Commentf("no loss engine %q", name))
	return lossEngines[at]
}

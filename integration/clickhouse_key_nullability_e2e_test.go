//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// receiptsTable sorts by expressions that read nullable columns through
// ifNull and in the condition of if, which ClickHouse accepts without
// allow_nullable_key. Every column the key reads is marked is_in_primary_key
// in system.columns, the nullable ones too.
const receiptsTable = "CREATE TABLE receipts (`partition` Int32, `offset` Int64, `date` Nullable(Date), " +
	"`register` Nullable(String), `shift` Nullable(Int32)) ENGINE = MergeTree " +
	"ORDER BY (partition, ifNull(date, toDate('1970-01-01')), ifNull(register, ''), if(shift > 0, 1, 0), offset)"

// TestClickHouseInspectedKeyNullabilityE2E reads a table whose sorting key
// reads nullable columns inside ifNull, writes it as HCL with schema inspect,
// and compares the document with the table it came from. A key column read
// inside an expression keeps the nullability the server reports, and a raw
// Nullable(T) type holds NULL with or without null = true, so neither schema
// compare nor schema drift reports a difference (stokaro/ptah#6954,
// stokaro/ptah#7002).
func TestClickHouseInspectedKeyNullabilityE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	_, err := connectDevDialect(c, database).ExecContext(c.Context(), receiptsTable)
	c.Assert(err, qt.IsNil)
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database)
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "type = sql(\"Nullable(Date)\")\n    null = true\n")
	withoutNull := strings.ReplaceAll(inspected.Stdout, "\n    null = true\n", "\n")

	for _, test := range []struct {
		name     string
		document string
	}{
		{name: "as schema inspect writes it", document: inspected.Stdout},
		{name: "raw Nullable types without null = true", document: withoutNull},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			file := filepath.Join(c.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(file, []byte(test.document), 0o600), qt.IsNil)

			compared := runPtahIn(c, "schema", "compare", "--schema-file", file, "--db-url", database)
			drift := runPtahIn(c, "schema", "drift", "--schema-file", file, "--db-url", database)

			c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
			c.Assert(compared.Stdout, qt.Contains, "No schema differences detected.", historyComment(compared))
			c.Assert(drift.ExitCode, qt.Equals, 0, historyComment(drift))
			c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
		})
	}
}

// TestClickHouseDeclaredKeyNullabilityE2E applies a declaration whose nullable
// column the key accepts, twice, and reads the column the server created. The
// first apply creates the column Nullable, and the second plans nothing: a
// comparison that held every key column NOT NULL plans the column again on
// every apply and refuses the plan as a storage rewrite. Each key is one the
// server accepts, so a key Ptah refuses fails the first apply: IS NULL tests
// the whole expression before it, and a hash of an array that holds NULL holds
// none.
func TestClickHouseDeclaredKeyNullabilityE2E(t *testing.T) {
	for _, test := range []struct {
		name   string
		schema string
	}{
		{
			name:   "inside ifNull",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, ifNull(d, toDate('1970-01-01')));\n",
		},
		{
			name:   "in the condition of if",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, if(d > toDate('2000-01-01'), 1, 0));\n",
		},
		{
			name:   "in a CASE condition",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, CASE WHEN d > toDate('2000-01-01') THEN 1 ELSE 0 END);\n",
		},
		{
			name:   "under a cast to a type that is not Nullable",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, CAST(d, 'Date'));\n",
		},
		{
			name:   "in a NULL-safe comparison",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, d <=> toDate('2000-01-01'));\n",
		},
		{
			name:   "under a cast written with ::",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, d::Date);\n",
		},
		{
			name:   "under a cast written with AS",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, CAST(d AS Date));\n",
		},
		{
			name:   "in IS NOT DISTINCT FROM",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, d IS NOT DISTINCT FROM toDate('2000-01-01'));\n",
		},
		{
			name:   "under IS NULL after arithmetic",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, toYYYYMM(d) + 1 IS NULL);\n",
		},
		{
			name:   "beside a hash of an array that holds NULL",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date), arr Array(Nullable(Int32))) ENGINE = MergeTree ORDER BY (id, cityHash64(arr), d IS NULL);\n",
		},
		{
			name:   "an element of its own with allow_nullable_key",
			schema: "CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, d) SETTINGS allow_nullable_key = 1;\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(test.schema), 0o600), qt.IsNil)
			apply := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

			created := runPtahIn(c, apply...)
			again := runPtahIn(c, apply...)

			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			reads := []string{"SELECT concat(name, ' ', type, ' ', toString(is_in_primary_key)) FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name IN ('id', 'd')"}
			c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{{"d Nullable(Date) 1", "id Int32 1"}})
		})
	}
}

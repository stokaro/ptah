//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dbtarget"
)

// scriptLoopKeyCase is one keyset column of one engine: the statements that
// create and fill its table, and the queries that walk it one row per page.
type scriptLoopKeyCase struct {
	name   string
	engine dbtarget.Engine
	// options is appended to the database URL, such as a driver setting.
	options string
	// column is the key column's type, and declared the cursor's.
	column   string
	declared string
	// table is what follows the column list, such as a ClickHouse engine.
	table string
	// values are the rows' keys as SQL literals.
	values []string
	// first, next and remove are the statements, each with %s for the table.
	first  string
	next   string
	remove string
}

// TestCompatScriptLoopBindsEachValueAsStoredE2E walks a table through
// ptah-compat, one row per page, deleting the row its cursor names. A cursor
// bound as another value than the row holds leaves rows behind, walks a page
// again until the batch limit, or fails in the server, and each row of this
// table is a type where it can (stokaro/ptah#8402).
func TestCompatScriptLoopBindsEachValueAsStoredE2E(t *testing.T) {
	const (
		pgFirst  = "SELECT k FROM %s ORDER BY k LIMIT 1"
		pgNext   = "SELECT k FROM %s WHERE k > $1 ORDER BY k LIMIT 1"
		pgDelete = "DELETE FROM %s WHERE k = $1"
		myFirst  = "SELECT k FROM %s ORDER BY k LIMIT 1"
		myNext   = "SELECT k FROM %s WHERE k > ? ORDER BY k LIMIT 1"
		myDelete = "DELETE FROM %s WHERE k = ?"
		msFirst  = "SELECT TOP 1 k FROM %s ORDER BY k"
		msNext   = "SELECT TOP 1 k FROM %s WHERE k > @p1 ORDER BY k"
		msDelete = "DELETE FROM %s WHERE k = @p1"
		oraFirst = "SELECT k FROM %s ORDER BY k FETCH FIRST 1 ROWS ONLY"
		oraNext  = "SELECT k FROM %s WHERE k > :1 ORDER BY k FETCH FIRST 1 ROWS ONLY"
		oraDel   = "DELETE FROM %s WHERE k = :1"
		chTree   = "ENGINE = MergeTree ORDER BY k"
	)
	tests := []scriptLoopKeyCase{
		{
			name: "postgres_numeric", engine: dbtarget.PostgreSQL, column: "numeric(30,4)", declared: "number",
			values: []string{"12345678901234567.0001", "12345678901234567.0002", "12345678901234567.0003", "12345678901234568"},
			first:  pgFirst, next: pgNext, remove: pgDelete,
		},
		{
			name: "postgres_decomposed_text", engine: dbtarget.PostgreSQL, column: "text", declared: "string",
			values: []string{`U&'e\0301'`, `U&'e\0301' || '2'`, "'f'"},
			first:  pgFirst, next: pgNext, remove: pgDelete,
		},
		{
			name: "postgres_timestamptz", engine: dbtarget.PostgreSQL, column: "timestamptz", declared: "string",
			values: []string{"'2024-01-01 01:00:00.000001+02'", "'2024-01-01 01:00:00.000002+02'"},
			first:  pgFirst, next: pgNext, remove: pgDelete,
		},
		{
			name: "mysql_unsigned_bigint", engine: dbtarget.MySQL, column: "BIGINT UNSIGNED", declared: "int",
			values: []string{"18446744073709551001", "18446744073709551002", "18446744073709551003"},
			first:  myFirst, next: myNext, remove: myDelete,
		},
		{
			name: "mysql_decimal", engine: dbtarget.MySQL, column: "DECIMAL(20,0)", declared: "number",
			values: []string{"12345678901234567001", "12345678901234567002"},
			first:  myFirst, next: myNext, remove: myDelete,
		},
		{
			name: "mysql_float", engine: dbtarget.MySQL, column: "FLOAT", declared: "number",
			values: []string{"1.2345678", "1.2345679"},
			first:  myFirst, next: myNext, remove: myDelete,
		},
		{
			name: "mysql_bit", engine: dbtarget.MySQL, column: "BIT(10)", declared: "int",
			values: []string{"b'0101010101'", "b'1010101010'"},
			first:  myFirst, next: myNext, remove: myDelete,
		},
		{
			name: "mysql_datetime_parsed", engine: dbtarget.MySQL, options: "parseTime=true",
			column: "DATETIME(6)", declared: "string",
			values: []string{"'2024-01-01 01:00:00.000001'", "'2024-01-01 01:00:00.000002'"},
			first:  myFirst, next: myNext, remove: myDelete,
		},
		{
			name: "mariadb_unsigned_bigint", engine: dbtarget.MariaDB, column: "BIGINT UNSIGNED", declared: "int",
			values: []string{"18446744073709551001", "18446744073709551002"},
			first:  myFirst, next: myNext, remove: myDelete,
		},
		{
			name: "mariadb_float", engine: dbtarget.MariaDB, column: "FLOAT", declared: "number",
			values: []string{"1.2345678", "1.2345679"},
			first:  myFirst, next: myNext, remove: myDelete,
		},
		{
			name: "clickhouse_datetime64", engine: dbtarget.ClickHouse, column: "DateTime64(9, 'Asia/Tokyo')",
			declared: "string", table: chTree,
			values: []string{"'2024-01-01 01:00:00.000000001'", "'2024-01-01 01:00:00.000000002'"},
			first:  myFirst, next: myNext, remove: myDelete,
		},
		{
			name: "clickhouse_uint64", engine: dbtarget.ClickHouse, column: "UInt64", declared: "int", table: chTree,
			values: []string{"18446744073709551001", "18446744073709551002"},
			first:  myFirst, next: myNext, remove: myDelete,
		},
		{
			name: "sqlserver_datetime", engine: dbtarget.SQLServer, column: "datetime", declared: "string",
			values: []string{"'2024-01-01T01:00:00.003'", "'2024-01-01T01:00:00.007'"},
			first:  msFirst, next: msNext, remove: msDelete,
		},
		{
			name: "sqlserver_decimal", engine: dbtarget.SQLServer, column: "decimal(30,4)", declared: "number",
			values: []string{"12345678901234567.0001", "12345678901234567.0002"},
			first:  msFirst, next: msNext, remove: msDelete,
		},
		{
			name: "sqlserver_money", engine: dbtarget.SQLServer, column: "money", declared: "number",
			values: []string{"12.3456", "12.3457"},
			first:  msFirst, next: msNext, remove: msDelete,
		},
		{
			name: "oracle_timestamp", engine: dbtarget.Oracle, column: "TIMESTAMP(9)", declared: "string",
			values: []string{"TIMESTAMP '2024-01-01 01:00:00.000000001'", "TIMESTAMP '2024-01-01 01:00:00.000000002'"},
			first:  oraFirst, next: oraNext, remove: oraDel,
		},
		{
			name: "oracle_timestamp_time_zone", engine: dbtarget.Oracle, column: "TIMESTAMP(6) WITH TIME ZONE",
			declared: "string",
			values: []string{
				"TIMESTAMP '2024-01-01 01:00:00.000001 +05:00'", "TIMESTAMP '2024-01-01 01:00:00.000002 +05:00'",
			},
			first: oraFirst, next: oraNext, remove: oraDel,
		},
		{
			name: "oracle_date", engine: dbtarget.Oracle, column: "DATE", declared: "string",
			values: []string{"DATE '2024-01-01'", "DATE '2024-01-02'"},
			first:  oraFirst, next: oraNext, remove: oraDel,
		},
		{
			name: "oracle_number", engine: dbtarget.Oracle, column: "NUMBER(38)", declared: "number",
			values: []string{"12345678901234567890001", "12345678901234567890002"},
			first:  oraFirst, next: oraNext, remove: oraDel,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			databaseURL := dbtarget.URL(c, test.engine)
			table, conn := scriptLoopTable(c, databaseURL, test)
			script := filepath.Join(c.TempDir(), "walk.hcl")
			c.Assert(os.WriteFile(script, fmt.Appendf(nil, `script "loop" "walk" {
  iterator "keyset" {
    cursor { k = %s }
    init { sql = %q }
    next {
      sql  = %q
      args = [cursor.k]
    }
  }
  do {
    exec "remove" {
      sql  = %q
      args = [iterator.keyset.cursor.k]
    }
  }
}
`, test.declared, fmt.Sprintf(test.first, table), fmt.Sprintf(test.next, table), fmt.Sprintf(test.remove, table)),
				0o600), qt.IsNil)

			out, err := runCompatVerb("script", "loop", "--url", withURLOptions(databaseURL, test.options), "--file", script)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, fmt.Sprintf("-- %d batches, %d rows", len(test.values), len(test.values)))
			var remaining int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM "+table).Scan(&remaining), qt.IsNil)
			c.Assert(remaining, qt.Equals, 0, qt.Commentf("%s", out))
		})
	}
}

// withURLOptions appends options to a database URL. It does not parse the URL,
// since a MySQL one with a tcp(...) address is not one url.Parse reads.
func withURLOptions(databaseURL, options string) string {
	if options == "" {
		return databaseURL
	}
	separator := "?"
	if strings.Contains(databaseURL, "?") {
		separator = "&"
	}
	return databaseURL + separator + options
}

// scriptLoopTable creates and fills the table of one case under a name no other
// run uses, and drops it when the test ends.
func scriptLoopTable(c *qt.C, databaseURL string, test scriptLoopKeyCase) (string, *dbschema.DatabaseConnection) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), databaseURL)
	c.Assert(err, qt.IsNil)
	table := fmt.Sprintf("ptah_loop_%s_%d", test.name, time.Now().UnixNano()%1_000_000_000)
	_, err = conn.ExecContext(c.Context(), fmt.Sprintf("CREATE TABLE %s (k %s) %s", table, test.column, test.table))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.WithoutCancel(c.Context()), "DROP TABLE "+table)
		c.Check(err, qt.IsNil)
		c.Check(conn.Close(), qt.IsNil)
	})
	for _, value := range test.values {
		_, err = conn.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s VALUES (%s)", table, value))
		c.Assert(err, qt.IsNil)
	}
	return table, conn
}

// TestCompatScriptLoopBindsADeclaredStringForATextColumnE2E passes an integer
// key declared string to a string column. The key is beyond 2^53, where MySQL
// also takes the next number for equal when it compares the two as floats. The column is compared as text on
// every engine: a numeric argument would fail on PostgreSQL and ClickHouse, and
// would also match 05 on MySQL, MariaDB, SQL Server and Oracle.
func TestCompatScriptLoopBindsADeclaredStringForATextColumnE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		// integer is the type of the key, text the type of the string column,
		// and table what follows the column list.
		integer string
		text    string
		table   string
		// placeholder is the first placeholder as the engine spells it.
		placeholder string
		first       string
	}{
		{name: "postgres", engine: dbtarget.PostgreSQL, integer: "bigint", text: "text", placeholder: "$1", first: "LIMIT 1"},
		{name: "mysql", engine: dbtarget.MySQL, integer: "BIGINT", text: "VARCHAR(30)", placeholder: "?", first: "LIMIT 1"},
		{name: "mariadb", engine: dbtarget.MariaDB, integer: "BIGINT", text: "VARCHAR(30)", placeholder: "?", first: "LIMIT 1"},
		{
			name: "clickhouse", engine: dbtarget.ClickHouse, integer: "Int64", text: "String", table: "ENGINE = MergeTree ORDER BY k",
			placeholder: "?", first: "LIMIT 1",
		},
		{
			name: "sqlserver", engine: dbtarget.SQLServer, integer: "bigint", text: "varchar(30)", placeholder: "@p1",
			first: "OFFSET 0 ROWS FETCH NEXT 1 ROWS ONLY",
		},
		{name: "oracle", engine: dbtarget.Oracle, integer: "NUMBER(38)", text: "VARCHAR2(30)", placeholder: ":1", first: "FETCH FIRST 1 ROWS ONLY"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			databaseURL := dbtarget.URL(c, test.engine)
			keys, conn := scriptLoopTable(c, databaseURL, scriptLoopKeyCase{
				name: "keys_" + test.name, column: test.integer, table: test.table, values: []string{"1712345678901234567"},
			})
			refs, _ := scriptLoopTable(c, databaseURL, scriptLoopKeyCase{
				name: "refs_" + test.name, column: test.text, table: test.table,
				values: []string{"'1712345678901234567'", "'01712345678901234567'", "'1712345678901234568'"},
			})
			script := filepath.Join(c.TempDir(), "refs.hcl")
			c.Assert(os.WriteFile(script, fmt.Appendf(nil, `script "loop" "refs" {
  iterator "keyset" {
    cursor { k = string }
    init { sql = "SELECT k FROM %[1]s ORDER BY k %[2]s" }
    next {
      sql  = "SELECT k FROM %[1]s WHERE k > %[3]s ORDER BY k %[2]s"
      args = [cursor.k]
    }
  }
  do {
    exec "remove" {
      sql  = "DELETE FROM %[4]s WHERE k = %[3]s"
      args = [iterator.keyset.cursor.k]
    }
  }
}
`, keys, test.first, test.placeholder, refs), 0o600), qt.IsNil)

			out, err := runCompatVerb("script", "loop", "--url", databaseURL, "--file", script)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			var first, last string
			var kept int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT min(k), max(k), count(*) FROM "+refs).
				Scan(&first, &last, &kept), qt.IsNil)
			c.Assert([]any{first, last, kept}, qt.DeepEquals,
				[]any{"01712345678901234567", "1712345678901234568", 2}, qt.Commentf("%s", out))
		})
	}
}

// TestCompatScriptLoopRunsAWritingIteratorOnceE2E walks a queue with an
// iterator query that removes each page as it reads it. The query runs once per
// page: reading it a second time, for a value the driver does not return as
// stored, would remove a page the body never sees.
func TestCompatScriptLoopRunsAWritingIteratorOnceE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		// column is the type of the column that rides along with the key, and
		// value a literal of it.
		column string
		value  string
		first  string
		next   string
		record string
	}{
		{
			name: "mariadb_float", engine: dbtarget.MariaDB, column: "FLOAT", value: "1.2345678",
			first:  "DELETE FROM %s ORDER BY k LIMIT 2 RETURNING k, v",
			next:   "DELETE FROM %s WHERE k > ? ORDER BY k LIMIT 2 RETURNING k, v",
			record: "INSERT INTO %s VALUES (?)",
		},
		{
			name: "postgres_timestamptz", engine: dbtarget.PostgreSQL, column: "timestamptz", value: "now()",
			first: "WITH page AS (DELETE FROM %[1]s WHERE k IN (SELECT k FROM %[1]s ORDER BY k LIMIT 2) " +
				"RETURNING k, v) SELECT k, v FROM page ORDER BY k",
			next: "WITH page AS (DELETE FROM %[1]s WHERE k IN (SELECT k FROM %[1]s WHERE k > $1 ORDER BY k LIMIT 2) " +
				"RETURNING k, v) SELECT k, v FROM page ORDER BY k",
			record: "INSERT INTO %s VALUES ($1)",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			databaseURL := dbtarget.URL(c, test.engine)
			queue, conn := scriptLoopTable(c, databaseURL, scriptLoopKeyCase{
				name: "queue_" + test.name, column: "int, v " + test.column,
				values: []string{"1, " + test.value, "2, " + test.value, "3, " + test.value},
			})
			done, _ := scriptLoopTable(c, databaseURL, scriptLoopKeyCase{
				name: "done_" + test.name, column: "varchar(20)",
			})
			script := filepath.Join(c.TempDir(), "claim.hcl")
			c.Assert(os.WriteFile(script, fmt.Appendf(nil, `script "loop" "claim" {
  iterator "keyset" {
    cursor { k = int }
    batch {
      k = int
      v = string
    }
    init { sql = %q }
    next {
      sql  = %q
      args = [cursor.k]
    }
  }
  do {
    exec "record" {
      sql  = %q
      args = [jsonencode(iterator.keyset.batch[*].k)]
    }
  }
}
`, fmt.Sprintf(test.first, queue), fmt.Sprintf(test.next, queue), fmt.Sprintf(test.record, done)),
				0o600), qt.IsNil)

			out, err := runCompatVerb("script", "loop", "--url", databaseURL, "--file", script)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			var first, last string
			var pages int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT min(k), max(k), count(*) FROM "+done).
				Scan(&first, &last, &pages), qt.IsNil)
			c.Assert([]any{first, last, pages}, qt.DeepEquals, []any{"[1,2]", "[3]", 2}, qt.Commentf("%s", out))
		})
	}
}

// TestCompatScriptLoopRunsAProcedureThatCommitsE2E runs an iterator query that
// calls a PostgreSQL procedure which commits. Inside a transaction the server
// answers "invalid transaction termination".
func TestCompatScriptLoopRunsAProcedureThatCommitsE2E(t *testing.T) {
	c := qt.New(t)
	databaseURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	queue, conn := scriptLoopTable(c, databaseURL, scriptLoopKeyCase{
		name: "procedure_queue", column: "int", values: []string{"1", "2"},
	})
	claim := queue + "_claim"
	_, err := conn.ExecContext(c.Context(), fmt.Sprintf(`CREATE PROCEDURE %[1]s(INOUT k int) LANGUAGE plpgsql AS $$
BEGIN
  SELECT min(q.k) INTO k FROM %[2]s q;
  DELETE FROM %[2]s q WHERE q.k = %[1]s.k;
  COMMIT;
END $$`, claim, queue))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.WithoutCancel(c.Context()), "DROP PROCEDURE "+claim)
		c.Check(err, qt.IsNil)
	})
	script := filepath.Join(c.TempDir(), "call.hcl")
	c.Assert(os.WriteFile(script, fmt.Appendf(nil, `script "loop" "call" {
  iterator "keyset" {
    cursor { k = string }
    init { sql = "CALL %[1]s(NULL)" }
    next {
      sql  = "CALL %[1]s($1)"
      args = [cursor.k]
    }
  }
  do {
    condition "claimed" {
      sql  = "SELECT $1::text IS NOT NULL"
      args = [iterator.keyset.cursor.k]
    }
  }
}
`, claim), 0o600), qt.IsNil)

	out, err := runCompatVerb("script", "loop", "--url", databaseURL, "--file", script)

	// CALL returns a row even when the queue is empty. Its NULL key fails
	// the third batch's condition after the first two have committed.
	c.Assert(err, qt.ErrorMatches, `(?s).*loop "call" batch 3: condition "claimed".*condition is not satisfied`, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, `batch 3: condition "claimed"`)
	c.Assert(out, qt.Not(qt.Contains), "Nothing to do.")
	c.Assert(strings.Count(out, "-- tx commit"), qt.Equals, 2)
	c.Assert(strings.Count(out, "-- tx rollback"), qt.Equals, 1)
	var remaining int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM "+queue).Scan(&remaining), qt.IsNil)
	c.Assert(remaining, qt.Equals, 0, qt.Commentf("%s", out))
}

// TestCompatScriptLoopPurgesOnlySelectedDatesE2E is the reproduction from
// stokaro/ptah#8402 through ptah-compat. The iterator selects the three rows
// before 03:30. Bound as RFC 3339 text, the cursor sorted after every row of the
// day, and the delete removed five rows.
func TestCompatScriptLoopPurgesOnlySelectedDatesE2E(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "dt.db")
	databaseURL := atlasurl.SQLiteURLFromPath(path)
	conn, err := dbschema.ConnectToDatabase(c.Context(), databaseURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	for _, statement := range []string{
		"CREATE TABLE ev (id INTEGER PRIMARY KEY, created_at datetime)",
		`INSERT INTO ev VALUES (1, '2024-01-01 01:00:00'), (2, '2024-01-01 02:00:00'),
		 (3, '2024-01-01 03:00:00'), (4, '2024-01-01 04:00:00'),
		 (5, '2024-01-01 05:00:00'), (6, '2024-01-02 00:00:00')`,
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	script := filepath.Join(c.TempDir(), "purge.hcl")
	c.Assert(os.WriteFile(script, []byte(`script "loop" "purge" {
  iterator "keyset" {
    cursor { created_at = string }
    init { sql = "SELECT created_at FROM ev WHERE created_at < '2024-01-01 03:30:00' ORDER BY created_at LIMIT 2" }
    next {
      sql  = "SELECT created_at FROM ev WHERE created_at < '2024-01-01 03:30:00' AND created_at > ? ORDER BY created_at LIMIT 2"
      args = [cursor.created_at]
    }
  }
  do {
    exec "del" {
      sql  = "DELETE FROM ev WHERE created_at <= ?"
      args = [iterator.keyset.cursor.created_at]
    }
  }
}
`), 0o600), qt.IsNil)

	out, err := runCompatVerb("script", "loop", "--url", databaseURL, "--file", script)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "-- 2 batches, 3 rows")
	var kept string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT group_concat(id) FROM ev").Scan(&kept), qt.IsNil)
	c.Assert(kept, qt.Equals, "4,5,6")
}

func TestCompatScriptNumericGuardE2E(t *testing.T) {
	for _, tt := range []struct {
		name   string
		engine dbtarget.Engine
		sql    string
	}{
		{"postgres", dbtarget.PostgreSQL, "SELECT 5::numeric"},
		{"mysql", dbtarget.MySQL, "SELECT CAST(5 AS DECIMAL(5,2))"},
		{"clickhouse", dbtarget.ClickHouse, "SELECT toUInt64(5)"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			script := filepath.Join(c.TempDir(), "guard.hcl")
			body := `script "exec" "check" {
 condition "positive" { sql = "` + tt.sql + `" }
 output { message = "guard passed" }
}`
			c.Assert(os.WriteFile(script, []byte(body), 0o600), qt.IsNil)
			out, err := runCompatVerb("script", "exec", "--url", dbtarget.URL(c, tt.engine), "--file", script)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "guard passed")
		})
	}
}

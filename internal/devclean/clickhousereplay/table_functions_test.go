package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A table function that reaches outside the server is refused wherever the
// statement calls it: an INSERT's query, a view's and a materialized view's
// query, a mutation, a join, and the rows of an INSERT that the
// server evaluates. Its name is read as the server reads it, in any letter
// case and quoted. A name no measured line lists is refused where it stands as
// a table.
func TestGuardValidate_FailurePathExternalTableFunction(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "url in INSERT SELECT",
			statement: "INSERT INTO ptah_dev.t SELECT * FROM url('http://127.0.0.1:9/x.csv', CSV, 'a String')",
			wantErr:   `clickhouse migration replay rejects url table function because it reads or writes through the dev server .*`,
		},
		{
			name:      "s3 in a plain view",
			statement: "CREATE VIEW ptah_dev.v AS SELECT * FROM s3('http://127.0.0.1:9/b/x.csv', CSV, 'a String')",
			wantErr:   `clickhouse migration replay rejects s3 table function because .*`,
		},
		{
			name:      "url in a materialized view's subquery",
			statement: "CREATE MATERIALIZED VIEW ptah_dev.mv TO ptah_dev.t AS SELECT x FROM ptah_dev.src WHERE x IN (SELECT x FROM url('http://127.0.0.1:9/x.csv', CSV, 'x Int32'))",
			wantErr:   `clickhouse migration replay rejects url table function because .*`,
		},
		{
			name:      "remote in a plain view",
			statement: "CREATE VIEW ptah_dev.v AS SELECT * FROM remote('127.0.0.1:9', 'prod', 'orders')",
			wantErr:   `clickhouse migration replay rejects remote table function because .*`,
		},
		{
			name:      "cluster in a join",
			statement: "INSERT INTO ptah_dev.t SELECT a.x FROM ptah_dev.a AS a JOIN cluster('prod', 'db', 't') AS b ON a.x = b.x",
			wantErr:   `clickhouse migration replay rejects cluster table function because .*`,
		},
		{
			name:      "file in a mutation's subquery",
			statement: "ALTER TABLE ptah_dev.t UPDATE x = (SELECT count() FROM file('data.csv', CSV, 'a String')) WHERE 1",
			wantErr:   `clickhouse migration replay rejects file table function because .*`,
		},
		{
			name:      "an upper-case name",
			statement: "INSERT INTO ptah_dev.t SELECT * FROM URL('http://127.0.0.1:9/x.csv', CSV, 'a String')",
			wantErr:   `clickhouse migration replay rejects URL table function because .*`,
		},
		{
			name:      "a backticked name",
			statement: "INSERT INTO ptah_dev.t SELECT * FROM `s3Cluster`('prod', 'http://127.0.0.1:9/b/x.csv')",
			wantErr:   `clickhouse migration replay rejects s3Cluster table function because .*`,
		},
		{
			name:      "a name in a subquery's expression",
			statement: "INSERT INTO ptah_dev.t SELECT (SELECT count() FROM mysql('127.0.0.1:9', 'db', 't', 'u', 'p'))",
			wantErr:   `clickhouse migration replay rejects mysql table function because .*`,
		},
		{
			name:      "a scalar subquery in a VALUES row",
			statement: "INSERT INTO ptah_dev.t VALUES ((SELECT toString(count()) FROM url('http://127.0.0.1:9/x.csv', CSV, 'a String')))",
			wantErr:   `clickhouse migration replay rejects url table function because .*`,
		},
		{
			name:      "a call in a FORMAT Values row",
			statement: "INSERT INTO ptah_dev.t FORMAT Values (file('data.txt'))",
			wantErr:   `clickhouse migration replay rejects file table function because .*`,
		},
		{
			name:      "a name no measured line lists, as a table",
			statement: "INSERT INTO ptah_dev.t SELECT * FROM objectStorageQueue('http://127.0.0.1:9/b/')",
			wantErr:   `clickhouse migration replay rejects objectStorageQueue table function because .*`,
		},
		{
			name:      "url after DESCRIBE TABLE",
			statement: "DESCRIBE TABLE url('http://127.0.0.1:9/f.csv', CSV)",
			wantErr:   `clickhouse migration replay rejects url table function because .*`,
		},
		{
			name:      "remote after DESCRIBE TABLE",
			statement: "DESCRIBE TABLE remote('127.0.0.1:9', 'prod', 'orders')",
			wantErr:   `clickhouse migration replay rejects remote table function because .*`,
		},
		{
			name:      "url after DESC",
			statement: "desc url('http://127.0.0.1:9/f.csv', CSV)",
			wantErr:   `clickhouse migration replay rejects url table function because .*`,
		},
		{
			name:      "remote behind INSERT INTO FUNCTION",
			statement: "INSERT INTO FUNCTION remote('127.0.0.1:9', 'prod', 'orders') SELECT 1",
			wantErr:   `clickhouse migration replay rejects remote table function because .*`,
		},
		{
			name:      "remote behind EXPLAIN PIPELINE INSERT INTO FUNCTION",
			statement: "EXPLAIN PIPELINE INSERT INTO FUNCTION remote('127.0.0.1:9','prod','orders') SELECT 1",
			wantErr:   `clickhouse migration replay rejects remote table function because .*`,
		},
		{
			name:      "a row of FORMAT values in lower case",
			statement: "INSERT INTO ptah_dev.t FORMAT values ((SELECT toString(count()) FROM url('http://127.0.0.1:9/x.csv', CSV, 'a String')))",
			wantErr:   `clickhouse migration replay rejects url table function because .*`,
		},
		{
			// Measured on 26.11 and 24.10: `n\x75mbers`(3) returns 0, 1 and 2, so the
			// server reads a backticked function name with its escapes.
			name:      "a backticked function name with an escape",
			statement: "INSERT INTO ptah_dev.t SELECT * FROM `u\\x72l`('http://127.0.0.1:9/x.csv', CSV, 'a String')",
			wantErr:   `clickhouse migration replay rejects url table function because .*`,
		},
		{
			name:      "a row of a backticked format name with an escape",
			statement: "INSERT INTO ptah_dev.t FORMAT `V\\x61lues` ((SELECT toString(count()) FROM url('http://127.0.0.1:9/x.csv', CSV, 'a String')))",
			wantErr:   `clickhouse migration replay rejects url table function because .*`,
		},
		{
			name:      "a name no measured line lists, after a comma join",
			statement: "INSERT INTO ptah_dev.t SELECT * FROM ptah_dev.a, objectStorageQueue('http://127.0.0.1:9/b/')",
			wantErr:   `clickhouse migration replay rejects objectStorageQueue table function because .*`,
		},
		{
			name:      "a name no measured line lists, after DESCRIBE",
			statement: "DESCRIBE objectStorageQueue('http://127.0.0.1:9/b/')",
			wantErr:   `clickhouse migration replay rejects objectStorageQueue table function because .*`,
		},
		{
			name:      "a name no measured line lists, after ELSE in viewIfPermitted",
			statement: "INSERT INTO ptah_dev.t SELECT * FROM viewIfPermitted(SELECT * FROM ptah_dev.a ELSE objectStorageQueue('http://127.0.0.1:9/b/'))",
			wantErr:   `clickhouse migration replay rejects objectStorageQueue table function because .*`,
		},
		{
			name:      "a name no measured line lists, inside loop",
			statement: "INSERT INTO ptah_dev.t SELECT * FROM loop(objectStorageQueue('http://127.0.0.1:9/b/')) LIMIT 1",
			wantErr:   `clickhouse migration replay rejects objectStorageQueue table function because .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A table function that reads only the server's own tables or generated rows
// is accepted, and so is a table, a column or a string that shares a reaching
// function's name, and the rows of an INSERT in a format the server reads as
// data. A run that trusts its SQL accepts a reaching table function too.
func TestGuardValidate_HappyPathTableFunction(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "numbers", statement: "INSERT INTO ptah_dev.t SELECT number FROM numbers(10)"},
		{name: "generateRandom in a join", statement: "INSERT INTO ptah_dev.t SELECT a.x FROM ptah_dev.a AS a JOIN generateRandom('x UInt8') AS b ON a.x = b.x LIMIT 1"},
		{name: "a scalar function", statement: "INSERT INTO ptah_dev.t SELECT format('{}', x) FROM ptah_dev.a"},
		{name: "a table named url", statement: "CREATE TABLE ptah_dev.url (x Int32) ENGINE = MergeTree ORDER BY x"},
		{name: "an insert into a table named s3", statement: "INSERT INTO ptah_dev.s3 (x) VALUES (1)"},
		{name: "a column named file", statement: "INSERT INTO ptah_dev.t SELECT file FROM ptah_dev.a"},
		{name: "an index named file", statement: "CREATE TABLE ptah_dev.t (x Int32, INDEX file (x) TYPE minmax) ENGINE = MergeTree ORDER BY x"},
		{name: "a projection named url", statement: "ALTER TABLE ptah_dev.t ADD PROJECTION url (SELECT * ORDER BY x)"},
		{name: "a name in a string", statement: "INSERT INTO ptah_dev.t VALUES ('url(x)')"},
		{name: "a CSV row", statement: "INSERT INTO ptah_dev.t FORMAT CSV\nurl(1)"},
		{name: "a 26.11 ALTER of a table named url", statement: "ALTER TABLE ptah_dev.url\n    (ADD COLUMN `x` UInt8)"},
		{name: "a scalar function after IN", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a WHERE x IN tuple(1, 2)"},
		{name: "a scalar function in a FROM clause of extract", statement: "INSERT INTO ptah_dev.t SELECT extract(YEAR FROM toDate(d)) FROM ptah_dev.a"},
		{name: "a scalar function after IS NOT DISTINCT FROM", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a WHERE x IS NOT DISTINCT FROM toInt32(1)"},
		{name: "a scalar function in an ARRAY JOIN list", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a ARRAY JOIN range(3) AS r, arrayMap(v -> v, [1]) AS m"},
		{name: "a scalar function after a sort direction", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a ORDER BY x DESC, toString(x)"},
		{
			name:      "url on a trusted run",
			statement: "INSERT INTO ptah_dev.t SELECT * FROM url('http://127.0.0.1:9/x.csv', CSV, 'a String')",
			trusted:   true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
	}
}

// A SET of the dialect setting to anything but clickhouse is refused on every
// run, a trusted one too: the guard reads the session's later statements as
// ClickHouse SQL.
func TestGuardValidate_FailurePathForeignDialect(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "kusto", statement: "SET dialect = 'kusto'"},
		{name: "prql after another setting", statement: "SET max_threads = 1, dialect = 'prql'"},
		{name: "a quoted name", statement: "SET `dialect` = 'kusto'"},
		{name: "a value that is not a string", statement: "SET dialect = kusto"},
		{name: "a value in double quotes", statement: `SET dialect = "kusto"`},
		{name: "kusto on a trusted run", statement: "SET dialect = 'kusto'", trusted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects SET dialect because the server reads every later statement .*`)
		})
	}
}

// The dialect set to clickhouse, and a query's own SETTINGS dialect, which
// does not change how the query reads, are accepted on a run that trusts its
// SQL. A run that does not refuses both by the setting's type, Dialect.
func TestGuardValidate_HappyPathDialect(t *testing.T) {
	for _, statement := range []string{
		"SET dialect = 'clickhouse'",
		"INSERT INTO ptah_dev.t SELECT 1 SETTINGS dialect = 'kusto'",
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(statement, replay.Scope{Database: "ptah_dev", TrustedSQL: true})

			c.Assert(err, qt.IsNil)
		})
	}
}

package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// relationsOf names the tables, views and materialized views a read ends
// with, a view with its body, so a statement the read skipped is told apart
// from one that replaced the first.
func relationsOf(database schemamodel.Database) []string {
	var relations []string
	for _, table := range database.Tables {
		relations = append(relations, "table "+table.Name)
	}
	for _, view := range database.Views {
		relations = append(relations, "view "+view.Name+": "+view.Body)
	}
	for _, view := range database.MaterializedViews {
		relations = append(relations, "materialized view "+view.Name+": "+view.Body)
	}
	return relations
}

// CREATE VIEW IF NOT EXISTS is read where the server takes it, and skipped
// where an object holds the name, as the server skips it. Measured: SQLite
// 3.54 skips it over a table and over a view of the name in another case;
// MySQL 26.10 and MariaDB 12.3.4 answer Note 1050, over a table and on MariaDB
// over a sequence; ClickHouse 26.11 skips it over a table and a materialized
// view, Oracle Free 23.26 over a table and a sequence, and CockroachDB 26.4
// over a view or a materialized view, as it skips a guarded CREATE
// MATERIALIZED VIEW over a view.
func TestRead_ViewIfNotExists_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name: "SQLite, a name nothing holds", dialect: "sqlite",
			sql:  "CREATE VIEW IF NOT EXISTS v AS SELECT 1 AS x;",
			want: []string{"view v: SELECT 1 AS x"},
		},
		{
			name: "SQLite, over a table", dialect: "sqlite",
			sql:  "CREATE TABLE t (a INTEGER);\nCREATE VIEW IF NOT EXISTS t AS SELECT 1 AS x;",
			want: []string{"table t"},
		},
		{
			name: "SQLite, over a view of the name in another case", dialect: "sqlite",
			sql:  "CREATE VIEW v AS SELECT 1 AS x;\nCREATE VIEW IF NOT EXISTS V AS SELECT 2 AS y;",
			want: []string{"view v: SELECT 1 AS x"},
		},
		{
			name: "MySQL, over a table", dialect: "mysql",
			sql:  "CREATE TABLE t (a int);\nCREATE VIEW IF NOT EXISTS t AS SELECT 1 AS x;",
			want: []string{"table t"},
		},
		{
			name: "MariaDB, over a sequence", dialect: "mariadb",
			sql: "CREATE SEQUENCE s;\nCREATE VIEW IF NOT EXISTS s AS SELECT 1 AS x;",
		},
		{
			name: "ClickHouse, over a table", dialect: "clickhouse",
			sql:  "CREATE TABLE t (id Int32) ENGINE = MergeTree ORDER BY id;\nCREATE VIEW IF NOT EXISTS t AS SELECT 1 AS x;",
			want: []string{"table t"},
		},
		{
			name: "Oracle, over a table", dialect: "oracle",
			sql:  "CREATE TABLE t (a NUMBER);\nCREATE VIEW IF NOT EXISTS t AS SELECT 1 AS x FROM dual;",
			want: []string{"table t"},
		},
		{
			name: "CockroachDB, over a view", dialect: "cockroachdb",
			sql:  "CREATE VIEW v AS SELECT 1 AS x;\nCREATE VIEW IF NOT EXISTS v AS SELECT 2 AS y;",
			want: []string{"view v: SELECT 1 AS x"},
		},
		{
			name: "CockroachDB, a materialized view over a view", dialect: "cockroachdb",
			sql:  "CREATE VIEW v AS SELECT 1 AS x;\nCREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT 2 AS y;",
			want: []string{"view v: SELECT 1 AS x"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(relationsOf(database), qt.DeepEquals, test.want)
		})
	}
}

// The guard is refused where the server refuses it. PostgreSQL 18.7 and
// YugabyteDB 2026.1 answer a syntax error at NOT and SQL Server 2025 Msg 156;
// with OR REPLACE MariaDB 12.3.4 answers ERROR 1221. SQLite 3.54 refuses a
// guarded view over an index, "there is already an index named i", and
// CockroachDB 26.4 a guarded view or materialized view over a table or a
// sequence, `"t" is not a view`.
func TestRead_ViewIfNotExists_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "PostgreSQL", dialect: "postgres",
			sql:     "CREATE VIEW IF NOT EXISTS v AS SELECT 1;",
			wantErr: `line 1, column 13: CREATE VIEW IF NOT EXISTS: postgres takes no IF NOT EXISTS on CREATE VIEW`,
		},
		{
			name: "YugabyteDB", dialect: "yugabytedb",
			sql:     "CREATE VIEW IF NOT EXISTS v AS SELECT 1;",
			wantErr: `line 1, column 13: CREATE VIEW IF NOT EXISTS: yugabytedb takes no IF NOT EXISTS on CREATE VIEW`,
		},
		{
			name: "SQL Server", dialect: "sqlserver",
			sql:     "CREATE VIEW IF NOT EXISTS v AS SELECT 1 AS x;",
			wantErr: `line 1, column 13: CREATE VIEW IF NOT EXISTS: sqlserver takes no IF NOT EXISTS on CREATE VIEW`,
		},
		{
			name: "MariaDB, OR REPLACE", dialect: "mariadb",
			sql:     "CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT 1;",
			wantErr: `line 1, column 1: CREATE OR REPLACE VIEW IF NOT EXISTS: the server refuses OR REPLACE with IF NOT EXISTS`,
		},
		{
			name: "SQLite, over an index", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE INDEX i ON t (a);\nCREATE VIEW IF NOT EXISTS i AS SELECT 1;",
			wantErr: `.*view "i" in schema "main" takes the name of index "i", and the server refuses the second declaration`,
		},
		{
			name: "CockroachDB, over a table", dialect: "cockroachdb",
			sql:     "CREATE TABLE t (a INT);\nCREATE VIEW IF NOT EXISTS t AS SELECT 1;",
			wantErr: `.*view "t" in schema "public" takes the name of table "t", and the server refuses the second declaration`,
		},
		{
			name: "CockroachDB, over a sequence", dialect: "cockroachdb",
			sql:     "CREATE SEQUENCE s;\nCREATE VIEW IF NOT EXISTS s AS SELECT 1;",
			wantErr: `.*view "s" in schema "public" takes the name of sequence "s", and the server refuses the second declaration`,
		},
		{
			name: "CockroachDB, a materialized view over a table", dialect: "cockroachdb",
			sql:     "CREATE TABLE t (a INT);\nCREATE MATERIALIZED VIEW IF NOT EXISTS t AS SELECT 1;",
			wantErr: `.*materialized view "t" in schema "public" takes the name of table "t", and the server refuses the second declaration`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Views, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A guarded view is skipped over a table another source of the load declares,
// which the server holds when the file runs after it.
func TestReadOnto_ViewIfNotExists_HappyPath(t *testing.T) {
	c := qt.New(t)
	document := sqlschema.NewDocument(&schemamodel.Database{Tables: []schemamodel.Table{{Name: "t", StructName: "T"}}})

	database, _, err := sqlschema.ReadOnto([]byte("CREATE VIEW IF NOT EXISTS t AS SELECT 1 AS x;"), "sqlite", document)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Views, qt.HasLen, 0)
}

// On CockroachDB a guarded view over a table another source of the load
// declares is refused, as the server refuses it.
func TestReadOnto_ViewIfNotExists_FailurePath(t *testing.T) {
	c := qt.New(t)
	document := sqlschema.NewDocument(&schemamodel.Database{Tables: []schemamodel.Table{{Name: "t", StructName: "T"}}})

	database, statements, err := sqlschema.ReadOnto([]byte("CREATE VIEW IF NOT EXISTS t AS SELECT 1 AS x;"), "cockroachdb", document)

	c.Assert(err, qt.ErrorMatches, `line 1, column 1: CREATE VIEW IF NOT EXISTS t: a table or a sequence holds the name, and the server refuses the view over it`)
	c.Assert(database.Views, qt.HasLen, 0)
	c.Assert(statements, qt.IsNil)
}

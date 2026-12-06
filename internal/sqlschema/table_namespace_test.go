package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlschema"
)

// TestReadTableNamespace_FailurePath holds the declarations each server
// refuses because an object of the tables' namespace already holds the name:
// measured on Oracle Free 23.26 (ORA-00955), MariaDB 12.3 and MySQL 26.10
// (Error 1050), SQL Server 2025 (Msg 2714), CockroachDB 26.4 (SQLSTATE 42P07),
// ClickHouse 26.11 (TABLE_ALREADY_EXISTS) and SQLite 3.54 (already exists).
// These servers cut no long names, and the file is refused offline all the same
// (stokaro/ptah#6653).
func TestReadTableNamespace_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    string
	}{
		{
			name:    "oracle: a sequence named like a table",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE s1 (id NUMBER(10) PRIMARY KEY);\nCREATE SEQUENCE s1;",
			want:    `.*sequence "s1" in the default schema takes the name of table "s1".*`,
		},
		{
			name:    "oracle: a table named like a view",
			dialect: platform.Oracle,
			sql:     "CREATE VIEW v1 AS SELECT 1 AS x FROM dual;\nCREATE TABLE v1 (id NUMBER(10));",
			want:    `.*table "v1" in the default schema takes the name of view "v1".*`,
		},
		{
			name:    "oracle: a sequence named like a view",
			dialect: platform.Oracle,
			sql:     "CREATE VIEW s1 AS SELECT 1 AS id FROM dual;\nCREATE SEQUENCE s1;",
			want:    `.*sequence "s1" in the default schema takes the name of view "s1".*`,
		},
		{
			name:    "oracle: a materialized view named like a table",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE m1 (id NUMBER(10));\nCREATE MATERIALIZED VIEW m1 AS SELECT id FROM m1;",
			want:    `.*materialized view "m1" in the default schema takes the name of table "m1".*`,
		},
		{
			name:    "mariadb: a sequence named like a table",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE s1 (id INT PRIMARY KEY);\nCREATE SEQUENCE s1;",
			want:    `.*sequence "s1" in the default schema takes the name of table "s1".*`,
		},
		{
			name:    "mariadb: a view named like a table",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE v1 (id INT);\nCREATE VIEW v1 AS SELECT 1 AS x;",
			want:    `.*view "v1" in the default schema takes the name of table "v1".*`,
		},
		{
			name:    "mysql: a view named like a table",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE v1 (id INT);\nCREATE VIEW v1 AS SELECT 1 AS x;",
			want:    `.*view "v1" in the default schema takes the name of table "v1".*`,
		},
		{
			name:    "sqlserver: a sequence named like a table",
			dialect: platform.SQLServer,
			sql:     "CREATE TABLE s1 (id INT PRIMARY KEY);\nCREATE SEQUENCE s1;",
			want:    `.*sequence "s1" in schema "dbo" takes the name of table "s1".*`,
		},
		{
			name:    "sqlserver: a table named like a view",
			dialect: platform.SQLServer,
			sql:     "CREATE VIEW v1 AS SELECT 1 AS x;\nCREATE TABLE v1 (id INT);",
			want:    `.*table "v1" in schema "dbo" takes the name of view "v1".*`,
		},
		{
			name:    "cockroachdb: a sequence named like a table",
			dialect: platform.CockroachDB,
			sql:     "CREATE TABLE s1 (id INT PRIMARY KEY);\nCREATE SEQUENCE s1;",
			want:    `.*sequence "s1" in schema "public" takes the name of table "s1".*`,
		},
		{
			name:    "cockroachdb: a materialized view named like a table",
			dialect: platform.CockroachDB,
			sql:     "CREATE TABLE m1 (id INT);\nCREATE MATERIALIZED VIEW m1 AS SELECT 1 AS x;",
			want:    `.*materialized view "m1" in schema "public" takes the name of table "m1".*`,
		},
		{
			name:    "mariadb: a table created twice",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE t (id INT);\nCREATE TABLE t (id INT, n INT);",
			want:    `.*table "t" in the default schema takes the name of table "t".*`,
		},
		{
			name:    "oracle: a view created twice",
			dialect: platform.Oracle,
			sql:     "CREATE VIEW v1 AS SELECT 1 AS x FROM dual;\nCREATE VIEW v1 AS SELECT 2 AS x FROM dual;",
			want:    `.*view "v1" in the default schema takes the name of view "v1".*`,
		},
		{
			name:    "clickhouse: a view named like a table",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE r1 (id Int32) ENGINE = MergeTree ORDER BY id;\nCREATE VIEW r1 AS SELECT 1 AS x;",
			want:    `.*view "r1" in the default schema takes the name of table "r1".*`,
		},
		{
			name:    "clickhouse: a materialized view named like a table",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE r1 (id Int32) ENGINE = MergeTree ORDER BY id;\nCREATE MATERIALIZED VIEW r1 AS SELECT 1 AS id;",
			want:    `.*materialized view "r1" in the default schema takes the name of table "r1".*`,
		},
		{
			name:    "cockroachdb: a view named like a sequence",
			dialect: platform.CockroachDB,
			sql:     "CREATE SEQUENCE s1;\nCREATE VIEW s1 AS SELECT 1 AS x;",
			want:    `.*view "s1" in schema "public" takes the name of sequence "s1".*`,
		},
		{
			name:    "mysql: a view that replaces a table",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE r1 (id INT);\nCREATE OR REPLACE VIEW r1 AS SELECT 1 AS x;",
			want:    `.*view "r1" in the default schema takes the name of table "r1".*`,
		},
		{
			name:    "mariadb: a view that replaces a sequence",
			dialect: platform.MariaDB,
			sql:     "CREATE SEQUENCE r2;\nCREATE OR REPLACE VIEW r2 AS SELECT 1 AS x;",
			want:    `.*view "r2" in the default schema takes the name of sequence "r2".*`,
		},
		{
			name:    "postgres: a view that replaces a table",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE r1 (id int);\nCREATE OR REPLACE VIEW r1 AS SELECT 1 AS x;",
			want:    `.*view "r1" in schema "public" takes the name of table "r1".*`,
		},
		{
			name:    "sqlite: an index named like a table",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE TABLE i1 (a INTEGER);\nCREATE INDEX i1 ON t (a);",
			want:    `.*index "i1" in schema "main" takes the name of table "i1".*`,
		},
		{
			name:    "sqlite: a view named like a table",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE v1 (a INTEGER);\nCREATE VIEW v1 AS SELECT 1 AS x;",
			want:    `.*view "v1" in schema "main" takes the name of table "v1".*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := readNotices(c, test.dialect, test.sql)

			c.Assert(err, qt.ErrorIs, sqlschema.ErrNameInUse)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// TestReadTableNamespace_HappyPath holds what the same servers accept: an
// object of a kind with a namespace of its own under a table's name, a name a
// statement freed first, a second declaration the server skips, a view that
// replaces a view, and a ClickHouse view that replaces a table.
func TestReadTableNamespace_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
	}{
		{
			name:    "oracle: an index named like a table",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE t (id NUMBER(10));\nCREATE TABLE i1 (id NUMBER(10));\nCREATE INDEX i1 ON t (id);",
		},
		{
			name:    "mysql: an index named like a table",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (id INT);\nCREATE TABLE i1 (id INT);\nCREATE INDEX i1 ON t (id);",
		},
		{
			name:    "mariadb: a sequence created after the table of its name is dropped",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE s1 (id INT);\nDROP TABLE s1;\nCREATE SEQUENCE s1;",
		},
		{
			name:    "sqlserver: a view created after the table of its name is dropped",
			dialect: platform.SQLServer,
			sql:     "CREATE TABLE v1 (id INT);\nDROP TABLE v1;\nCREATE VIEW v1 AS SELECT 1 AS x;",
		},
		{
			name:    "sqlite: an index dropped with its table frees its name",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE INDEX i1 ON t (a);\nDROP TABLE t;\nCREATE TABLE i1 (a INTEGER);",
		},
		{
			name:    "mariadb: a table created again under IF NOT EXISTS",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE t (id INT);\nCREATE TABLE IF NOT EXISTS t (id INT);",
		},
		{
			name:    "oracle: a view replaced by a view",
			dialect: platform.Oracle,
			sql:     "CREATE VIEW v1 AS SELECT 1 AS x FROM dual;\nCREATE OR REPLACE VIEW v1 AS SELECT 2 AS x FROM dual;",
		},
		{
			name:    "clickhouse: a view that replaces a table",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE r1 (id Int32) ENGINE = MergeTree ORDER BY id;\nCREATE OR REPLACE VIEW r1 AS SELECT 1 AS x;",
		},
		{
			name:    "cockroachdb: a sequence guarded by IF NOT EXISTS",
			dialect: platform.CockroachDB,
			sql:     "CREATE TABLE s1 (id INT PRIMARY KEY);\nCREATE SEQUENCE IF NOT EXISTS s1;",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := readNotices(c, test.dialect, test.sql)

			c.Assert(err, qt.IsNil)
		})
	}
}

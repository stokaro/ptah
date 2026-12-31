package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// TestRead_ASecondPrimaryKey_FailurePath holds the files that declare two
// primary keys on one table. PostgreSQL 16.16, MySQL 8.4 and SQLite 3.54 refuse
// each CREATE TABLE, MySQL 8.4 each ALTER TABLE and ClickHouse 26.12 its own
// spellings, so the refusal stands at the statement that adds the second key.
func TestRead_ASecondPrimaryKey_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "two keys beside the columns", dialect: "postgres",
			sql:     "CREATE TABLE t (a int, b int, PRIMARY KEY (a), PRIMARY KEY (b));",
			wantErr: `line 1, column 1: CREATE TABLE t declares more than one primary key`,
		},
		{
			name: "two keys over one column", dialect: "sqlite",
			sql:     "CREATE TABLE t (a int, PRIMARY KEY (a), CONSTRAINT p PRIMARY KEY (a));",
			wantErr: `line 1, column 1: CREATE TABLE t declares more than one primary key`,
		},
		{
			name: "a key on a column and one beside the columns", dialect: "postgres",
			sql:     "CREATE TABLE t (a int PRIMARY KEY, b int, PRIMARY KEY (b));",
			wantErr: `line 1, column 1: CREATE TABLE t declares more than one primary key`,
		},
		{
			name: "a key on a column and one beside it over the same column", dialect: "mysql",
			sql:     "CREATE TABLE t (a int PRIMARY KEY, PRIMARY KEY (a));",
			wantErr: `line 1, column 1: CREATE TABLE t declares more than one primary key`,
		},
		{
			name: "a named key on a column and an unnamed one", dialect: "postgres",
			sql:     "CREATE TABLE t (a int CONSTRAINT p PRIMARY KEY, b int PRIMARY KEY);",
			wantErr: `line 1, column 1: CREATE TABLE t declares more than one primary key`,
		},
		{
			name: "keys on two columns", dialect: "postgres",
			sql:     "CREATE TABLE t (a int PRIMARY KEY, b int PRIMARY KEY);",
			wantErr: `line 1, column 1: CREATE TABLE t declares more than one primary key`,
		},
		{
			name: "keys on two columns on SQL Server", dialect: "sqlserver",
			sql:     "CREATE TABLE t (a int PRIMARY KEY, b int PRIMARY KEY);",
			wantErr: `line 1, column 1: CREATE TABLE t declares more than one primary key`,
		},
		{
			name: "an added column with a key", dialect: "postgres",
			sql:     "CREATE TABLE t (a int PRIMARY KEY);\nALTER TABLE t ADD COLUMN b int PRIMARY KEY;",
			wantErr: `line 2, column 1: ALTER TABLE t ADD COLUMN b PRIMARY KEY: the table already declares a primary key`,
		},
		{
			name: "an added column with a key beside a key over two columns", dialect: "mysql",
			sql:     "CREATE TABLE t (a int, c int, PRIMARY KEY (a, c));\nALTER TABLE t ADD COLUMN b int PRIMARY KEY;",
			wantErr: `line 2, column 1: ALTER TABLE t ADD COLUMN b PRIMARY KEY: the table already declares a primary key`,
		},
		{
			name: "an added column with a key after an ADD PRIMARY KEY over it", dialect: "mysql",
			sql:     "CREATE TABLE t (b int);\nALTER TABLE t ADD PRIMARY KEY (a), ADD COLUMN a int PRIMARY KEY;",
			wantErr: `line 2, column 1: ALTER TABLE t ADD COLUMN a PRIMARY KEY: the table already declares a primary key`,
		},
		{
			name: "a key a MODIFY adds", dialect: "mysql",
			sql:     "CREATE TABLE t (a int PRIMARY KEY, b int);\nALTER TABLE t MODIFY COLUMN b int PRIMARY KEY;",
			wantErr: `line 2, column 1: ALTER TABLE t MODIFY b PRIMARY KEY: the table already declares a primary key`,
		},
		{
			name: "a key a MODIFY repeats", dialect: "mariadb",
			sql:     "CREATE TABLE t (a int PRIMARY KEY);\nALTER TABLE t MODIFY COLUMN a bigint PRIMARY KEY;",
			wantErr: `line 2, column 1: ALTER TABLE t MODIFY a PRIMARY KEY: the table already declares a primary key`,
		},
		{
			name: "a ClickHouse column key and a key beside the columns", dialect: "clickhouse",
			sql:     "CREATE TABLE t (a Int32 PRIMARY KEY, b Int32, PRIMARY KEY (b)) ENGINE = MergeTree;",
			wantErr: `line 1, column 1: CREATE TABLE t declares more than one primary key`,
		},
		{
			name: "a ClickHouse column key and one in the storage clause", dialect: "clickhouse",
			sql:     "CREATE TABLE t (a Int32 PRIMARY KEY, b Int32) ENGINE = MergeTree PRIMARY KEY a ORDER BY (a, b);",
			wantErr: `line 1, column 1: CREATE TABLE t declares more than one primary key`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// TestRead_OnePrimaryKey_HappyPath holds the files that look alike and declare
// one key: each server above accepts them.
func TestRead_OnePrimaryKey_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name: "a key over two columns", dialect: "postgres",
			sql: "CREATE TABLE t (a int, b int, PRIMARY KEY (a, b));",
		},
		{
			name: "a table the server skips", dialect: "postgres",
			sql:  "CREATE TABLE t (a int PRIMARY KEY);\nCREATE TABLE IF NOT EXISTS t (a int PRIMARY KEY, b int PRIMARY KEY);",
			want: []string{"a"},
		},
		{
			name: "an added column the server skips", dialect: "postgres",
			sql:  "CREATE TABLE t (a int PRIMARY KEY);\nALTER TABLE t ADD COLUMN IF NOT EXISTS a int PRIMARY KEY;",
			want: []string{"a"},
		},
		{
			name: "an added column with the only key", dialect: "postgres",
			sql:  "CREATE TABLE t (b int);\nALTER TABLE t ADD COLUMN a int PRIMARY KEY;",
			want: []string{"a"},
		},
		{
			name: "an added column under a key the statement adds first", dialect: "mysql",
			sql:  "CREATE TABLE t (b int);\nALTER TABLE t ADD PRIMARY KEY (a), ADD COLUMN a int;",
			want: []string{"a"},
		},
		{
			name: "the first key, which a MODIFY adds", dialect: "mysql",
			sql:  "CREATE TABLE t (a int NOT NULL);\nALTER TABLE t MODIFY COLUMN a int PRIMARY KEY;",
			want: []string{"a"},
		},
		{
			name: "ClickHouse columns that form one key", dialect: "clickhouse",
			sql:  "CREATE TABLE t (a Int32 PRIMARY KEY, b Int32 PRIMARY KEY) ENGINE = MergeTree;",
			want: []string{"a", "b"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Tables, qt.HasLen, 1)
			c.Assert(primaryColumns(database), qt.DeepEquals, test.want)
		})
	}
}

// primaryColumns names the columns of database that are a primary key of their
// own, in order.
func primaryColumns(database schemamodel.Database) []string {
	var names []string
	for _, field := range database.Fields {
		if field.Primary {
			names = append(names, field.Name)
		}
	}
	return names
}

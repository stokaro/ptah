package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// The reason every refusal of a temporary object gives after the statement.
const temporaryReason = `belongs to the session that creates it, and the server keeps it apart ` +
	`from the schema a file declares; leave it out of the schema file`

// TestRead_TemporaryObject_FailurePath reads statements that create an object
// in the schema the server keeps temporary objects in, or a trigger CREATE
// TEMP makes temporary. Measured on sqlite3 3.54.0, each leaves sqlite_schema
// without the object and puts it in sqlite_temp_schema; PostgreSQL 18.7
// creates each in the session's pg_temp_N schema with relpersistence t.
// Without the refusal each is read as an object of the schema, and a plan
// leaves the database without it.
func TestRead_TemporaryObject_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "SQLite, a table in temp", dialect: "sqlite",
			sql:     "CREATE TABLE temp.t (a INTEGER);",
			wantErr: `line 1, column 1: CREATE TABLE temp.t, in the temporary schema temp: a temporary table ` + temporaryReason,
		},
		{
			name: "SQLite, a table in TEMP", dialect: "sqlite",
			sql:     "CREATE TABLE TEMP.t (a INTEGER);",
			wantErr: `line 1, column 1: CREATE TABLE TEMP.t, in the temporary schema TEMP: a temporary table ` + temporaryReason,
		},
		{
			name: "SQLite, a table in a quoted temp", dialect: "sqlite",
			sql:     `CREATE TABLE "temp".t (a INTEGER);`,
			wantErr: `line 1, column 1: CREATE TABLE "temp".t, in the temporary schema "temp": a temporary table ` + temporaryReason,
		},
		{
			name: "SQLite, a table in a bracketed Temp", dialect: "sqlite",
			sql:     "CREATE TABLE [Temp].t (a INTEGER);",
			wantErr: `line 1, column 1: CREATE TABLE \[Temp\].t, in the temporary schema \[Temp\]: a temporary table ` + temporaryReason,
		},
		{
			name: "SQLite, a table in temp after a table of the name", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE TABLE temp.t (b INTEGER);\nCREATE INDEX i ON t (b);",
			wantErr: `line 2, column 1: CREATE TABLE temp.t, in the temporary schema temp: a temporary table ` + temporaryReason,
		},
		{
			name: "SQLite, a view in temp", dialect: "sqlite",
			sql:     "CREATE VIEW temp.v AS SELECT 1 AS x;",
			wantErr: `line 1, column 1: CREATE VIEW temp.v, in the temporary schema temp: a temporary view ` + temporaryReason,
		},
		{
			name: "SQLite, a trigger named in temp", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE TRIGGER temp.g AFTER INSERT ON t BEGIN SELECT 1; END;",
			wantErr: `line 2, column 1: CREATE TRIGGER g ON temp.t, in the temporary schema temp: a temporary trigger ` + temporaryReason,
		},
		{
			name: "SQLite, a trigger on a table in temp", dialect: "sqlite",
			sql:     "CREATE TRIGGER g AFTER INSERT ON temp.t BEGIN SELECT 1; END;",
			wantErr: `line 1, column 1: CREATE TRIGGER g ON temp.t, in the temporary schema temp: a temporary trigger ` + temporaryReason,
		},
		{
			name: "SQLite, TEMP TRIGGER", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE TEMP TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END;",
			wantErr: `line 2, column 1: CREATE TEMP TRIGGER: a temporary trigger ` + temporaryReason,
		},
		{
			name: "SQLite, TEMPORARY TRIGGER IF NOT EXISTS", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE TEMPORARY TRIGGER IF NOT EXISTS g AFTER INSERT ON t BEGIN SELECT 1; END;",
			wantErr: `line 2, column 1: CREATE TEMPORARY TRIGGER: a temporary trigger ` + temporaryReason,
		},
		{
			name: "PostgreSQL, a table in pg_temp", dialect: "postgres",
			sql:     "CREATE TABLE pg_temp.t (a int);",
			wantErr: `line 1, column 1: CREATE TABLE pg_temp.t, in the temporary schema pg_temp: a temporary table ` + temporaryReason,
		},
		{
			name: "PostgreSQL, a table in an unquoted PG_TEMP", dialect: "postgres",
			sql:     "CREATE TABLE PG_TEMP.t (a int);",
			wantErr: `line 1, column 1: CREATE TABLE PG_TEMP.t, in the temporary schema PG_TEMP: a temporary table ` + temporaryReason,
		},
		{
			name: "PostgreSQL, a view in pg_temp", dialect: "postgres",
			sql:     "CREATE VIEW pg_temp.v AS SELECT 1 AS x;",
			wantErr: `line 1, column 1: CREATE VIEW pg_temp.v, in the temporary schema pg_temp: a temporary view ` + temporaryReason,
		},
		{
			name: "PostgreSQL, a sequence in pg_temp", dialect: "postgres",
			sql:     "CREATE SEQUENCE pg_temp.s;",
			wantErr: `line 1, column 1: CREATE SEQUENCE pg_temp.s, in the temporary schema pg_temp: a temporary sequence ` + temporaryReason,
		},
		{
			name: "PostgreSQL, an index on a table in pg_temp", dialect: "postgres",
			sql:     "CREATE TABLE t (a int);\nCREATE INDEX i ON pg_temp.t (a);",
			wantErr: `line 2, column 1: CREATE INDEX i ON pg_temp.t, in the temporary schema pg_temp: a temporary index ` + temporaryReason,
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

// TestRead_TemporaryObject_HappyPath is the control set: a schema of another
// name is read as declared. SQLite's main is its default schema, and on
// PostgreSQL a schema named temp, or a quoted "PG_TEMP", is an ordinary schema:
// measured on PostgreSQL 18.7, `CREATE SCHEMA temp; CREATE TABLE temp.tt (a
// int)` creates a table with relpersistence p.
func TestRead_TemporaryObject_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name: "SQLite, a table in main", dialect: "sqlite",
			sql:  "CREATE TABLE main.t (a INTEGER);",
			want: []string{"main.t"},
		},
		{
			name: "PostgreSQL, a table in a schema named temp", dialect: "postgres",
			sql:  "CREATE SCHEMA temp;\nCREATE TABLE temp.t (a int);",
			want: []string{"temp.t"},
		},
		{
			name: "PostgreSQL, a table in a quoted PG_TEMP", dialect: "postgres",
			sql:  "CREATE SCHEMA \"PG_TEMP\";\nCREATE TABLE \"PG_TEMP\".t (a int);",
			want: []string{"PG_TEMP.t"},
		},
		{
			name: "MySQL, a table in a database named temp", dialect: "mysql",
			sql:  "CREATE DATABASE temp;\nCREATE TABLE temp.t (a int);",
			want: []string{"temp.t"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(qualifiedTableNames(database), qt.DeepEquals, test.want)
		})
	}
}

// qualifiedTableNames is each table database declares, qualified with its
// schema where it has one, in the order the read declared them.
func qualifiedTableNames(database schemamodel.Database) []string {
	names := make([]string, 0, len(database.Tables))
	for _, table := range database.Tables {
		names = append(names, schemamodel.QualifyTableName(table.Schema, table.Name))
	}
	return names
}

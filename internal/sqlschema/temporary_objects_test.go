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
// TEMP makes temporary, or a table whose name makes it temporary. Measured on
// sqlite3 3.54.0, each leaves sqlite_schema without the object and puts it in
// sqlite_temp_schema; PostgreSQL 18.7 creates each in the session's pg_temp_N
// schema with relpersistence t, and refuses one in another session's
// pg_temp_N. YugabyteDB 2026.1.2 and CockroachDB v26.4.2 name the session's
// schema pg_temp_<uuid>_2 and pg_temp_<session>_1. SQL Server 2025 creates
// #t, ##g and [#q] in tempdb, and so do tempdb.dbo.t and tempdb..t run from
// another database. ClickHouse 26.11.9.22 hides a table or a view
// created in _temporary_and_external_tables from system.tables and drops it on
// restart. Without the refusal each is read as an object of the schema, and a
// plan leaves the database without it.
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
		{
			name: "PostgreSQL, a table in a session's pg_temp_3", dialect: "postgres",
			sql:     "CREATE TABLE pg_temp_3.t (a int);",
			wantErr: `line 1, column 1: CREATE TABLE pg_temp_3.t, in the temporary schema pg_temp_3: a temporary table ` + temporaryReason,
		},
		{
			name: "PostgreSQL, a view in an unquoted PG_TEMP_3", dialect: "postgres",
			sql:     "CREATE VIEW PG_TEMP_3.v AS SELECT 1 AS x;",
			wantErr: `line 1, column 1: CREATE VIEW PG_TEMP_3.v, in the temporary schema PG_TEMP_3: a temporary view ` + temporaryReason,
		},
		{
			name: "PostgreSQL, a sequence in pg_temp_3", dialect: "postgres",
			sql:     "CREATE SEQUENCE pg_temp_3.s;",
			wantErr: `line 1, column 1: CREATE SEQUENCE pg_temp_3.s, in the temporary schema pg_temp_3: a temporary sequence ` + temporaryReason,
		},
		{
			name: "PostgreSQL, an index on a table in pg_temp_3", dialect: "postgres",
			sql:     "CREATE TABLE t (a int);\nCREATE INDEX i ON pg_temp_3.t (a);",
			wantErr: `line 2, column 1: CREATE INDEX i ON pg_temp_3.t, in the temporary schema pg_temp_3: a temporary index ` + temporaryReason,
		},
		{
			name: "YugabyteDB, a table in pg_temp", dialect: "yugabytedb",
			sql:     "CREATE TABLE pg_temp.t (a int);",
			wantErr: `line 1, column 1: CREATE TABLE pg_temp.t, in the temporary schema pg_temp: a temporary table ` + temporaryReason,
		},
		{
			name: "YugabyteDB, a view in a session's schema", dialect: "yugabytedb",
			sql:     "CREATE VIEW pg_temp_e8e8898b1b7f4b77b27afdaf60a4d437_2.v AS SELECT 1 AS x;",
			wantErr: `line 1, column 1: CREATE VIEW pg_temp_e8e8898b1b7f4b77b27afdaf60a4d437_2.v, in the temporary schema pg_temp_e8e8898b1b7f4b77b27afdaf60a4d437_2: a temporary view ` + temporaryReason,
		},
		{
			name: "CockroachDB, a sequence in pg_temp", dialect: "cockroachdb",
			sql:     "CREATE SEQUENCE pg_temp.s;",
			wantErr: `line 1, column 1: CREATE SEQUENCE pg_temp.s, in the temporary schema pg_temp: a temporary sequence ` + temporaryReason,
		},
		{
			name: "CockroachDB, a table in a session's schema", dialect: "cockroachdb",
			sql:     "CREATE TABLE pg_temp_1796627498815921053_1.t (a int);",
			wantErr: `line 1, column 1: CREATE TABLE pg_temp_1796627498815921053_1.t, in the temporary schema pg_temp_1796627498815921053_1: a temporary table ` + temporaryReason,
		},
		{
			name: "ClickHouse, a Memory table in _temporary_and_external_tables", dialect: "clickhouse",
			sql:     "CREATE TABLE _temporary_and_external_tables.t5 (a UInt8) ENGINE = Memory;",
			wantErr: `line 1, column 1: CREATE TABLE _temporary_and_external_tables.t5, in the temporary database _temporary_and_external_tables: a temporary table ` + temporaryReason,
		},
		{
			name: "ClickHouse, a quoted MergeTree table in _temporary_and_external_tables", dialect: "clickhouse",
			sql:     "CREATE TABLE `_temporary_and_external_tables`.t6 (a UInt8) ENGINE = MergeTree ORDER BY a;",
			wantErr: "line 1, column 1: CREATE TABLE `_temporary_and_external_tables`.t6, in the temporary database `_temporary_and_external_tables`: a temporary table " + temporaryReason,
		},
		{
			name: "ClickHouse, a view in _temporary_and_external_tables", dialect: "clickhouse",
			sql:     "CREATE VIEW _temporary_and_external_tables.v AS SELECT 1 AS x;",
			wantErr: `line 1, column 1: CREATE VIEW _temporary_and_external_tables.v, in the temporary database _temporary_and_external_tables: a temporary view ` + temporaryReason,
		},
		{
			name: "SQL Server, a local temporary table", dialect: "sqlserver",
			sql:     "CREATE TABLE #t (a int);",
			wantErr: `line 1, column 1: CREATE TABLE #t: a temporary table ` + temporaryReason,
		},
		{
			name: "SQL Server, a global temporary table", dialect: "sqlserver",
			sql:     "CREATE TABLE ##g (a int);",
			wantErr: `line 1, column 1: CREATE TABLE ##g: a temporary table ` + temporaryReason,
		},
		{
			name: "SQL Server, a bracketed temporary table in dbo", dialect: "sqlserver",
			sql:     "CREATE TABLE dbo.[#q] (a int);",
			wantErr: `line 1, column 1: CREATE TABLE dbo.\[#q\]: a temporary table ` + temporaryReason,
		},
		{
			name: "SQL Server, a table in tempdb with a schema", dialect: "sqlserver",
			sql:     "CREATE TABLE tempdb.dbo.t4 (a int);",
			wantErr: `line 1, column 1: CREATE TABLE tempdb.dbo.t4, in the temporary database tempdb: a temporary table ` + temporaryReason,
		},
		{
			name: "SQL Server, a table in a bracketed TempDB with an empty schema", dialect: "sqlserver",
			sql:     "CREATE TABLE [TempDB]..t3 (a int);",
			wantErr: `line 1, column 1: CREATE TABLE \[TempDB\]..t3, in the temporary database \[TempDB\]: a temporary table ` + temporaryReason,
		},
		{
			name: "SQL Server, a view in tempdb", dialect: "sqlserver",
			sql:     "CREATE VIEW tempdb.dbo.v AS SELECT 1 AS x;",
			wantErr: `line 1, column 1: CREATE VIEW tempdb.dbo.v, in the temporary database tempdb: a temporary view ` + temporaryReason,
		},
		{
			name: "SQL Server, an index on a table in tempdb", dialect: "sqlserver",
			sql:     "CREATE TABLE t (a int);\nCREATE INDEX i ON tempdb..t (a);",
			wantErr: `line 2, column 1: CREATE INDEX i ON tempdb..t, in the temporary database tempdb: a temporary index ` + temporaryReason,
		},
		{
			name: "SQL Server, an index on a temporary table", dialect: "sqlserver",
			sql:     "CREATE TABLE t (a int);\nCREATE INDEX i ON #t (a);",
			wantErr: `line 2, column 1: CREATE INDEX i ON #t: a temporary index ` + temporaryReason,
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
// PostgreSQL a schema named temp, or a quoted "PG_TEMP" or "PG_TEMP_3", is an
// ordinary schema: measured on PostgreSQL 18.7, `CREATE SCHEMA temp; CREATE
// TABLE temp.tt (a int)` creates a table with relpersistence p. A number sign
// makes a table temporary only at the start of its name, and only on SQL
// Server: sqlite3 3.54.0 keeps a table "#t" in sqlite_schema.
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
		{
			name: "PostgreSQL, a table in a quoted PG_TEMP_3", dialect: "postgres",
			sql:  "CREATE SCHEMA \"PG_TEMP_3\";\nCREATE TABLE \"PG_TEMP_3\".t (a int);",
			want: []string{"PG_TEMP_3.t"},
		},
		{
			name: "ClickHouse, a table in a database whose name differs in case", dialect: "clickhouse",
			sql:  "CREATE DATABASE _TEMPORARY_AND_EXTERNAL_TABLES;\nCREATE TABLE _TEMPORARY_AND_EXTERNAL_TABLES.t (a UInt8) ENGINE = Memory;",
			want: []string{"_TEMPORARY_AND_EXTERNAL_TABLES.t"},
		},
		{
			name: "SQL Server, a table whose name holds a number sign", dialect: "sqlserver",
			sql:  "CREATE TABLE [t#1] (a int);",
			want: []string{"t#1"},
		},
		{
			name: "SQLite, a table whose name begins with a number sign", dialect: "sqlite",
			sql:  "CREATE TABLE \"#t\" (a INTEGER);",
			want: []string{"#t"},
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

func TestReadWith_TemporaryTypeOrRoutine_FailurePath(t *testing.T) {
	for _, test := range []struct {
		sql, statement, schema, kind string
	}{
		{"CREATE FUNCTION pg_temp.f() RETURNS int LANGUAGE sql AS 'select 1';", "CREATE FUNCTION pg_temp.f", "pg_temp", "function"},
		{"CREATE PROCEDURE pg_temp.p() LANGUAGE sql AS 'select 1';", "CREATE PROCEDURE pg_temp.p", "pg_temp", "procedure"},
		{"CREATE TYPE pg_temp.mood AS ENUM ('a','b');", "CREATE TYPE pg_temp.mood", "pg_temp", "type"},
		{"CREATE DOMAIN pg_temp.d AS int;", "CREATE DOMAIN pg_temp.d", "pg_temp", "domain"},
		{"CREATE TYPE pg_temp.ct AS (a int);", "CREATE TYPE pg_temp.ct", "pg_temp", "composite type"},
		{"CREATE TYPE pg_temp_3.r AS RANGE (subtype = int4);", "CREATE TYPE pg_temp_3.r", "pg_temp_3", "range type"},
		{"CREATE MATERIALIZED VIEW pg_temp.mv AS SELECT 1 AS a;", "CREATE MATERIALIZED VIEW pg_temp.mv", "pg_temp", "materialized view"},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			_, err := readWithBuiltinOwners(c, "CREATE TABLE t(a int);\n"+test.sql, "postgres")
			c.Assert(err, qt.ErrorMatches, "line 2, column 1: "+test.statement+", in the temporary schema "+test.schema+": a temporary "+test.kind+" "+temporaryReason)
		})
	}
}

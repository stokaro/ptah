package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlschema"
)

// SQLite takes a schema on the name in CREATE INDEX, and it is the schema of
// the index's table. Measured on sqlite3 3.54.0: `CREATE INDEX main.i ON t`
// and `CREATE INDEX "Main".i ON t` create the index on main.t, and `CREATE
// INDEX temp.i ON t` answers `cannot create a TEMP index on non-TEMP table
// "t"` where only main holds t, and indexes a temporary t where one exists.
// `CREATE INDEX main.i ON main.t` answers a syntax error.
// The parser read the schema as the index's whole name and answered
// "expected ON after index name".

// TestRead_IndexNameSchema_HappyPath reads an index whose name carries its
// table's schema, and states each index as `<table>.<name>`.
func TestRead_IndexNameSchema_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name: "SQLite, an index named in main", dialect: "sqlite",
			sql:  "CREATE TABLE t (a INTEGER);\nCREATE INDEX main.i ON t (a);",
			want: []string{"t.i"},
		},
		{
			name: "SQLite, an index named in a quoted Main", dialect: "sqlite",
			sql:  "CREATE TABLE t (a INTEGER);\nCREATE INDEX \"Main\".i ON t (a);",
			want: []string{"t.i"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			names := make([]string, 0, len(database.Indexes))
			for _, index := range database.Indexes {
				names = append(names, index.TableName+"."+index.Name)
			}
			c.Assert(names, qt.DeepEquals, test.want)
		})
	}
}

// TestRead_IndexNameSchema_FailurePath reads a schema on an index's name that
// the server refuses or makes temporary.
func TestRead_IndexNameSchema_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "SQLite, an index named in temp", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE INDEX temp.i ON t (a);",
			wantErr: `line 2, column 1: CREATE INDEX i ON temp.t, in the temporary schema temp: a temporary index ` + temporaryReason,
		},
		{
			name: "SQLite, IF NOT EXISTS on an index named in TEMP", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE INDEX IF NOT EXISTS TEMP.i ON t (a);",
			wantErr: `line 2, column 1: CREATE INDEX i ON TEMP.t, in the temporary schema TEMP: a temporary index ` + temporaryReason,
		},
		{
			name: "SQLite, an index named in a schema on a table that names one", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE INDEX main.i ON main.t (a);",
			wantErr: `index main.i names a schema, and so does its table main.t; the index is in its table's schema, so name the schema once, on the index`,
		},
		{
			name: "PostgreSQL, an index named in a schema", dialect: "postgres",
			sql:     "CREATE TABLE t (a int);\nCREATE INDEX public.i ON t (a);",
			wantErr: `index name public.i names a schema, and an index here is in its table's schema; write the index's name alone and qualify its table`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Indexes, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}

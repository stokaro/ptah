package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlschema"
)

// A temporary table or view belongs to the session that creates it, and the
// server keeps it apart from the schema: measured on sqlite3 3.54.0, `CREATE
// TEMP TABLE t (a INTEGER)` leaves sqlite_schema empty and puts t in
// sqlite_temp_schema, and an index a later statement writes on t lands on the
// temporary table rather than on a table t of the schema. The read refuses
// the statement by name, saying why, rather than as a parse error.
func TestRead_TemporaryRelation_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "SQLite, TEMP TABLE", dialect: "sqlite",
			sql: "CREATE TEMP TABLE t (a INTEGER);",
			wantErr: `line 1, column 13: CREATE TEMP TABLE: a temporary table belongs to the session that creates it, ` +
				`and the server keeps it apart from the schema a file declares; leave it out of the schema file`,
		},
		{
			name: "SQLite, TEMPORARY TABLE after a table of the name", dialect: "sqlite",
			sql: "CREATE TABLE t (a INTEGER);\nCREATE TEMPORARY TABLE t (b INTEGER);\nCREATE INDEX i ON t (b);",
			wantErr: `line 2, column 18: CREATE TEMPORARY TABLE: a temporary table belongs to the session that creates it, ` +
				`and the server keeps it apart from the schema a file declares; leave it out of the schema file`,
		},
		{
			name: "SQLite, TEMP VIEW", dialect: "sqlite",
			sql: "CREATE TEMP VIEW v AS SELECT 1;",
			wantErr: `line 1, column 13: CREATE TEMP VIEW: a temporary view belongs to the session that creates it, ` +
				`and the server keeps it apart from the schema a file declares; leave it out of the schema file`,
		},
		{
			name: "PostgreSQL, TEMP TABLE", dialect: "postgres",
			sql: "CREATE TEMP TABLE t (a int);",
			wantErr: `line 1, column 13: CREATE TEMP TABLE: a temporary table belongs to the session that creates it, ` +
				`and the server keeps it apart from the schema a file declares; leave it out of the schema file`,
		},
		{
			name: "MySQL, TEMPORARY TABLE", dialect: "mysql",
			sql: "CREATE TEMPORARY TABLE t (a int);",
			wantErr: `line 1, column 18: CREATE TEMPORARY TABLE: a temporary table belongs to the session that creates it, ` +
				`and the server keeps it apart from the schema a file declares; leave it out of the schema file`,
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

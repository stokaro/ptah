package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// An index on a table keeps being read on a server that indexes no view,
// beside a view the statement does not name.
func TestRead_IndexOnView_HappyPath(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte("CREATE TABLE t (a INTEGER);\nCREATE VIEW v AS SELECT a FROM t;\nCREATE INDEX i ON t (a);"), "sqlite")

	c.Assert(err, qt.IsNil)
	c.Assert(indexTablesOf(database), qt.DeepEquals, map[string]string{"i": "t"})
}

// SQL Server indexes a view WITH SCHEMABINDING, measured on SQL Server 2025
// (17.0.5065.9), so an index a SQL file writes on such a view another source of
// the load declares is read. A SQL file declares no such view: the reader takes
// no WITH clause on CREATE VIEW.
func TestReadOnto_IndexOnView_HappyPath(t *testing.T) {
	c := qt.New(t)
	merged := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "t", Schema: "dbo", StructName: "DboT"}},
		Views:  []schemamodel.View{{Name: "dbo.v", Body: "SELECT a FROM dbo.t", Attributes: []string{"SCHEMABINDING"}}},
	}
	document := sqlschema.NewDocument(merged)

	database, _, err := sqlschema.ReadOnto([]byte("CREATE UNIQUE INDEX i ON dbo.v (a);"), "sqlserver", document)

	c.Assert(err, qt.IsNil)
	c.Assert(indexTablesOf(database), qt.DeepEquals, map[string]string{"i": "dbo.v"})
}

// Every other server refuses an index on a view, measured with `CREATE INDEX i
// ON v (a)` after `CREATE VIEW v AS SELECT a FROM t`: SQLite 3.54 answers
// "views may not be indexed", whatever the case of the name and with IF NOT
// EXISTS, PostgreSQL 18.7 "cannot create index on relation", MySQL 26.10 and
// MariaDB 12.3.4 ERROR 1347, CockroachDB v26.4 "is not a table or materialized
// view", and Oracle Free 23.26 ORA-01702. Read as an index of a table no
// source declares, the file plans an index the server refuses at apply time.
func TestRead_IndexOnView_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "SQLite", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE VIEW v AS SELECT a FROM t;\nCREATE INDEX i ON v (a);",
			wantErr: `line 3, column 1: CREATE INDEX i ON v: v is a view, and the server indexes no view`,
		},
		{
			name: "SQLite, the name in another case, IF NOT EXISTS", dialect: "sqlite",
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE VIEW v AS SELECT a FROM t;\nCREATE UNIQUE INDEX IF NOT EXISTS i ON main.V (a);",
			wantErr: `line 3, column 1: CREATE INDEX i ON main.V: main.V is a view, and the server indexes no view`,
		},
		{
			// Msg 1939: Cannot create index on view 'v' because the view is
			// not schema bound.
			name: "SQL Server, a view without SCHEMABINDING", dialect: "sqlserver",
			sql:     "CREATE TABLE dbo.t (a int NOT NULL);\nGO\nCREATE VIEW dbo.v AS SELECT a FROM dbo.t;\nGO\nCREATE UNIQUE INDEX i ON dbo.v (a);",
			wantErr: `line 5, column 1: CREATE INDEX i ON dbo.v: dbo.v is a view without SCHEMABINDING, and the server indexes only a view with it`,
		},
		{
			name: "PostgreSQL", dialect: "postgres",
			sql:     "CREATE TABLE t (a int);\nCREATE VIEW v AS SELECT a FROM t;\nCREATE INDEX i ON v (a);",
			wantErr: `line 3, column 1: CREATE INDEX i ON v: v is a view, and the server indexes no view`,
		},
		{
			name: "MySQL", dialect: "mysql",
			sql:     "CREATE TABLE t (a int);\nCREATE VIEW v AS SELECT a FROM t;\nCREATE INDEX i ON v (a);",
			wantErr: `line 3, column 1: CREATE INDEX i ON v: v is a view, and the server indexes no view`,
		},
		{
			name: "CockroachDB", dialect: "cockroachdb",
			sql:     "CREATE TABLE t (a int);\nCREATE VIEW v AS SELECT a FROM t;\nCREATE INDEX i ON v (a);",
			wantErr: `line 3, column 1: CREATE INDEX i ON v: v is a view, and the server indexes no view`,
		},
		{
			name: "Oracle", dialect: "oracle",
			sql:     "CREATE TABLE t (a NUMBER);\nCREATE VIEW v AS SELECT a FROM t;\nCREATE INDEX i ON v (a);",
			wantErr: `line 3, column 1: CREATE INDEX i ON v: v is a view, and the server indexes no view`,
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

// A view an earlier file of a schema directory declares is a view to the index
// a later file writes, as the server runs the files as one script.
func TestReadOnto_IndexOnView_FailurePath(t *testing.T) {
	c := qt.New(t)
	merged := &schemamodel.Database{}
	document := sqlschema.NewDocument(merged)
	first, _, err := sqlschema.ReadOnto([]byte("CREATE TABLE t (a INTEGER);\nCREATE VIEW v AS SELECT a FROM t;"), "sqlite", document)
	c.Assert(err, qt.IsNil)
	*merged = first

	database, statements, err := sqlschema.ReadOnto([]byte("CREATE INDEX i ON v (a);"), "sqlite", document)

	c.Assert(err, qt.ErrorMatches, `line 1, column 1: CREATE INDEX i ON v: v is a view, and the server indexes no view`)
	c.Assert(database.Indexes, qt.HasLen, 0)
	c.Assert(statements, qt.IsNil)
}

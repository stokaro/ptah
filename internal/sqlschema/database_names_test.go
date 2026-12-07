package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/sqlschema"
)

// TestRead_DatabaseName_FailurePath reads a SQL Server schema file that names
// an object in another database, or on a linked server. A schema file
// declares the objects of the one database it is applied to, so the read
// refuses the name as a feature it lacks. Measured on SQL Server 2025:
// `CREATE TABLE otherdb.dbo.t5 (a int)` creates t5 in otherdb. Without the
// refusal the file is read as a table of its own database in a schema named
// otherdb.dbo, and a plan creates a table the database never holds.
func TestRead_DatabaseName_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name: "another database",
			sql:  "CREATE TABLE otherdb.dbo.t5 (a int);",
			wantErr: `line 1, column 14: unsupported feature: otherdb.dbo.t5 names database otherdb, and a schema file ` +
				`declares the objects of the one database it is applied to; write the name without the database`,
		},
		{
			name: "a linked server",
			sql:  "CREATE TABLE srv.app.dbo.t (a int);",
			wantErr: `line 1, column 14: unsupported feature: srv.app.dbo.t names an object on the linked server srv, ` +
				`and a schema file declares the objects of one database; write the name without the server and the database`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := sqlschema.Read([]byte(test.sql), "sqlserver")

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}

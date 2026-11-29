package mysqlconnect_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/connector/mysqlconnect"
	"ptah.run/internal/dbschema/dbtest"
)

// Names the server is asked about keep the database an unqualified name is
// in. A non-ASCII name sends the probe to the server, and the classes it
// answers must not replace the connection's database: a grant the read
// qualifies with mn_é and a revoke written unqualified then key the same table.
// An ASCII schema reaches no server and keeps the database too.
func TestResolveIdentifierSemantics_KeepsTheDefaultSchema(t *testing.T) {
	tests := []struct {
		name      string
		names     []string
		wantExecs int
	}{
		{name: "a name the server is asked about", names: []string{"mn_é", "a", "idx_naïve"}, wantExecs: 3},
		{name: "ASCII names alone", names: []string{"a", "idx"}, wantExecs: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenWithExec(c, nil, func(string, []driver.NamedValue) (driver.Result, error) {
				return driver.RowsAffected(0), nil
			})
			info := catalog.ServerInfo{Dialect: platform.MySQL, Schema: "mn_é", IdentifierSemantics: identifier.ForDialect(platform.MySQL)}
			info.IdentifierSemantics.DefaultSchema = "mn_é"

			semantics, err := mysqlconnect.Service{}.ResolveIdentifierSemantics(c.Context(), db.SQL, info, test.names)

			c.Assert(err, qt.IsNil)
			c.Assert(semantics.DefaultSchema, qt.Equals, "mn_é")
			c.Assert(db.ExecCount(), qt.Equals, test.wantExecs)
		})
	}
}

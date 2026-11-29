package mssql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin/internal/dialects/mssql"
)

// A schema's permissions are listed one by one, and ALL on a table stays as
// written: SQL Server takes it there, and grants the table's list.
func TestMSSQL_SchemaAll_HappyPath(t *testing.T) {
	rows := []struct {
		name string
		node ast.Node
		want string
	}{
		{
			name: "a schema grant that lists its permissions",
			node: ast.NewGrantPrivilege("app", "SCHEMA", "reporting", []string{"SELECT", "VIEW DEFINITION"}),
			want: "GRANT SELECT, VIEW DEFINITION ON SCHEMA::[reporting] TO [app];\n",
		},
		{
			name: "ALL on a table",
			node: ast.NewGrantPrivilege("app", "TABLE", "dbo.orders", []string{"ALL"}),
			want: "GRANT ALL ON [dbo].[orders] TO [app];\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := mssql.New().Render(row.node)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, row.want)
		})
	}
}

// SQL Server answers a GRANT, a REVOKE and a DENY of ALL on a schema with Msg
// 4623, measured on SQL Server 2025, so each is refused before a plan runs
// rather than written for the server to stop at.
func TestMSSQL_SchemaAll_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		node    ast.Node
		wantErr string
	}{
		{
			name:    "GRANT ALL",
			node:    ast.NewGrantPrivilege("app", "SCHEMA", "dbo", []string{"ALL"}),
			wantErr: `unsupported feature: GRANT ALL ON SCHEMA dbo: sqlserver has no ALL permission on a schema \(Msg 4623\); list the permissions instead, .*`,
		},
		{
			name:    "GRANT ALL PRIVILEGES beside another permission",
			node:    ast.NewGrantPrivilege("app", "schema", "dbo", []string{"SELECT", "all  privileges"}),
			wantErr: `unsupported feature: GRANT ALL PRIVILEGES ON SCHEMA dbo: .*`,
		},
		{
			name:    "REVOKE ALL",
			node:    ast.NewRevokePrivilege("app", "SCHEMA", "dbo", []string{"ALL"}),
			wantErr: `unsupported feature: REVOKE ALL ON SCHEMA dbo: .*`,
		},
		{
			name:    "DENY ALL",
			node:    ast.NewDenyPrivilege("app", "SCHEMA", "dbo", []string{"ALL"}),
			wantErr: `unsupported feature: DENY ALL ON SCHEMA dbo: .*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := mssql.New().Render(row.node)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(sql, qt.Equals, "")
		})
	}
}

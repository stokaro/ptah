package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// privilegeChanges is what a comparison of declared with held plans for
// privileges, as lines naming the statement and its target.
func privilegeChanges(c *qt.C, conn schemadiff.Connection, declared schemamodel.Database, held ...catalog.Grant) []string {
	c.Helper()
	declared.Tables = []schemamodel.Table{{StructName: "O", Name: "Orders", Schema: "dbo"}}
	declared.Fields = []schemamodel.Field{{StructName: "O", Name: "id", Type: "int"}}
	declared.Roles = []schemamodel.Role{{Name: "app"}}
	database := &catalog.Database{
		Schemas: []catalog.Schema{{Name: "dbo"}},
		Tables:  []catalog.Table{{Name: "Orders", Schema: "dbo", Columns: []catalog.Column{{Name: "id", DataType: "int"}}}},
		Roles:   []catalog.Role{{Name: "app"}},
		Grants:  held,
	}
	diff, err := schemadiff.CompareWithDatabase(c.Context(), conn, &declared, database, nil, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	var changes []string
	for _, ref := range diff.GrantsAdded {
		changes = append(changes, "GRANT "+ref.Privilege+" "+ref.ObjectName)
	}
	for _, ref := range diff.GrantsRemoved {
		changes = append(changes, "REVOKE "+ref.Privilege+" "+ref.ObjectName)
	}
	for _, ref := range diff.DeniesAdded {
		changes = append(changes, "DENY "+ref.Privilege+" "+ref.ObjectName)
	}
	return changes
}

// TestCompareWithDatabase_PairsAPrivilegeNamedInAnotherCase declares each kind
// of privilege statement under a name in another letter case than the held
// privilege has. A case-insensitive database holds one privilege under both
// names. A case-sensitive one holds two, so its rows are the control.
func TestCompareWithDatabase_PairsAPrivilegeNamedInAnotherCase(t *testing.T) {
	onOrders := func(role string, denied bool) catalog.Grant {
		return catalog.Grant{Role: role, Privilege: "SELECT", ObjectType: "TABLE", Schema: "dbo", ObjectName: "Orders", Denied: denied, IsPartialRevoke: denied}
	}
	onID := onOrders("app", true)
	onID.Column = "id"
	tests := []struct {
		name                 string
		declared             schemamodel.Database
		held                 catalog.Grant
		insensitive, exactly []string
	}{
		{
			name: "a DENY on a table", held: onOrders("app", true),
			declared: schemamodel.Database{DeniedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "dbo.ORDERS"}}},
			exactly:  []string{"DENY SELECT dbo.ORDERS"},
		},
		{
			name: "a DENY on a column", held: onID,
			declared: schemamodel.Database{DeniedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "DBO.Orders", Columns: []string{"ID"}}}},
			exactly:  []string{"DENY SELECT DBO.Orders"},
		},
		{
			name:     "a DENY on an object the read does not list",
			held:     catalog.Grant{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", Schema: "dbo", ObjectName: "Vault", Denied: true, IsPartialRevoke: true},
			declared: schemamodel.Database{DeniedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "dbo.VAULT"}}},
			exactly:  []string{"DENY SELECT dbo.VAULT"},
		},
		{
			name: "a REVOKE", held: onOrders("PUBLIC", false),
			declared:    schemamodel.Database{RevokedGrants: []schemamodel.Grant{{Role: "PUBLIC", Privileges: []string{"SELECT"}, OnTable: "dbo.ORDERS"}}},
			insensitive: []string{"REVOKE SELECT dbo.Orders"},
		},
		{
			name: "a GRANT on a schema", held: catalog.Grant{Role: "app", Privilege: "EXECUTE", ObjectType: "SCHEMA", ObjectName: "dbo"},
			declared: schemamodel.Database{Grants: []schemamodel.Grant{{Role: "app", Privileges: []string{"EXECUTE"}, OnSchema: "DBO"}}},
			exactly:  []string{"GRANT EXECUTE DBO", "REVOKE EXECUTE dbo"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(privilegeChanges(c, caseInsensitiveDatabase, test.declared, test.held), qt.DeepEquals, test.insensitive)
			c.Assert(privilegeChanges(c, caseSensitiveDatabase, test.declared, test.held), qt.DeepEquals, test.exactly)
		})
	}
}

package planner_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// Oracle adds a key to a table of another account only while the owner of the
// referencing table has REFERENCES on it, so the plan and the render of an empty
// database grant it before the key. PUBLIC gives it to every owner, and the owner
// of a table written without a schema is the connected account, which a grant names
// and the table does not. Another grant stays after the keys.
func TestPlanAndRender_GrantWhatAnOracleKeyNeedsFirst(t *testing.T) {
	tests := []struct {
		name                                         string
		usersSchema, ordersSchema, role              string
		grantsReferences, addsKey, grantsToTheReader string
	}{
		{
			name: "the owner of the referencing table", ordersSchema: "app", role: "app",
			grantsReferences:  "GRANT REFERENCES ON users TO app",
			addsKey:           "ALTER TABLE app.orders ADD CONSTRAINT fk_o FOREIGN KEY (u) REFERENCES users (id)",
			grantsToTheReader: "GRANT SELECT ON users TO reader",
		},
		{
			name: "PUBLIC", ordersSchema: "app", role: "PUBLIC",
			grantsReferences:  `GRANT REFERENCES ON users TO "PUBLIC"`,
			addsKey:           "ALTER TABLE app.orders ADD CONSTRAINT fk_o FOREIGN KEY (u) REFERENCES users (id)",
			grantsToTheReader: "GRANT SELECT ON users TO reader",
		},
		{
			name: "the connected account", usersSchema: "app", role: "ptah",
			grantsReferences:  "GRANT REFERENCES ON app.users TO ptah",
			addsKey:           "ALTER TABLE orders ADD CONSTRAINT fk_o FOREIGN KEY (u) REFERENCES app.users (id)",
			grantsToTheReader: "GRANT SELECT ON app.users TO reader",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			users := schemamodel.Table{StructName: "users", Schema: test.usersSchema, Name: "users"}
			schema := &schemamodel.Database{
				Tables: []schemamodel.Table{users, {StructName: "orders", Schema: test.ordersSchema, Name: "orders"}},
				Fields: []schemamodel.Field{
					{StructName: "users", Name: "id", Type: "INTEGER", Primary: true},
					{StructName: "orders", Name: "id", Type: "INTEGER", Primary: true},
					{StructName: "orders", Name: "u", Type: "INTEGER", Nullable: true, Foreign: users.QualifiedName() + "(id)", ForeignKeyName: "fk_o"},
				},
				Grants: []schemamodel.Grant{
					{Role: "reader", Privileges: []string{"SELECT"}, OnTable: users.QualifiedName()},
					{Role: test.role, Privileges: []string{"REFERENCES"}, OnTable: users.QualifiedName()},
				},
			}
			want := []string{test.grantsReferences, test.addsKey, test.grantsToTheReader}

			diff := must.Must(schemadiff.CompareWithDialect(c.Context(), schema, &catalog.Database{}, platform.Oracle, builtintest.Runtime()))
			planned, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), builtintest.Runtime(), diff, platform.Oracle)
			c.Assert(err, qt.IsNil)
			c.Assert(grantsAndKeys(planned), qt.DeepEquals, want)
			rendered, err := builtin.GetOrderedCreateStatements(schema, platform.Oracle)
			c.Assert(err, qt.IsNil)
			c.Assert(grantsAndKeys(rendered), qt.DeepEquals, want)
		})
	}
}

// grantsAndKeys is the GRANT and the ALTER TABLE statements among statements.
func grantsAndKeys(statements []string) []string {
	return slices.DeleteFunc(strings.Split(strings.Join(statements, ";\n"), ";\n"), func(statement string) bool {
		return !strings.HasPrefix(statement, "GRANT") && !strings.HasPrefix(statement, "ALTER")
	})
}

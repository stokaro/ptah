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

// Oracle adds a key of app.orders to a table of another account only while app
// has REFERENCES on it, so the plan and the render of an empty database grant it
// before the key. Another grant stays after the keys.
func TestPlanAndRender_GrantWhatAnOracleKeyNeedsFirst(t *testing.T) {
	c := qt.New(t)
	schema := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "users", Name: "users"}, {StructName: "orders", Schema: "app", Name: "orders"}},
		Fields: []schemamodel.Field{
			{StructName: "users", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "orders", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "orders", Name: "u", Type: "INTEGER", Nullable: true, Foreign: "users(id)", ForeignKeyName: "fk_o"},
		},
		Grants: []schemamodel.Grant{
			{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "users"},
			{Role: "app", Privileges: []string{"REFERENCES"}, OnTable: "users"},
		},
	}
	want := []string{
		"GRANT REFERENCES ON users TO app",
		"ALTER TABLE app.orders ADD CONSTRAINT fk_o FOREIGN KEY (u) REFERENCES users (id)",
		"GRANT SELECT ON users TO reader",
	}

	afterTables := func(statements []string) []string {
		return slices.DeleteFunc(strings.Split(strings.Join(statements, ";\n"), ";\n"), func(statement string) bool {
			return !strings.HasPrefix(statement, "GRANT") && !strings.HasPrefix(statement, "ALTER")
		})
	}

	diff := must.Must(schemadiff.CompareWithDialect(c.Context(), schema, &catalog.Database{}, platform.Oracle, builtintest.Runtime()))
	planned, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), builtintest.Runtime(), diff, platform.Oracle)
	c.Assert(err, qt.IsNil)
	c.Assert(afterTables(planned), qt.DeepEquals, want)
	rendered, err := builtin.GetOrderedCreateStatements(schema, platform.Oracle)
	c.Assert(err, qt.IsNil)
	c.Assert(afterTables(rendered), qt.DeepEquals, want)
}

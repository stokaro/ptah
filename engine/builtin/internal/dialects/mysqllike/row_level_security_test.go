package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin/internal/dialects/mysqllike"
	"ptah.run/internal/renderdiag"
)

// Neither engine has row-level security, and every node that asks for it is
// reported the same way: one comment line, and one omission record that `ptah
// schema validate --no-skipped` counts. Both directions of a policy and of the
// table switch are in the table, so a migration and its rollback are reported
// alike.
//
// The sink is attached to the renderer directly because the public omission
// entry point walks a schema model, which never produces the DROP and DISABLE
// nodes.
func TestRenderer_ReportsEveryRowLevelSecurityNodeAlike(t *testing.T) {
	tests := []struct {
		name string
		node ast.Node
		// sentence follows the engine's name in the comment line.
		sentence string
		want     renderdiag.Omission
	}{
		{name: "create policy", node: &ast.CreatePolicyNode{Name: "p1", Table: "users", Comment: "tenants"},
			sentence: "CREATE POLICY p1", want: renderdiag.Omission{Kind: "CREATE POLICY", Name: "p1"}},
		{name: "drop policy", node: ast.NewDropPolicy("p1", "users"),
			sentence: "DROP POLICY p1", want: renderdiag.Omission{Kind: "DROP POLICY", Name: "p1"}},
		{name: "enable", node: ast.NewAlterTableEnableRLS("users"),
			sentence: "ENABLE ROW LEVEL SECURITY on users",
			want:     renderdiag.Omission{Kind: "ENABLE ROW LEVEL SECURITY on", Name: "users"}},
		{name: "disable", node: ast.NewAlterTableDisableRLS("users"),
			sentence: "DISABLE ROW LEVEL SECURITY on users",
			want:     renderdiag.Omission{Kind: "DISABLE ROW LEVEL SECURITY on", Name: "users"}},
	}
	for dialect, upper := range map[string]string{"mysql": "MYSQL", "mariadb": "MARIADB"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				sink := &renderdiag.Sink{}
				renderer := mysqllike.New(dialect)
				renderer.ReportOmissionsTo(sink)

				sql, err := renderer.Render(test.node)

				c.Assert(err, qt.IsNil)
				c.Assert(sql, qt.Equals, "-- "+upper+": "+test.sentence+" is not generated for this target; skipped.\n")
				want := test.want
				want.Reason, want.Commented = renderdiag.ReasonUnsupported, true
				c.Assert(sink.Omissions(), qt.DeepEquals, []renderdiag.Omission{want})
			})
		}
	}
}

package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
)

func TestRenderReportsUnsupportedRoutineLanguage(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb", "oracle", "sqlserver"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			node := &ast.CreateFunctionNode{Name: "touch", Language: "plpgsql", Returns: "int", Body: "BEGIN RETURN 1; END;"}
			sql, omissions, err := builtin.RenderSQLReportingOmissions(dialect, capability.ForDialect(dialect), node)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, "declares language plpgsql")
			c.Assert(omissions, qt.HasLen, 1)
			c.Assert(omissions[0].Name, qt.Equals, "touch")
			c.Assert(omissions[0].Kind, qt.Equals, "CREATE FUNCTION")
		})
	}
}

func TestRenderReportsUnsupportedRoutineProperties(t *testing.T) {
	for _, test := range []struct {
		target, kind, volatility, access, property string
		settings                                   []string
	}{
		{"mysql", "function", "", "", "settings", []string{"search_path=public"}},
		{"mariadb", "function", "", "", "settings", []string{"search_path=public"}},
		{"oracle", "function", "", "", "settings", []string{"search_path=public"}},
		{"sqlserver", "function", "", "", "settings", []string{"search_path=public"}},
		{"postgres", "function", "IMMUTABLE", "NO SQL", "data_access", nil},
		{"postgres", "procedure", "", "CONTAINS SQL", "data_access", nil},
		{"postgres", "procedure", "STABLE", "", "volatility", nil},
	} {
		t.Run(test.target+"/"+test.property, func(t *testing.T) {
			c := qt.New(t)
			node := &ast.CreateFunctionNode{Name: "touch", Kind: test.kind, Returns: "int", Body: "BEGIN RETURN 1; END;", Volatility: test.volatility, DataAccess: test.access, Settings: test.settings}
			_, omissions, err := builtin.RenderSQLReportingOmissions(test.target, capability.ForDialect(test.target), node)
			c.Assert(err, qt.IsNil)
			c.Assert(omissions, qt.HasLen, 1)
			c.Assert(omissions[0].Name, qt.Equals, "touch")
			c.Assert(omissions[0].Property, qt.Equals, test.property)
		})
	}
}

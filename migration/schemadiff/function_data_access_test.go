package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestCompareWithDatabaseInfo_ComparesAFunctionsDataAccessAsTheTargetWritesIt
// compares a NOT DETERMINISTIC function's data access. A server with binary
// logging on and log_bin_trust_function_creators off refuses CONTAINS SQL and
// MODIFIES SQL DATA there with Error 1418, so a CREATE writes READS SQL DATA,
// and a plan written for later writes it for a server nobody knows. Only a
// plan for a connected server that accepts the cell creates the function
// again with it. Elsewhere a function holding READS SQL DATA or the declared
// cell holds what was declared, so the plan neither repeats on every run nor
// replaces the declared cell with a lesser one, and a function holding
// another cell is created again with READS SQL DATA. A declaration that
// states no data access leaves the server's alone. The function runs as its
// invoker, so replacing it changes no definer.
func TestCompareWithDatabaseInfo_ComparesAFunctionsDataAccessAsTheTargetWritesIt(t *testing.T) {
	tests := []struct {
		name        string
		dialect     string
		unchecked   bool
		forServer   bool
		declared    string
		held        string
		wantChanges []map[string]string
	}{
		{name: "mysql accepts it, plan for it", dialect: platform.MySQL, unchecked: true, forServer: true,
			declared: "CONTAINS SQL", wantChanges: []map[string]string{{"data_access": " -> CONTAINS SQL"}}},
		{name: "mariadb accepts it, plan for it", dialect: platform.MariaDB, unchecked: true, forServer: true,
			declared: "CONTAINS SQL", wantChanges: []map[string]string{{"data_access": " -> CONTAINS SQL"}}},
		{name: "mysql accepts it, plan for later", dialect: platform.MySQL, unchecked: true,
			declared: "CONTAINS SQL"},
		{name: "mysql refuses it, plan for it", dialect: platform.MySQL, forServer: true,
			declared: "CONTAINS SQL"},
		{name: "mysql refuses it, the server holds it", dialect: platform.MySQL, forServer: true,
			declared: "CONTAINS SQL", held: "CONTAINS SQL"},
		{name: "mysql refuses it, the server holds another refused cell", dialect: platform.MySQL, forServer: true,
			declared: "MODIFIES SQL DATA", held: "CONTAINS SQL", wantChanges: []map[string]string{{"data_access": "CONTAINS SQL -> "}}},
		{name: "mysql refuses the held cell, no data access declared", dialect: platform.MySQL, forServer: true,
			held: "CONTAINS SQL"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opts := config.DefaultCompareOptions()
			opts.PlansForConnectedServer = test.forServer
			info := catalog.ServerInfo{
				Dialect:      test.dialect,
				Capabilities: capability.ForDialect(test.dialect).With(capability.UncheckedFunctionDataAccess, test.unchecked),
			}

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(),
				&schemamodel.Database{Functions: []schemamodel.Function{{
					Name: "f", Returns: "int", Security: "INVOKER", Volatility: "VOLATILE", DataAccess: test.declared, Body: "RETURN 1",
				}}},
				&catalog.Database{Functions: []catalog.Function{{
					Name: "f", Kind: "function", Returns: "int", Volatility: "VOLATILE", Security: "INVOKER", DataAccess: test.held, Body: "RETURN 1",
				}}},
				info, opts, must.Must(builtin.New()),
			)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.FunctionsAdded, qt.HasLen, 0)
			c.Assert(diff.FunctionsRemoved, qt.HasLen, 0)
			var changes []map[string]string
			for _, modified := range diff.FunctionsModified {
				changes = append(changes, modified.Changes)
			}
			c.Assert(changes, qt.DeepEquals, test.wantChanges)
		})
	}
}

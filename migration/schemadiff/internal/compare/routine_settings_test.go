package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// TestFunctionDefinitions_SettingsAreCompared pins that a property the
// comparison cannot see is one it plans forever.
//
// A pinned search_path was invisible: an author who added one saw it dropped on
// the next apply with nothing reporting the difference, and an author who
// removed one saw the routine keep it (stokaro/ptah#2356).
func TestFunctionDefinitions_SettingsAreCompared(t *testing.T) {
	rows := []struct {
		name       string
		declared   []string
		reported   []string
		wantChange bool
	}{
		{
			name:     "the same setting, written the way each side writes it",
			declared: []string{"search_path=pg_catalog, pg_temp"},
			reported: []string{"search_path=pg_catalog,pg_temp"},
		},
		{
			name:     "neither side sets anything",
			declared: nil,
			reported: nil,
		},
		{
			name:       "the author pinned one and the server has none",
			declared:   []string{"search_path=pg_catalog"},
			reported:   nil,
			wantChange: true,
		},
		{
			name:       "the server has one the author removed",
			declared:   nil,
			reported:   []string{"search_path=pg_catalog"},
			wantChange: true,
		},
		{
			name:       "a different value",
			declared:   []string{"search_path=app"},
			reported:   []string{"search_path=pg_catalog"},
			wantChange: true,
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compare.FunctionDefinitions(
				schemamodel.Function{Name: "f", Settings: row.declared},
				catalog.Function{Name: "f", Settings: row.reported},
			)

			_, changed := diff.Changes["settings"]
			c.Assert(changed, qt.Equals, row.wantChange,
				qt.Commentf("changes: %#v", diff.Changes))
		})
	}
}

func TestRoutinePropertiesTheTargetCannotStore(t *testing.T) {
	settings := []string{"search_path=public"}
	for _, test := range []struct {
		target, kind, volatility, access, heldVolatility string
		settings                                         []string
	}{
		{"mysql", "function", "VOLATILE", "", "VOLATILE", settings},
		{"mariadb", "function", "VOLATILE", "", "VOLATILE", settings},
		{"oracle", "function", "VOLATILE", "", "VOLATILE", settings},
		{"sqlserver", "function", "VOLATILE", "", "VOLATILE", settings},
		{"postgres", "function", "IMMUTABLE", "NO SQL", "IMMUTABLE", nil},
		{"postgres", "function", "STABLE", "READS SQL DATA", "STABLE", nil},
		{"postgres", "procedure", "STABLE", "MODIFIES SQL DATA", "VOLATILE", nil},
	} {
		t.Run(test.target+"/"+test.kind+"/"+test.volatility, func(t *testing.T) {
			c := qt.New(t)
			declared := schemamodel.Function{Name: "f", Kind: test.kind, Volatility: test.volatility, DataAccess: test.access, Settings: test.settings}
			held := catalog.Function{Name: "f", Kind: test.kind, Volatility: test.heldVolatility}
			diff := compare.FunctionDefinitionsWithDialect(declared, held, test.target)
			c.Assert(diff.Changes["settings"], qt.Equals, "")
			c.Assert(diff.Changes["data_access"], qt.Equals, "")
			c.Assert(diff.Changes["volatility"], qt.Equals, "")
		})
	}
}

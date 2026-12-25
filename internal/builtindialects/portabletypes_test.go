package builtindialects_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/builtindialects"
)

// TestDescriptors_PortableTypesLeaveOutWhatTheEngineLacks pins the names each
// built-in engine states no type for. An import refuses exactly these, so a
// name dropped from a table by accident would refuse a changelog that
// converts, and an engine without a table would write every name as it stands.
func TestDescriptors_PortableTypesLeaveOutWhatTheEngineLacks(t *testing.T) {
	want := map[string][]string{
		platform.Postgres:    {"mediumint", "unsigned"},
		platform.YugabyteDB:  {"mediumint", "unsigned"},
		platform.CockroachDB: {"mediumint", "unsigned", "xml"},
		platform.MySQL:       {},
		platform.MariaDB:     {},
		platform.ClickHouse:  {"unsigned", "bit string", "time", "timetz", "xml"},
		platform.SQLite:      {"bit string"},
		platform.SQLServer:   {"unsigned", "bit string"},
		platform.Oracle:      {"unsigned", "bit string"},
	}
	for _, dialect := range builtindialects.Descriptors() {
		t.Run(dialect.Name, func(t *testing.T) {
			c := qt.New(t)
			expected, found := want[dialect.Name]
			c.Assert(found, qt.IsTrue)

			missing := slices.DeleteFunc(descriptor.PortableTypeNames(), func(name string) bool {
				return dialect.Conversion.PortableTypes[name] != ""
			})

			c.Assert(missing, qt.DeepEquals, expected)
		})
	}
}

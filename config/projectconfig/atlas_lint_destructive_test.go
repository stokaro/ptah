package projectconfig_test

import (
	"maps"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/migration/lint"
)

// TestParseAtlas_DestructiveBlockExcludesConstraintDrops reads the
// `destructive` block of a lint policy, leaving constraint drops to `condrop`.
func TestParseAtlas_DestructiveBlockExcludesConstraintDrops(t *testing.T) {
	for _, test := range []struct{ value, severity string }{
		{"false", "warning"},
		{"true", "error"},
	} {
		t.Run(test.value, func(t *testing.T) {
			c := qt.New(t)
			want := make(map[string]string)
			for _, rule := range lint.DefaultGateRules {
				want[rule] = test.severity
			}

			delete(want, "integrity/drop-untyped-constraint")

			cfg, err := projectconfig.ParseAtlas([]byte("lint {\n  destructive {\n    error = "+test.value+"\n  }\n}\n"), "atlas.hcl", "")

			c.Assert(err, qt.IsNil)
			got := make(map[string]string)
			for rule, config := range cfg.Lint.RuleConfigs {
				got[rule] = config.Severity
			}
			c.Assert(slices.Sorted(maps.Keys(got)), qt.DeepEquals, slices.Sorted(maps.Keys(want)))
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

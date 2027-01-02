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
			for _, rule := range lint.DefaultGateRules() {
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

func TestNonLinearSeverity(t *testing.T) {
	c := qt.New(t)
	src := []byte("lint {\n non_linear {\n error = true\n on_edit = WARN\n }\n}")
	cfg, err := projectconfig.ParseAtlas(src, "atlas.hcl", "")
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Lint.RuleConfigs["file-form/out-of-order"].Severity, qt.Equals, "error")
	c.Assert(cfg.Lint.RuleConfigs["file-form/edited-migration"].Severity, qt.Equals, "warning")
	strict, err := projectconfig.ParseAtlasWithOptions([]byte("lint {\n non_linear { error = true }\n}"), "atlas.hcl", projectconfig.AtlasLoadOptions{StrictLint: true})
	c.Assert(err, qt.IsNil)
	c.Assert(strict.IgnoredConstructs, qt.HasLen, 1)
	c.Assert(strict.IgnoredConstructs[0].Name, qt.Equals, "non_linear")
	_, err = projectconfig.ParseAtlasWithOptions(src, "atlas.hcl", projectconfig.AtlasLoadOptions{StrictLint: true})
	c.Assert(err, qt.ErrorMatches, "(?s).*WARN.*")
}

func TestLintPolicyDeferredToLint(t *testing.T) {
	for _, option := range []string{"allow_table { match = \"drop_.+\" }", "allow_column { match = \"tmp_.+\" }", "drop_column { message = \"m\" }", "force = true"} {
		t.Run(option, func(t *testing.T) {
			c := qt.New(t)
			src := []byte("env \"dev\" {\n lint {\n destructive {\n" + option + "\n }\n }\n url = \"sqlite://test.db\"\n}")
			cfg, err := projectconfig.ParseAtlas(src, "atlas.hcl", "dev")
			c.Assert(err, qt.IsNil)
			c.Assert(cfg.Lint.UnsupportedAnalyzerOption, qt.Contains, "destructive.")
		})
	}
}

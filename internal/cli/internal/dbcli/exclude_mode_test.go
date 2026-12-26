package dbcli_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/cli/internal/dbcli"
)

// modeProject is an atlas.hcl whose env "tables" lists one table to leave
// out and disables the views and the ClickHouse row policies through its
// schema mode.
const modeProject = `
env "tables" {
  url     = "clickhouse://localhost:9000/app"
  exclude = ["audit_log"]
  schema {
    mode {
      views = false
    }
    mode "clickhouse" {
      policies = false
    }
  }
}
`

// TestEffectiveExclude_SchemaMode resolves the list a native verb applies
// from an atlas.hcl env that disables kinds through its schema mode. The
// selectors the mode stands for join the env's exclude list, as they do on
// ptah-compat, and the flag adds to both: without them the native verbs read
// the row policies an env says to leave out. A selector the mode alone stands
// for is not among those a report of unmatched ones names, since the operator
// wrote a setting and not a selector.
func TestEffectiveExclude_SchemaMode(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlas([]byte(modeProject), "atlas.hcl", "tables")
	c.Assert(err, qt.IsNil)

	got, sources, err := dbcli.EffectiveExclude(nil, "exclude", []string{"tmp_*"}, cfg, builtintest.Runtime().Selections())

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{"audit_log", "*[type=view|materialized_view|continuous_aggregate]", "*[type=row_policy]", "tmp_*"})
	c.Assert(sources["audit_log"], qt.Equals, "atlas.hcl")
	c.Assert(sources.Written(got), qt.DeepEquals, []string{"audit_log", "tmp_*"})
}

// everyKindLeftOut is an env that turns every setting of its schema mode off,
// except the one that covers everything in a schema whatever its kind.
const everyKindLeftOut = `
env "nothing" {
  schema {
    mode {
      funcs       = false
      objects     = false
      permissions = false
      roles       = false
      tables      = false
      triggers    = false
      types       = false
      views       = false
    }
  }
}
`

// TestEffectiveExclude_EveryKindIsUnderAModeSetting holds each selector type an
// owner's model registers to one of the settings. A type under none is a kind
// an env cannot leave out, and an env that turns every setting off then drops
// what the desired schema does not declare of it. The rest is what belongs to a
// table and leaves with it.
func TestEffectiveExclude_EveryKindIsUnderAModeSetting(t *testing.T) {
	c := qt.New(t)
	selections := builtintest.Runtime().Selections()
	cfg, err := projectconfig.ParseAtlas([]byte(everyKindLeftOut), "atlas.hcl", "nothing")
	c.Assert(err, qt.IsNil)
	var types []string
	for _, selection := range selections.Selections() {
		types = append(types, selection.Types()...)
	}
	slices.Sort(types)
	types = slices.Compact(types)

	patterns, _, err := dbcli.EffectiveExclude(nil, "exclude", nil, cfg, selections)

	c.Assert(err, qt.IsNil)
	leftOut := strings.FieldsFunc(strings.Join(patterns, "|"), func(r rune) bool { return strings.ContainsRune("*[]=|", r) })
	c.Assert(slices.DeleteFunc(types, func(selectorType string) bool { return slices.Contains(leftOut, selectorType) }),
		qt.DeepEquals, []string{"constraint", "index", "policy", "row_policy"})
}

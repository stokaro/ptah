package dbcli_test

import (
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
// the row policies an env says to leave out.
func TestEffectiveExclude_SchemaMode(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlas([]byte(modeProject), "atlas.hcl", "tables")
	c.Assert(err, qt.IsNil)

	got, sources, err := dbcli.EffectiveExclude(nil, "exclude", []string{"tmp_*"}, cfg, builtintest.Runtime().Selections())

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{
		"audit_log", "*[type=view|materialized_view|continuous_aggregate]", "*[type=row_policy]", "tmp_*",
	})
	c.Assert(sources["audit_log"], qt.Equals, "atlas.hcl")
	// The env's list and the flag can each name nothing; a mode setting cannot.
	c.Assert(sources.Reportable(got), qt.DeepEquals, []string{"audit_log", "tmp_*"})
}

package dbcli_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/cli/internal/dbcli"
)

// TestEffectiveInclude_HappyPath reads the env's list where no flag stands in
// for it, blank entries beside a named one included.
func TestEffectiveInclude_HappyPath(t *testing.T) {
	c := qt.New(t)
	cfg := projectconfig.Config{Include: []string{"users", ""}, IncludeOrigin: "atlas.hcl"}

	got, source, err := dbcli.EffectiveInclude(nil, "", nil, cfg, builtintest.Runtime().Selections())

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{"users", ""})
	c.Assert(source, qt.Equals, "atlas.hcl env include")
}

// TestEffectiveInclude_FailurePath refuses a list whose entries are all empty:
// read as no selection, it would widen the run to every object.
func TestEffectiveInclude_FailurePath(t *testing.T) {
	c := qt.New(t)
	cfg := projectconfig.Config{Include: []string{"", " , "}, IncludeOrigin: "atlas.hcl"}

	got, source, err := dbcli.EffectiveInclude(nil, "", nil, cfg, builtintest.Runtime().Selections())

	c.Assert(err, qt.ErrorMatches, `invalid atlas\.hcl env include: every entry is empty, so the list names no object; .*`)
	c.Assert(got, qt.IsNil)
	c.Assert(source, qt.Equals, "")
}

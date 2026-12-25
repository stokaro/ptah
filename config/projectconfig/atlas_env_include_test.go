package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// TestParseAtlas_EnvInclude_HappyPath reads env.include as the include list of
// the selected env, in each spelling the pinned community binary decodes, and
// names the file it came from. It selects objects, so nothing about it is
// reported as ignored.
func TestParseAtlas_EnvInclude_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want []string
	}{
		{
			name: "a list",
			raw: `env "local" {
  url     = "sqlite://s.db"
  include = ["users", "public.orders"]
}
`,
			want: []string{"users", "public.orders"},
		},
		{
			name: "a set",
			raw: `env "local" {
  url     = "sqlite://s.db"
  include = toset(["users", "orders"])
}
`,
			want: []string{"orders", "users"},
		},
		{
			name: "a variable",
			raw: `variable "tables" {
  type    = list(string)
  default = ["users"]
}

env "local" {
  url     = "sqlite://s.db"
  include = var.tables
}
`,
			want: []string{"users"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			cfg, err := projectconfig.ParseAtlas([]byte(test.raw), "project.hcl", "local")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.Include, qt.DeepEquals, test.want)
			c.Assert(cfg.IncludeOrigin, qt.Equals, "project.hcl")
			c.Assert(cfg.IgnoredConstructs, qt.HasLen, 0)
		})
	}
}

// TestParseAtlas_EnvInclude_NothingSelected keeps an env that writes no list, a
// null one or an empty one selecting everything. The last two have no effect, so
// they are reported as such.
func TestParseAtlas_EnvInclude_NothingSelected(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		ignored []string
	}{
		{name: "absent", raw: `env "local" {
  url = "sqlite://s.db"
}
`, ignored: make([]string, 0)},
		{name: "null", raw: `env "local" {
  url     = "sqlite://s.db"
  include = null
}
`, ignored: []string{"include"}},
		{name: "empty", raw: `env "local" {
  url     = "sqlite://s.db"
  include = []
}
`, ignored: []string{"include"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			cfg, err := projectconfig.ParseAtlas([]byte(test.raw), "atlas.hcl", "local")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.Include, qt.HasLen, 0)
			c.Assert(cfg.IncludeOrigin, qt.Equals, "")
			c.Assert(ignoredAtlasNames(cfg), qt.DeepEquals, test.ignored)
		})
	}
}

// TestParseAtlas_EnvInclude_SurvivesAnotherEnv keeps the list of one env out of
// the config of another.
func TestParseAtlas_EnvInclude_SurvivesAnotherEnv(t *testing.T) {
	c := qt.New(t)
	raw := []byte(`env "scoped" {
  url     = "sqlite://s.db"
  include = ["users"]
}

env "whole" {
  url = "sqlite://s.db"
}
`)

	scoped, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "scoped")
	c.Assert(err, qt.IsNil)
	whole, err := projectconfig.ParseAtlas(raw, "atlas.hcl", "whole")
	c.Assert(err, qt.IsNil)

	c.Assert(scoped.Include, qt.DeepEquals, []string{"users"})
	c.Assert(whole.Include, qt.HasLen, 0)
}

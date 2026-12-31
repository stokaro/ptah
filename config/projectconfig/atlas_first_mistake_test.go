package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// A body keeps its attributes in a map, so each document is read several
// times: a reader that walks the map reports a different mistake each time.
func TestParseAtlas_ReportsTheFirstMistakeInTheFile_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, document, want string }{
		{
			name: "env",
			document: `env "local" {
  url     = 1
  dev     = 2
  src     = 3
  exclude = 4
}`,
			want: `atlas\.hcl "url" at atlas\.hcl:2 must be a string`,
		},
		{
			name: "env.schema.mode",
			document: `env "local" {
  schema {
    mode {
      tables = 1
      roles  = 2
      funcs  = 3
      types  = 4
    }
  }
}`,
			want: `atlas\.hcl "tables" at atlas\.hcl:4 .*`,
		},
		{
			name: "env.migration",
			document: `env "local" {
  migration {
    revisions_schema = 1
    dir              = 2
    baseline         = []
    exclude          = 4
  }
}`,
			want: `atlas\.hcl "revisions_schema" at atlas\.hcl:3 .*`,
		},
		{
			name: "variable",
			document: `variable "v" {
  zeta  = 1
  beta  = 2
  alpha = 3
}
env "local" {}`,
			want: `unsupported atlas\.hcl construct "zeta" at atlas\.hcl:2`,
		},
		{
			name: "data hcl_schema",
			document: `data "hcl_schema" "s" {
  zeta  = 1
  beta  = 2
  alpha = 3
}
env "local" { src = data.hcl_schema.s.url }`,
			want: `unsupported atlas\.hcl construct "zeta" at atlas\.hcl:2`,
		},
		{
			name: "data external_schema",
			document: `data "external_schema" "s" {
  timeout = []
  format  = 2
  env     = 3
  program = 4
}
env "local" { src = data.external_schema.s.url }`,
			want: `atlas\.hcl "timeout" at atlas\.hcl:2 .*`,
		},
		{
			name: "data template_dir",
			document: `data "template_dir" "s" {
  zeta  = 1
  beta  = 2
  alpha = 3
}
env "local" { url = data.template_dir.s.url }`,
			want: `unsupported atlas\.hcl construct "zeta" at atlas\.hcl:2`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			for range 20 {
				_, err := projectconfig.ParseAtlas([]byte(test.document), "atlas.hcl", "local")
				c.Assert(err, qt.ErrorMatches, test.want)
			}
		})
	}
}

func TestParseAtlas_NamesTheProblemOfTheSelectedEnv_FailurePath(t *testing.T) {
	const several = `this command takes one environment, and atlas\.hcl declares env "local" more than once\. ` +
		`Give each env block a name of its own, and select one of them`
	for _, test := range []struct{ name, document, want string }{
		{
			name: "two blocks with one label",
			document: `env "local" { url = "sqlite://a.db" }
env "local" { url = "sqlite://b.db" }`,
			want: several,
		},
		{
			name: "a block beside a for_each block",
			document: `env "local" { url = "sqlite://a.db" }
env "local" {
  for_each = ["b"]
  url      = "sqlite://${each.value}.db"
}`,
			want: several,
		},
		{
			name: "an empty for_each",
			document: `env "local" {
  for_each = toset([])
  url      = each.value
}`,
			want: `atlas env "local" has no instances: its for_each is empty at atlas\.hcl:2`,
		},
		{
			name: "an empty for_each of an env named by the selection",
			document: `env {
  name     = atlas.env
  for_each = {}
  url      = each.value
}`,
			want: `atlas env "local" has no instances: its for_each is empty at atlas\.hcl:3`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := projectconfig.ParseAtlas([]byte(test.document), "atlas.hcl", "local")
			c.Assert(err, qt.ErrorMatches, test.want)

			chdirWith(c, map[string]string{"atlas.hcl": test.document})
			_, err = projectconfig.Load(projectconfig.LoadOptions{EnvName: "local"})
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

func TestParseAtlas_SensitiveDefaultThatFails_WithholdsTheDiagnostic(t *testing.T) {
	c := qt.New(t)

	_, err := projectconfig.ParseAtlas([]byte(`variable "token" {
  sensitive = true
  default   = parseint("s3cret-token", 10)
}
env "local" { url = "sqlite://a.db" }`), "atlas.hcl", "local")

	c.Assert(err, qt.ErrorMatches, `cannot evaluate atlas\.hcl "default" at atlas\.hcl:3: .* withheld .* sensitive variable "token"`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "s3cret")
}

package projectconfig_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// A null in a list has the element type of the list, so the type alone does
// not tell it from a value.
func TestLoadAtlasFile_TemplateDirListWithANull_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, vars, want string }{
		{"strings", `{ values = tolist(["a", null]) }`, `atlas\.hcl "vars" at .*atlas\.hcl:3: attribute "vars" takes no null in a list of string`},
		{"numbers", `{ values = tolist([1, null]) }`, `atlas\.hcl "vars" at .*atlas\.hcl:3: attribute "vars" takes no null in a list of number`},
		{"booleans", `{ values = tolist([true, null]) }`, `atlas\.hcl "vars" at .*atlas\.hcl:3: attribute "vars" takes no null in a list of bool`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			c.Assert(os.Mkdir(filepath.Join(dir, "migs"), 0o700), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "migs", "1.sql"), []byte("SELECT 1;"), 0o600), qt.IsNil)
			path := filepath.Join(dir, "atlas.hcl")
			c.Assert(os.WriteFile(path, []byte(`data "template_dir" "m" {
  path = "migs"
  vars = `+test.vars+`
}
env "local" {
  migration {
    dir = data.template_dir.m.url
  }
}
`), 0o600), qt.IsNil)

			_, err := projectconfig.LoadAtlasFile(path, "local")

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

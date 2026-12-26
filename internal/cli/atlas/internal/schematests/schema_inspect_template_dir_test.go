package schematests_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// The directory data.template_dir renders is on no disk, and schema inspect
// reads it through the project like the migrate verbs do.
func TestCompatSchemaInspect_HappyPathReadsATemplateDirectory(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	c.Chdir(root)
	templates := filepath.Join(root, "templates")
	c.Assert(os.Mkdir(templates, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(templates, "1_users.sql"),
		[]byte("CREATE TABLE {{ .table }} (id integer PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "atlas.hcl"), []byte(`data "template_dir" "migrations" {
  path = "templates"
  vars = {
    table = "users"
  }
}

env "local" {
  dev = "sqlite://dev?mode=memory"
  migration {
    dir = data.template_dir.migrations.url
  }
}
`), 0o600), qt.IsNil)

	stdout, stderr, err := atlastest.RunCompatStreams(c, "schema", "inspect", "--env", "local", "--url", "env://migration.dir")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Contains, `table "users" {`)
}

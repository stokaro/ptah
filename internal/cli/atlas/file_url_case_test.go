package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
)

// TestCompatFileURLSchemeInAnyCase_HappyPath hashes a migration directory
// that a project file names, from outside the project, with the file:// scheme
// of --config and of the project's migration dir spelled in each case. A URL
// scheme matches without regard to case, so FILE://atlas.hcl is the file
// atlas.hcl, as the pinned community binary reads it. Matched case-sensitively,
// --config reads the relative path FILE:/..., which does not exist, and the
// project's dir is not resolved against the project, so the hash looks for it
// beside the run.
func TestCompatFileURLSchemeInAnyCase_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		scheme string
		dir    string
	}{
		{name: "lower case", scheme: "file://", dir: "file://migrations"},
		{name: "--config in upper case", scheme: "FILE://", dir: "file://migrations"},
		{name: "the project's dir in upper case", scheme: "", dir: "FILE://migrations"},
		{name: "both in mixed case", scheme: "File://", dir: "File://migrations"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			project := c.TempDir()
			t.Chdir(c.TempDir())
			migrations := filepath.Join(project, "migrations")
			c.Assert(os.Mkdir(migrations, 0o755), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(migrations, "1_init.sql"), []byte("CREATE TABLE t (id int);\n"), 0o600), qt.IsNil)
			config := filepath.Join(project, "atlas.hcl")
			c.Assert(os.WriteFile(config, []byte("env \"x\" {\n  migration {\n    dir = \""+test.dir+"\"\n  }\n}\n"), 0o600),
				qt.IsNil)

			run := runTree(atlas.NewCompatCommand("atlas"), "migrate", "hash", "--config", test.scheme+filepath.ToSlash(config),
				"--env", "x")

			c.Assert(run, qt.Equals, compatRun{})
			_, err := os.Stat(filepath.Join(migrations, "atlas.sum"))
			c.Assert(err, qt.IsNil)
		})
	}
}

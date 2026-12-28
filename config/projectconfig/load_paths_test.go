package projectconfig_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasprojectpath"
)

// TestLoad_RecordsTheMigrationDirAtlasDeclares reports which migration.dir a
// caller resolves against the directory of the atlas.hcl (stokaro/ptah#8404).
// A value ptah.yaml wrote, or a rendered data.template_dir, keeps its own
// spelling.
func TestLoad_RecordsTheMigrationDirAtlasDeclares(t *testing.T) {
	tests := []struct {
		name  string
		atlas string
		ptah  string
		want  string
	}{
		{
			name:  "atlas.hcl declares it",
			atlas: "env \"prod\" {\n  migration {\n    dir = \"file://migrations\"\n  }\n}\n",
			want:  "deploy/migrations",
		},
		{
			name:  "ptah.yaml declares it",
			atlas: "env \"prod\" {\n  migration {\n  }\n}\n",
			ptah:  "migration:\n  dir: migrations\n",
			want:  "migrations",
		},
		{
			name: "both declare it",
			// atlas.hcl wins, so its value resolves beside it.
			atlas: "env \"prod\" {\n  migration {\n    dir = \"file://migrations\"\n  }\n}\n",
			ptah:  "migration:\n  dir: migrations\n",
			want:  "deploy/migrations",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			c.Assert(os.MkdirAll(filepath.Join(root, "deploy"), 0o750), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(root, "deploy", "atlas.hcl"), []byte(test.atlas), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(root, "ptah.yaml"), []byte(test.ptah), 0o600), qt.IsNil)
			t.Chdir(root)
			ctx, record := atlasprojectpath.WithLoadRecord(c.Context())

			config, err := projectconfig.Load(projectconfig.LoadOptions{
				Context:   ctx,
				AtlasPath: filepath.Join("deploy", "atlas.hcl"),
				EnvName:   "prod",
			})
			c.Assert(err, qt.IsNil)
			dir, err := record.MigrationDir(config.Migration.Dir)

			c.Assert(err, qt.IsNil)
			c.Assert(dir, qt.Equals, filepath.FromSlash(test.want))
		})
	}
}

// TestLoad_KeepsARenderedMigrationDir leaves a data.template_dir URL as it is:
// it names a rendered filesystem rather than a path beside atlas.hcl.
func TestLoad_KeepsARenderedMigrationDir(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	c.Assert(os.MkdirAll(filepath.Join(root, "deploy", "templates"), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "deploy", "templates", "1_a.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "deploy", "atlas.hcl"), []byte(`data "template_dir" "m" {
  path = "templates"
  vars = {}
}
env "prod" {
  migration {
    dir = data.template_dir.m.url
  }
}
`), 0o600), qt.IsNil)
	t.Chdir(root)
	ctx, record := atlasprojectpath.WithLoadRecord(c.Context())

	config, err := projectconfig.Load(projectconfig.LoadOptions{
		Context:   ctx,
		AtlasPath: filepath.Join("deploy", "atlas.hcl"),
		EnvName:   "prod",
	})
	c.Assert(err, qt.IsNil)
	dir, err := record.MigrationDir(config.Migration.Dir)

	c.Assert(err, qt.IsNil)
	c.Assert(dir, qt.Equals, config.Migration.Dir)
}

func TestLoadRejectsAnUndiscoveredYMLFile(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("ptah.yml", []byte("exclude: [customers]"), 0o600), qt.IsNil)
	_, err := projectconfig.Load(projectconfig.LoadOptions{})
	c.Assert(err, qt.ErrorMatches, ".*ptah.yml.*ptah.yaml.*--config.*")
	explicit, err := projectconfig.Load(projectconfig.LoadOptions{PtahPath: "ptah.yml"})
	c.Assert(err, qt.IsNil)
	c.Assert(explicit.Exclude, qt.DeepEquals, []string{"customers"})
	c.Assert(os.WriteFile("ptah.yaml", []byte("exclude: [orders]"), 0o600), qt.IsNil)
	cfg, err := projectconfig.Load(projectconfig.LoadOptions{})
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Exclude, qt.DeepEquals, []string{"orders"})
}

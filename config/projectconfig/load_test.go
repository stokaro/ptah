package projectconfig_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

func TestLoadExplicitMissingPtahConfigFails(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(t.TempDir(), "missing.yaml")

	_, err := projectconfig.Load(projectconfig.LoadOptions{PtahPath: path})

	c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
	// The clause after the file name is the platform's wording, and the line
	// above already asserts the sentinel it renders. This one is about Ptah's
	// half of the sentence.
	c.Assert(err, qt.ErrorMatches, `failed to read ptah config .*missing\.yaml: .*`)
}

func TestLoadExplicitMissingAtlasConfigFails(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(t.TempDir(), "missing", "project.hcl")

	_, err := projectconfig.Load(projectconfig.LoadOptions{AtlasPath: path})

	c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
	c.Assert(err, qt.ErrorMatches, `failed to read atlas config .*project\.hcl: .*`)
}

func TestLoadSelectsEnvsAcrossProjectFiles(t *testing.T) {
	tests := []struct {
		env, url, dir string
	}{
		{env: "prod", url: "sqlite://prod.db", dir: "all"},
		{env: "local", url: "sqlite://local.db", dir: "all"},
	}
	for _, test := range tests {
		t.Run(test.env, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.WriteFile("ptah.yaml", []byte("migration:\n  dir: all\nenv:\n  prod:\n    url: sqlite://prod.db\n"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile("atlas.hcl", []byte("env \"local\" { url = \"sqlite://local.db\" }\n"), 0o600), qt.IsNil)

			cfg, err := projectconfig.Load(projectconfig.LoadOptions{EnvName: test.env})

			c.Assert(err, qt.IsNil)
			c.Check(cfg.EnvName, qt.Equals, test.env)
			c.Check(cfg.DatabaseURL, qt.Equals, test.url)
			c.Check(cfg.Migration.Dir, qt.Equals, test.dir)
		})
	}
}

func TestLoadRefusesEnvsMissingFromProjectFiles(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("ptah.yaml", []byte("url: sqlite://default.db\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", nil, 0o600), qt.IsNil)

	_, err := projectconfig.Load(projectconfig.LoadOptions{EnvName: "production"})

	c.Assert(err, qt.ErrorMatches, `project env "production" not found in ptah\.yaml, atlas\.hcl`)
}

func TestLoadExplicitPtahConfigOverridesDiscoveredAtlas(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("named.yaml", []byte("env:\n  prod:\n    url: sqlite://named.db\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte("env \"prod\" { url = \"sqlite://atlas.db\" }\n"), 0o600), qt.IsNil)

	cfg, err := projectconfig.Load(projectconfig.LoadOptions{PtahPath: "named.yaml", EnvName: "prod"})

	c.Assert(err, qt.IsNil)
	c.Check(cfg.DatabaseURL, qt.Equals, "sqlite://named.db")
}

func TestLoadConventionalMissingProjectConfigsAreOptional(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())

	cfg, err := projectconfig.Load(projectconfig.LoadOptions{})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "")
	c.Assert(cfg.OnlineDDL, qt.DeepEquals, projectconfig.OnlineDDLConfig{})
}

func TestLoadPtahFileMissingRemainsOptional(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(t.TempDir(), "missing.yaml")

	cfg, err := projectconfig.LoadPtahFile(path, "")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "")
	c.Assert(cfg.OnlineDDL, qt.DeepEquals, projectconfig.OnlineDDLConfig{})
}

func TestLoadPreservesIgnoredAtlasConstructsAfterMerge(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	ptahPath := filepath.Join(dir, projectconfig.PtahFileName)
	atlasPath := filepath.Join(dir, projectconfig.AtlasFileName)
	c.Assert(os.WriteFile(ptahPath, []byte("url: sqlite://ptah.db\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(atlasPath, []byte(`env "local" {
  url     = "sqlite://atlas.db"
  project = "ignored"
}
`), 0o600), qt.IsNil)

	cfg, err := projectconfig.Load(projectconfig.LoadOptions{
		PtahPath:  ptahPath,
		AtlasPath: atlasPath,
		EnvName:   "local",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://atlas.db")
	c.Assert(cfg.IgnoredConstructs, qt.DeepEquals, []projectconfig.IgnoredAtlasConstruct{
		{Name: "project", Kind: "attribute", Path: "project", InSelectedEnv: true, Filename: atlasPath, Line: 3},
	})
}

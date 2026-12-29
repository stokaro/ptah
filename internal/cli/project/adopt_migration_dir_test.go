package project_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/migrateup"
)

// TestProjectAdoptPreflight_ReadsTheDirectoryBesideAtlasHCL runs the preflight
// from above the project, where another directory of the same name holds only
// part of the applied history (stokaro/ptah#8404).
func TestProjectAdoptPreflight_ReadsTheDirectoryBesideAtlasHCL(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	for name, content := range map[string]string{
		"deploy/migrations/1_users.sql":  "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
		"deploy/migrations/2_orders.sql": "CREATE TABLE orders (id INTEGER PRIMARY KEY);\n",
		"migrations/1_users.sql":         "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
		"deploy/atlas.hcl": fmt.Sprintf("env \"local\" {\n  url = \"sqlite://%s\"\n"+
			"  migration {\n    dir = \"file://migrations\"\n  }\n}\n", filepath.ToSlash(filepath.Join(root, "app.db"))),
	} {
		path := filepath.Join(root, name)
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o750), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	}
	t.Chdir(root)
	up := migrateup.NewMigrateUpCommand()
	var out bytes.Buffer
	up.SetOut(&out)
	up.SetErr(&out)
	up.SetArgs([]string{
		"--db-url", "sqlite://" + filepath.ToSlash(filepath.Join(root, "app.db")),
		"--migrations-dir", filepath.Join("deploy", "migrations"),
		"--dir-format", "atlas", "--revision-format", "atlas",
	})
	c.Assert(up.Execute(), qt.IsNil, qt.Commentf("%s", out.String()))

	// The check itself fails over the Atlas revision table it found, which the
	// report names as an action left; the directory it read is what matters.
	stdout, _, err := runInspect(c, "adopt", "--check", "--preflight",
		"--atlas-config", filepath.Join("deploy", "atlas.hcl"), "--env", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "the project reads the Atlas-compatible history")
	c.Assert(stdout, qt.Contains, "every recorded revision names a migration this directory contains")
}

// TestProjectAdoptPreflight_RefusesADirectoryOutsideTheProject confines the
// directory atlas.hcl declares, as ptah-compat does.
func TestProjectAdoptPreflight_RefusesADirectoryOutsideTheProject(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	c.Assert(os.MkdirAll(filepath.Join(root, "deploy"), 0o750), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(root, "outside"), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "deploy", "atlas.hcl"), []byte(
		"env \"local\" {\n  url = \"sqlite://app.db\"\n  migration {\n    dir = \"file://../outside\"\n  }\n}\n",
	), 0o600), qt.IsNil)
	t.Chdir(root)

	_, stderr, err := runInspect(c, "adopt", "--check", "--preflight",
		"--atlas-config", filepath.Join("deploy", "atlas.hcl"), "--env", "local")

	c.Assert(err, qt.IsNotNil)
	c.Assert(stderr, qt.Contains, "outside allowed root")
}

func TestProjectAdoptPreflight_UsesDeclaredAtlasLayout(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	t.Chdir(dir)
	c.Assert(os.Mkdir("m", 0o750), qt.IsNil)
	c.Assert(os.WriteFile("m/1_users.sql", []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	up := migrateup.NewMigrateUpCommand()
	up.SetArgs([]string{"--db-url", "sqlite://app.db", "--migrations-dir", "m", "--dir-format", "atlas", "--revision-format", "atlas"})
	c.Assert(up.Execute(), qt.IsNil)
	config := "url: sqlite://app.db\nmigration:\n  dir: m\n  format: atlas\n"
	c.Assert(os.WriteFile("ptah.yaml", []byte(config), 0o600), qt.IsNil)
	out, _, err := runInspect(c, "adopt", "--check", "--preflight", "--config", "ptah.yaml")
	c.Assert(err, qt.ErrorMatches, "this project's file is native-ready and its database is not.*")
	c.Assert(out, qt.Contains, "set the migration revision format to atlas")
	c.Assert(os.WriteFile("ptah.yaml", []byte(config+"  revision_format: atlas\n"), 0o600), qt.IsNil)
	out, _, err = runInspect(c, "adopt", "--check", "--preflight", "--config", "ptah.yaml")
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "the project reads the Atlas-compatible history")
}

//go:build !windows

package schematests_test

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/atlas"
)

func TestSchemaPlanExplicitOutputReplacesSymlinkInsteadOfFollowingIt(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	victimPath := filepath.Join(dir, "victim")
	outputPath := filepath.Join(dir, "explicit.plan.json")
	c.Assert(os.WriteFile(victimPath, []byte("protected\n"), 0o600), qt.IsNil)
	c.Assert(os.Symlink(victimPath, outputPath), qt.IsNil)
	fixture := newPlanFixture(c, "atomic-explicit", "", `CREATE TABLE explicit_users (id INTEGER PRIMARY KEY);`)

	_, err := runSchemaPlan(atlas.NewCompatCommand("atlas"),
		fixture.args("--output", outputPath)...)

	c.Assert(err, qt.IsNil)
	victim, err := os.ReadFile(victimPath)
	c.Assert(err, qt.IsNil)
	c.Assert(string(victim), qt.Equals, "protected\n")
	info, err := os.Lstat(outputPath)
	c.Assert(err, qt.IsNil)
	c.Assert(info.Mode().IsRegular(), qt.IsTrue)
	_, err = atlasschema.ReadPlanFile(outputPath)
	c.Assert(err, qt.IsNil)
}

func TestSchemaPlanDefaultOutputRefusesSymlinkWithoutFollowingIt(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	t.Chdir(dir)
	victimPath := filepath.Join(dir, "victim")
	outputPath := filepath.Join(dir, "guarded.plan.hcl")
	c.Assert(os.WriteFile(victimPath, []byte("protected\n"), 0o600), qt.IsNil)
	c.Assert(os.Symlink(victimPath, outputPath), qt.IsNil)
	fixture := newPlanFixture(c, "atomic-default", "", `CREATE TABLE guarded_users (id INTEGER PRIMARY KEY);`)

	_, err := runSchemaPlan(atlas.NewCompatCommand("atlas"),
		fixture.args("--save", "--name", "guarded")...)

	c.Assert(err, qt.ErrorMatches, `plan file guarded\.plan\.hcl already exists; .*`)
	victim, err := os.ReadFile(victimPath)
	c.Assert(err, qt.IsNil)
	c.Assert(string(victim), qt.Equals, "protected\n")
	info, err := os.Lstat(outputPath)
	c.Assert(err, qt.IsNil)
	c.Assert(info.Mode()&os.ModeSymlink, qt.Equals, os.ModeSymlink)
}

func writeDocument(c *qt.C, command, path string) error {
	c.Helper()
	if command == "plan" {
		fixture := newPlanFixture(c, "output-mode", "", "CREATE TABLE users(id INTEGER PRIMARY KEY);")
		_, err := runSchemaPlan(atlas.NewCompatCommand("atlas"), fixture.args("--output", path)...)
		return err
	}
	db := filepath.Join(c.TempDir(), "inspect.db")
	createSQLiteSchemaCleanTable(c, db, "users")
	_, err := runSchemaInspectOutput(c, db, "--output", path)
	return err
}

func TestOutputKeepsPrivateFilePermissions(t *testing.T) {
	for _, command := range []string{"inspect", "plan"} {
		t.Run(command, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(t.TempDir(), "document.plan.json")
			c.Assert(os.WriteFile(path, []byte("private"), 0o600), qt.IsNil)
			c.Assert(writeDocument(c, command, path), qt.IsNil)
			info, err := os.Stat(path)
			c.Assert(err, qt.IsNil)
			c.Assert(info.Mode().Perm(), qt.Equals, os.FileMode(0o600))
		})
	}
}

func TestOutputRefusesPipe(t *testing.T) {
	for _, command := range []string{"inspect", "plan"} {
		t.Run(command, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			path := filepath.Join(dir, "document.plan.json")
			c.Assert(syscall.Mkfifo(path, 0o600), qt.IsNil)
			link := filepath.Join(dir, "link.plan.json")
			c.Assert(os.Symlink(path, link), qt.IsNil)
			for _, dest := range []string{path, link} {
				c.Assert(writeDocument(c, command, dest), qt.ErrorMatches, `.*regular file.*`)
				info, err := os.Stat(dest)
				c.Assert(err, qt.IsNil)
				c.Assert(info.Mode()&os.ModeNamedPipe, qt.Equals, os.ModeNamedPipe)
			}
		})
	}
}

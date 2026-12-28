package migrateedit_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/migrateedit"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

func fixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "0000000001_first.up.sql"), []byte("CREATE TABLE t (id int);\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "0000000001_first.down.sql"), []byte("DROP TABLE t;\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatPtah); err != nil {
		t.Fatal(err)
	}
	return dir
}

func execute(args ...string) (string, error) {
	cmd := migrateedit.NewMigrateEditCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func TestEdit_UpFileReplacesAndRehashes(t *testing.T) {
	c := qt.New(t)
	dir := fixture(t)
	newUp := filepath.Join(t.TempDir(), "new.sql")
	c.Assert(os.WriteFile(newUp, []byte("CREATE TABLE t (id bigint);\n"), 0o600), qt.IsNil)

	stdout, err := execute("--migrations-dir", dir, "--version", "1", "--up-file", newUp)
	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "Edited migration 1")

	// The up file now holds the new content and the directory validates.
	got, err := os.ReadFile(filepath.Join(dir, "0000000001_first.up.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(string(got), qt.Contains, "bigint")
	res, err := migratesum.VerifyDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(res.OK(), qt.IsTrue)
}

func TestEdit_NoEditorConfigured(t *testing.T) {
	c := qt.New(t)
	dir := fixture(t)
	t.Setenv("EDITOR", "")
	t.Setenv("VISUAL", "")

	// With no --up-file/--down-file and no editor, the command explains how to proceed.
	_, err := execute("--migrations-dir", dir, "--version", "1")
	c.Assert(err, qt.ErrorMatches, `no editor configured.*`)
}

func TestEdit_MissingDownSourceLeavesPairValid(t *testing.T) {
	c := qt.New(t)
	dir := fixture(t)
	down := filepath.Join(dir, "0000000001_first.down.sql")
	_, err := execute("--migrations-dir", dir, "--version", "1", "--up-file", down, "--down-file", filepath.Join(dir, "missing.sql"))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	res, err := migratesum.VerifyDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(res.OK(), qt.IsTrue)
}

func TestEdit_MissingDownTargetLeavesAtlasMigrationValid(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "1_a.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	src := filepath.Join(t.TempDir(), "new.sql")
	c.Assert(os.WriteFile(src, []byte("SELECT 2;\n"), 0o600), qt.IsNil)
	_, err = execute("--dir-format", "atlas", "--migrations-dir", dir, "--version", "1", "--up-file", src, "--down-file", src)
	c.Assert(err, qt.ErrorMatches, "cannot replace the down migration: it does not exist")
	res, err := migratesum.VerifyDirWithFormat(dir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	c.Assert(res.OK(), qt.IsTrue)
}

func TestEdit_SwapsDirectionsFromOriginalBytes(t *testing.T) {
	c := qt.New(t)
	dir := fixture(t)
	up, down := filepath.Join(dir, "0000000001_first.up.sql"), filepath.Join(dir, "0000000001_first.down.sql")
	_, err := execute("--migrations-dir", dir, "--version", "1", "--up-file", down, "--down-file", up)
	c.Assert(err, qt.IsNil)
	body, err := os.ReadFile(down)
	c.Assert(err, qt.IsNil)
	c.Assert(string(body), qt.Equals, "CREATE TABLE t (id int);\n")
	body, err = os.ReadFile(up)
	c.Assert(err, qt.IsNil)
	c.Assert(string(body), qt.Equals, "DROP TABLE t;\n")
	res, err := migratesum.VerifyDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(res.OK(), qt.IsTrue)
}

package migratehash_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/migratehash"
	"ptah.run/internal/migratesum"
)

func execute(args ...string) (stdout string, err error) {
	cmd := migratehash.NewMigrateHashCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err = cmd.Execute()
	return out.String(), err
}

func TestHash_WritesSumFileForMigrations(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"),
		[]byte("CREATE TABLE t (id INT);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.down.sql"),
		[]byte("DROP TABLE t;\n"), 0o600), qt.IsNil)

	stdout, err := execute("--migrations-dir", dir)
	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "2 migration file(s) hashed")

	// The written sum file makes the directory validate clean.
	raw, err := os.ReadFile(filepath.Join(dir, migratesum.FileName))
	c.Assert(err, qt.IsNil)
	c.Assert(len(raw) > 0, qt.IsTrue)
	res, err := migratesum.VerifyDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(res.OK(), qt.IsTrue)
}

func TestHash_AtlasFormatWritesAtlasSum(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "1_initial.sql"),
		[]byte("CREATE TABLE t (id INT);\n"), 0o600), qt.IsNil)

	stdout, err := execute("--migrations-dir", dir, "--dir-format", "atlas")
	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "atlas.sum")
	c.Assert(stdout, qt.Contains, "1 migration file(s) hashed")

	_, err = os.Stat(filepath.Join(dir, migratesum.AtlasFileName))
	c.Assert(err, qt.IsNil)
	_, err = os.Stat(filepath.Join(dir, migratesum.FileName))
	c.Assert(os.IsNotExist(err), qt.IsTrue)
}

func TestHash_AutoAtlas(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	for _, file := range []string{"20240101000000_a.sql", "20240102000000_b.sql"} {
		c.Assert(os.WriteFile(filepath.Join(dir, file), []byte("SELECT 1;"), 0o600), qt.IsNil)
		out, err := execute("--migrations-dir", dir)
		c.Assert(err, qt.IsNil)
		c.Assert(out, qt.Contains, "atlas.sum")
		result, err := migratesum.VerifyDir(dir)
		c.Assert(err, qt.IsNil)
		c.Assert(result.OK(), qt.IsTrue)
	}
}

func TestHash_AutoAmbiguous(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	for _, file := range []string{"ptah.sum", "atlas.sum"} {
		c.Assert(os.WriteFile(filepath.Join(dir, file), []byte("original"), 0o600), qt.IsNil)
	}
	_, err := execute("--migrations-dir", dir)
	c.Assert(err, qt.ErrorMatches, ".*both ptah.sum and atlas.sum exist.*")
	for _, file := range []string{"ptah.sum", "atlas.sum"} {
		data, err := os.ReadFile(filepath.Join(dir, file))
		c.Assert(err, qt.IsNil)
		c.Assert(string(data), qt.Equals, "original")
	}
}

func TestHash_UpdatesSumFileAfterAddingAMigration(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"),
		[]byte("CREATE TABLE t (id INT);\n"), 0o600), qt.IsNil)
	_, err := execute("--migrations-dir", dir)
	c.Assert(err, qt.IsNil)

	// Add a migration; the directory now drifts from the recorded sum.
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000002_more.up.sql"),
		[]byte("CREATE TABLE u (id INT);\n"), 0o600), qt.IsNil)
	res, err := migratesum.VerifyDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(res.OK(), qt.IsFalse)

	// Re-hash: the sum file is updated and validation passes again.
	_, err = execute("--migrations-dir", dir)
	c.Assert(err, qt.IsNil)
	res, err = migratesum.VerifyDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(res.OK(), qt.IsTrue)
}

func TestHash_MissingDirectoryExitsTwo(t *testing.T) {
	c := qt.New(t)

	_, err := execute("--migrations-dir", filepath.Join(t.TempDir(), "nope"))
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
}

func TestHash_PositionalArgExitsTwoWithoutWriting(t *testing.T) {
	c := qt.New(t)

	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"),
		[]byte("CREATE TABLE t (id INT);\n"), 0o600), qt.IsNil)

	// A stray positional must fail (exit 2) with a message, not silently
	// skip writing ptah.sum.
	stdout, err := execute(dir, "stray")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stdout, qt.Contains, "unexpected positional arguments")
	_, statErr := os.Stat(filepath.Join(dir, migratesum.FileName))
	c.Assert(os.IsNotExist(statErr), qt.IsTrue, qt.Commentf("ptah.sum must not be written on a usage error"))
}

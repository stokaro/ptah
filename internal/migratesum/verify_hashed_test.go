package migratesum_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

func writeUnhashedPtahDir(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_users.up.sql"), []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_users.down.sql"), []byte("DROP TABLE users;\n"), 0o600), qt.IsNil)
	return dir
}

func writeUnhashedAtlasDir(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "1_users.sql"), []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	return dir
}

func hashDir(c *qt.C, dir string, format migrationfile.DirFormat) string {
	c.Helper()
	_, err := migratesum.WriteWithFormat(dir, format)
	c.Assert(err, qt.IsNil)
	return dir
}

func writeHashedPtahDir(c *qt.C) string {
	c.Helper()
	return hashDir(c, writeUnhashedPtahDir(c), migrationfile.DirFormatPtah)
}

func writeHashedAtlasDir(c *qt.C) string {
	c.Helper()
	return hashDir(c, writeUnhashedAtlasDir(c), migrationfile.DirFormatAtlas)
}

func TestVerifyHashed_UnhashedDirectorySkipsVerification(t *testing.T) {
	c := qt.New(t)

	tests := []struct {
		name   string
		dir    string
		format migrationfile.DirFormat
	}{
		{name: "ptah dir auto format", dir: writeUnhashedPtahDir(c), format: migrationfile.DirFormatAuto},
		{name: "ptah dir explicit format", dir: writeUnhashedPtahDir(c), format: migrationfile.DirFormatPtah},
		{name: "atlas dir auto format", dir: writeUnhashedAtlasDir(c), format: migrationfile.DirFormatAuto},
		{name: "atlas dir explicit format", dir: writeUnhashedAtlasDir(c), format: migrationfile.DirFormatAtlas},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, hashed, err := migratesum.VerifyHashed(os.DirFS(test.dir), test.format)
			c.Assert(err, qt.IsNil)
			c.Assert(hashed, qt.IsFalse)
			c.Assert(result, qt.IsNil)
		})
	}
}

func TestVerifyHashed_HashedDirectoryVerifies(t *testing.T) {
	c := qt.New(t)

	tests := []struct {
		name        string
		dir         string
		format      migrationfile.DirFormat
		sumFileName string
	}{
		{name: "ptah.sum auto format", dir: writeHashedPtahDir(c), format: migrationfile.DirFormatAuto, sumFileName: migratesum.FileName},
		{name: "ptah.sum explicit format", dir: writeHashedPtahDir(c), format: migrationfile.DirFormatPtah, sumFileName: migratesum.FileName},
		{name: "atlas.sum auto format", dir: writeHashedAtlasDir(c), format: migrationfile.DirFormatAuto, sumFileName: migratesum.AtlasFileName},
		{name: "atlas.sum explicit format", dir: writeHashedAtlasDir(c), format: migrationfile.DirFormatAtlas, sumFileName: migratesum.AtlasFileName},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, hashed, err := migratesum.VerifyHashed(os.DirFS(test.dir), test.format)
			c.Assert(err, qt.IsNil)
			c.Assert(hashed, qt.IsTrue)
			c.Assert(result.OK(), qt.IsTrue)
			c.Assert(result.SumFileName, qt.Equals, test.sumFileName)
		})
	}
}

func TestVerifyHashed_TamperedDirectoryReportsDrift(t *testing.T) {
	c := qt.New(t)
	dir := writeHashedPtahDir(c)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_users.up.sql"), []byte("CREATE TABLE tampered (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)

	result, hashed, err := migratesum.VerifyHashed(os.DirFS(dir), migrationfile.DirFormatAuto)

	c.Assert(err, qt.IsNil)
	c.Assert(hashed, qt.IsTrue)
	c.Assert(result.OK(), qt.IsFalse)
	c.Assert(result.Changed, qt.DeepEquals, []string{"0000000001_users.up.sql"})
}

func TestVerifyHashed_ExplicitFormatRefusesOtherSumFile(t *testing.T) {
	c := qt.New(t)
	for _, tc := range []struct {
		dir    string
		format migrationfile.DirFormat
		want   string
	}{
		{writeHashedPtahDir(c), migrationfile.DirFormatAtlas, "atlas.sum.*ptah.sum.*--dir-format ptah"},
		{writeHashedAtlasDir(c), migrationfile.DirFormatPtah, "ptah.sum.*atlas.sum.*--dir-format atlas"},
	} {
		t.Run(string(tc.format), func(t *testing.T) {
			c := qt.New(t)
			result, hashed, err := migratesum.VerifyHashed(os.DirFS(tc.dir), tc.format)
			c.Assert(err, qt.ErrorMatches, tc.want)
			c.Assert(hashed, qt.IsTrue)
			c.Assert(result, qt.IsNil)
		})
	}
}

func TestVerifyHashed_FailurePath(t *testing.T) {
	t.Run("both sum files in auto mode are ambiguous", func(t *testing.T) {
		c := qt.New(t)
		dir := writeHashedPtahDir(c)
		c.Assert(os.WriteFile(filepath.Join(dir, migratesum.AtlasFileName), []byte("h1:bogus=\n"), 0o600), qt.IsNil)

		_, hashed, err := migratesum.VerifyHashed(os.DirFS(dir), migrationfile.DirFormatAuto)

		c.Assert(hashed, qt.IsTrue)
		c.Assert(err, qt.ErrorMatches, "both ptah.sum and atlas.sum exist.*")
	})

	t.Run("both sum files in auto mode are ambiguous, atlas-hashed side", func(t *testing.T) {
		c := qt.New(t)
		dir := writeHashedAtlasDir(c)
		c.Assert(os.WriteFile(filepath.Join(dir, migratesum.FileName), []byte("h1:bogus=\n"), 0o600), qt.IsNil)

		_, hashed, err := migratesum.VerifyHashed(os.DirFS(dir), migrationfile.DirFormatAuto)

		c.Assert(hashed, qt.IsTrue)
		c.Assert(err, qt.ErrorMatches, "both ptah.sum and atlas.sum exist.*")
	})

	t.Run("malformed sum file is an error", func(t *testing.T) {
		c := qt.New(t)
		dir := writeUnhashedAtlasDir(c)
		c.Assert(os.WriteFile(filepath.Join(dir, migratesum.AtlasFileName), []byte("not a sum file"), 0o600), qt.IsNil)

		_, hashed, err := migratesum.VerifyHashed(os.DirFS(dir), migrationfile.DirFormatAtlas)

		c.Assert(hashed, qt.IsTrue)
		c.Assert(err, qt.ErrorIs, migratesum.ErrSumFileMalformed)
	})

	t.Run("unknown format is rejected", func(t *testing.T) {
		c := qt.New(t)
		dir := writeHashedPtahDir(c)

		_, hashed, err := migratesum.VerifyHashed(os.DirFS(dir), migrationfile.DirFormat("bogus"))

		c.Assert(hashed, qt.IsFalse)
		c.Assert(err, qt.ErrorMatches, `unknown migration directory format "bogus".*`)
	})
}

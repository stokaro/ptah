package migratesum_test

import (
	"crypto/sha256"
	"encoding/base64"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

// TestCompute_CoversNativeFilesByteForByte covers a file of a native migration
// format by the hash of its bytes, though no engine is selected to declare the
// format, and changes the sum when one byte of it changes.
func TestCompute_CoversNativeFilesByteForByte(t *testing.T) {
	c := qt.New(t)
	up := `{"op":"create","capacity":10}` + "\n"
	base := map[string]string{
		"0000000001_init.up.docfix.json":   up,
		"0000000001_init.down.docfix.json": `{"op":"drop"}` + "\n",
		"README.md":                        "not a migration\n",
	}
	changed := map[string]string{
		"0000000001_init.up.docfix.json":   `{"op":"create","capacity":11}` + "\n",
		"0000000001_init.down.docfix.json": `{"op":"drop"}` + "\n",
	}

	sum, err := migratesum.Compute(fixture(base))
	changedSum, changedErr := migratesum.Compute(fixture(changed))

	c.Assert(err, qt.IsNil)
	digest := sha256.Sum256([]byte(up))
	c.Assert(sum.Entries, qt.HasLen, 2)
	c.Assert(sum.Entries[1], qt.Equals, migratesum.Entry{Name: "0000000001_init.up.docfix.json", Hash: "h1:" + base64.StdEncoding.EncodeToString(digest[:])})
	c.Assert(changedErr, qt.IsNil)
	c.Assert(changedSum.Entries[1].Hash, qt.Not(qt.Equals), sum.Entries[1].Hash)
	c.Assert(changedSum.DirHash, qt.Not(qt.Equals), sum.DirHash)
}

// TestCompute_LeavesOutLeftoverCopies hashes a SQL directory as if the
// leftover copies of its migrations were absent, as a run reads it: the sum
// of the directory with them equals the sum without them.
func TestCompute_LeavesOutLeftoverCopies(t *testing.T) {
	c := qt.New(t)
	base := map[string]string{
		"0000000001_init.up.sql":   "CREATE TABLE t (id int);\n",
		"0000000001_init.down.sql": "DROP TABLE t;\n",
	}
	withLeftovers := map[string]string{
		"0000000001_init.up.sql":      "CREATE TABLE t (id int);\n",
		"0000000001_init.down.sql":    "DROP TABLE t;\n",
		"0000000001_init.up.sql.orig": "CREATE TABLE t (id bigint);\n",
		"0000000001_init.down.sql~":   "DROP TABLE t;\n",
	}

	sum, err := migratesum.Compute(fixture(base))
	leftoverSum, leftoverErr := migratesum.Compute(fixture(withLeftovers))

	c.Assert(err, qt.IsNil)
	c.Assert(leftoverErr, qt.IsNil)
	c.Assert(leftoverSum, qt.DeepEquals, sum)
}

// TestComputeWithFormat_AtlasLeavesNestedFilesAlone hashes an Atlas-format
// directory whose native-shaped file sits below its top level, which Atlas
// does not read.
func TestComputeWithFormat_AtlasLeavesNestedFilesAlone(t *testing.T) {
	c := qt.New(t)
	dir := fixture(map[string]string{
		"20260101000000_init.sql":      "CREATE TABLE t (id int);\n",
		"seed/0000000001_users.up.csv": "id\n1\n",
	})

	sum, err := migratesum.ComputeWithFormat(dir, migrationfile.DirFormatAtlas)

	c.Assert(err, qt.IsNil)
	c.Assert(sum.Entries, qt.HasLen, 1)
	c.Assert(sum.Entries[0].Name, qt.Equals, "20260101000000_init.sql")
}

// TestComputeWithFormat_FailurePath refuses a native file in a directory
// atlas.sum hashes, which covers the .sql files alone, rather than write a sum
// that leaves the file out.
func TestComputeWithFormat_FailurePath(t *testing.T) {
	t.Run("atlas format", func(t *testing.T) {
		c := qt.New(t)
		dir := fixture(map[string]string{
			"20260101000000_init.sql":        "CREATE TABLE t (id int);\n",
			"0000000002_more.up.docfix.json": `{"op":"create"}` + "\n",
		})

		sum, err := migratesum.ComputeWithFormat(dir, migrationfile.DirFormatAtlas)

		c.Assert(err, qt.ErrorMatches, `(?s)migration file of a format that is not SQL in an Atlas-format directory: `+
			`0000000002_more\.up\.docfix\.json \(format "docfix\.json"\)\..*`)
		c.Assert(sum, qt.IsNil)
	})
	t.Run("directory atlas.sum governs", func(t *testing.T) {
		c := qt.New(t)
		dir := fixture(map[string]string{
			"atlas.sum":                      "h1:x\n",
			"0000000002_more.up.docfix.json": `{"op":"create"}` + "\n",
		})

		sum, err := migratesum.ComputeWithFormat(dir, migrationfile.DirFormatAuto)

		c.Assert(err, qt.ErrorMatches, `(?s)migration file of a format that is not SQL in an Atlas-format directory: .*`)
		c.Assert(sum, qt.IsNil)
	})
}

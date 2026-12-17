package migratesum_test

import (
	"crypto/sha256"
	"encoding/base64"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratesum"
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

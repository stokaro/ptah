package builtindialects_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
)

// The community binary does not see a table under MariaDB's default collation,
// so the table both programs share states the collation that binary gives it.
// integration/atlasreference/migrateapply measures the hand-over on a server.
func TestAtlasRevisionTable_MySQLFamilyStatesItsCollation(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			described, known := platform.Lookup(dialect)
			c.Assert(known, qt.IsTrue)
			c.Assert(described.RevisionTable.CreateAtlas, qt.Contains, "DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
		})
	}
}

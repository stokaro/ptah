//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

const (
	castFilesFrom = `CREATE TABLE t (id int PRIMARY KEY, n numeric, v1 text, "V" int, v int,
  CONSTRAINT c1 CHECK (n > 5::numeric/2),
  CONSTRAINT c2 CHECK (v1::int > 5),
  CONSTRAINT c3 CHECK ("V" > 0));
CREATE INDEX i1 ON t (id) WHERE v1::int > 5;
`
	castFilesTo = `CREATE TABLE t (id int PRIMARY KEY, n numeric, v1 text, "V" int, v int,
  CONSTRAINT c1 CHECK (n > 5/2),
  CONSTRAINT c2 CHECK (v1::numeric > 5),
  CONSTRAINT c3 CHECK ("v" > 0));
CREATE INDEX i1 ON t (id) WHERE v1::numeric > 5;
`
)

// TestSchemaDiffOfTwoFilesFindsWhatALiveComparisonFindsE2E changes a cast in
// two CHECKs and a partial index, and the letter case of a quoted column. The
// server tells each pair apart, so a comparison with a database that holds the
// first file plans all four, and so does a comparison of the two files, which
// asks no server how it spells either side.
func TestSchemaDiffOfTwoFilesFindsWhatALiveComparisonFindsE2E(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	from, to := filepath.Join(dir, "from.sql"), filepath.Join(dir, "to.sql")
	c.Assert(os.WriteFile(from, []byte(castFilesFrom), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(to, []byte(castFilesTo), 0o600), qt.IsNil)
	dev, _ := scratchReplayDatabase(c)
	live := databaseBuiltFrom(c, castFilesFrom)

	files := runPtahIn(c, "schema", "diff", "--from", from, "--to", to, "--dev-url", dev)
	held := runPtahIn(c, "schema", "apply", "--db-url", live, "--schema-file", to, "--dry-run")

	c.Assert(files.ExitCode, qt.Equals, 0, historyComment(files))
	c.Assert(held.ExitCode, qt.Equals, 0, historyComment(held))
	for _, statement := range []string{
		`ADD CONSTRAINT "c1"`, `ADD CONSTRAINT "c2"`, `ADD CONSTRAINT "c3"`, `CREATE INDEX "i1"`,
	} {
		c.Assert(strings.Count(files.Stdout, statement), qt.Equals, 1, historyComment(files))
		c.Assert(strings.Count(held.Stdout, statement), qt.Equals, 1, historyComment(held))
	}
	unchanged := runPtahIn(c, "schema", "diff", "--from", from, "--to", from, "--dev-url", dev)
	c.Assert(unchanged.Stdout, qt.Contains, "Schemas are synced")
}

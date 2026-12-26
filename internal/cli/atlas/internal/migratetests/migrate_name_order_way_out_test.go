package migratetests_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// applyBeforeVersionTen applies the versions 1 and 2 of a golang-migrate directory in
// place.
func applyBeforeVersionTen(c *qt.C) sourceHistory {
	c.Helper()
	return applySourceHistory(c, "golang-migrate",
		sourceHistoryFile{"1_a.up.sql", "CREATE TABLE a (id int);\n"},
		sourceHistoryFile{"2_b.up.sql", "CREATE TABLE b (id int);\n"},
	)
}

// takeNameOrderWayOut adds the version 10, whose name sorts in front of the others,
// and follows the refusal: versions of one width, a new atlas.sum, and the statements
// that apply prints in each round.
func takeNameOrderWayOut(c *qt.C, history sourceHistory, rounds int) {
	c.Helper()
	history.write(c, sourceHistoryFile{"10_c.up.sql", "CREATE TABLE c (id int);\n"})
	_, _, err := history.run("apply")
	c.Assert(err, qt.ErrorMatches, `(?s).*same number of digits and run .migrate hash.,.*`)

	c.Assert(os.Rename(filepath.Join(history.dir, "1_a.up.sql"), filepath.Join(history.dir, "01_a.up.sql")), qt.IsNil)
	c.Assert(os.Rename(filepath.Join(history.dir, "2_b.up.sql"), filepath.Join(history.dir, "02_b.up.sql")), qt.IsNil)
	history.write(c)
	for range rounds {
		_, _, err = history.run("apply")
		c.Assert(err, qt.IsNotNil)
		statements := updateStatements(err.Error())
		c.Assert(statements, qt.HasLen, 2)
		history.exec(c, statements...)
	}
}

func TestCompatMigrateApply_NamesOutOfVersionOrderWayOut(t *testing.T) {
	c := qt.New(t)
	history := applyBeforeVersionTen(c)

	takeNameOrderWayOut(c, history, 1)

	stdout, stderr, err := history.run("apply")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
	c.Assert(stdout, qt.Contains, "CREATE TABLE c")
	history.assertUpToDate(c)
}

// The community binary records a hash that depends on the file name, so its history
// takes a second round, for the checksums.
func TestCompatMigrateApply_NamesOutOfVersionOrderWayOut_CommunityHistory(t *testing.T) {
	c := qt.New(t)
	history := applyBeforeVersionTen(c)
	sums := history.sumHashes(c)
	history.exec(c,
		"UPDATE atlas_schema_revisions SET hash = '"+sums["1_a.up.sql"]+"' WHERE version = '1'",
		"UPDATE atlas_schema_revisions SET hash = '"+sums["2_b.up.sql"]+"' WHERE version = '2'",
	)

	takeNameOrderWayOut(c, history, 2)

	stdout, stderr, err := history.run("apply")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
	c.Assert(stdout, qt.Contains, "CREATE TABLE c")
	history.assertUpToDate(c)
}

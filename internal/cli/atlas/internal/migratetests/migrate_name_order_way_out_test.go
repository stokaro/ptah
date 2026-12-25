package migratetests_test

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestCompatMigrateApply_NamesOutOfVersionOrderWayOut follows the refusal of a
// directory whose names sort in another order than its versions. Versions of one
// width and a new atlas.sum let apply print the statements that respell the history,
// and then the added file runs, whichever binary wrote the history. The community
// binary records a hash that depends on the file name, so its history takes a second
// round, for the checksums.
func TestCompatMigrateApply_NamesOutOfVersionOrderWayOut(t *testing.T) {
	tests := []struct {
		name string
		// hashes returns the checksums the history holds in place of the ones
		// Ptah recorded.
		hashes func(*qt.C, sourceHistory) map[string]string
		rounds int
	}{
		{name: "history of Ptah", rounds: 1, hashes: func(c *qt.C, h sourceHistory) map[string]string { return h.recorded(c) }},
		{name: "history of the community binary", rounds: 2, hashes: func(c *qt.C, h sourceHistory) map[string]string {
			sums := h.sumHashes(c)
			return map[string]string{"1": sums["1_a.up.sql"], "2": sums["2_b.up.sql"]}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			history := applySourceHistory(c, "golang-migrate",
				sourceHistoryFile{"1_a.up.sql", "CREATE TABLE a (id int);\n"},
				sourceHistoryFile{"2_b.up.sql", "CREATE TABLE b (id int);\n"},
			)
			hashes := test.hashes(c, history)
			for _, version := range slices.Sorted(maps.Keys(hashes)) {
				history.exec(c, "UPDATE atlas_schema_revisions SET hash = '"+hashes[version]+"' WHERE version = '"+version+"'")
			}
			history.write(c, sourceHistoryFile{"10_c.up.sql", "CREATE TABLE c (id int);\n"})
			_, _, err := history.run("apply")
			c.Assert(err, qt.ErrorMatches, `(?s).*same number of digits and run .migrate hash.,.*`)

			c.Assert(os.Rename(filepath.Join(history.dir, "1_a.up.sql"), filepath.Join(history.dir, "01_a.up.sql")), qt.IsNil)
			c.Assert(os.Rename(filepath.Join(history.dir, "2_b.up.sql"), filepath.Join(history.dir, "02_b.up.sql")), qt.IsNil)
			history.write(c)
			for range test.rounds {
				_, _, err = history.run("apply")
				c.Assert(err, qt.IsNotNil)
				statements := updateStatements(err.Error())
				c.Assert(statements, qt.HasLen, 2)
				history.exec(c, statements...)
			}

			stdout, stderr, err := history.run("apply")
			c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
			c.Assert(stdout, qt.Contains, "CREATE TABLE c")
			history.assertUpToDate(c)
		})
	}
}

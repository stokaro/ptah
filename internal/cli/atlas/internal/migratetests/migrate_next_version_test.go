package migratetests_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// These tests join the commands that write a migration with the one that runs it.
// `migrate apply` takes a directory in file-name order and refuses it where the
// tool that owns the layout would run it in another order, so `migrate new` and
// `migrate diff` have to write a version that is last both ways.

type nextVersionRow struct {
	name   string
	format string
	// applied are the migrations of the directory, all applied.
	applied []sourceHistoryFile
	// written is the file with the up SQL of the new migration, and body what the
	// author puts into it.
	written sourceHistoryFile
}

func nextVersionRows() []nextVersionRow {
	const (
		first  = "CREATE TABLE first_t (id INTEGER PRIMARY KEY);\n"
		second = "CREATE TABLE second_t (id INTEGER PRIMARY KEY);\n"
		third  = "CREATE TABLE third_t (id INTEGER PRIMARY KEY);\n"
	)
	return []nextVersionRow{{
		name: "golang-migrate", format: "golang-migrate",
		applied: []sourceHistoryFile{{"1_a.up.sql", first}, {"2_b.up.sql", second}},
		written: sourceHistoryFile{"3_third.up.sql", third},
	}, {
		name: "Goose, padded versions", format: "goose",
		applied: []sourceHistoryFile{{"301_a.sql", "-- +goose Up\n" + first}, {"302_b.sql", "-- +goose Up\n" + second}},
		written: sourceHistoryFile{"303_third.sql", "-- +goose Up\n" + third},
	}, {
		name: "dbmate", format: "dbmate",
		applied: []sourceHistoryFile{{"1_a.sql", "-- migrate:up\n" + first}, {"2_b.sql", "-- migrate:up\n" + second}},
		written: sourceHistoryFile{"3_third.sql", "-- migrate:up\n" + third},
	}, {
		name: "Liquibase", format: "liquibase",
		applied: []sourceHistoryFile{
			{"1_a.sql", "--liquibase formatted sql\n--changeset a:1\n" + first},
			{"2_b.sql", "--liquibase formatted sql\n--changeset a:2\n" + second},
		},
		written: sourceHistoryFile{"3_third.sql", "--liquibase formatted sql\n--changeset a:3\n" + third},
	}, {
		name: "Flyway timestamps", format: "flyway",
		applied: []sourceHistoryFile{{"V20991231235958__a.sql", first}, {"V20991231235959__b.sql", second}},
		written: sourceHistoryFile{"V21000101000000__third.sql", third},
	}, {
		name: "Flyway", format: "flyway",
		applied: []sourceHistoryFile{{"V3__a.sql", first}, {"V3.1__b.sql", second}},
		written: sourceHistoryFile{"V4__third.sql", third},
	}}
}

func TestCompatMigrateNew_WritesAVersionThatRunsLast(t *testing.T) {
	for _, test := range nextVersionRows() {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			history := applySourceHistory(c, test.format, test.applied...)

			_, stderr, err := runCompatExit("migrate", "new", "third", "--dir", history.dirURL())
			c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
			_, err = os.Stat(filepath.Join(history.dir, test.written.name))
			c.Assert(err, qt.IsNil)

			history.write(c, test.written)
			stdout, stderr, err := history.run("apply")
			c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
			c.Assert(stdout, qt.Contains, "third_t")
			history.assertUpToDate(c)
		})
	}
}

func TestCompatMigrateDiff_WritesAVersionThatRunsLast(t *testing.T) {
	for _, test := range nextVersionRows() {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			history := applySourceHistory(c, test.format, test.applied...)

			_, stderr, err := history.diff(c)
			c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
			_, err = os.Stat(filepath.Join(history.dir, test.written.name))
			c.Assert(err, qt.IsNil)

			stdout, stderr, err := history.run("apply")
			c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
			c.Assert(stdout, qt.Contains, "third_t")
			history.assertUpToDate(c)
		})
	}
}

// diff plans the tables of the fixture against the directory, which holds all but
// third_t.
func (h sourceHistory) diff(c *qt.C) (stdout, stderr string, err error) {
	c.Helper()
	target := filepath.Join(c.TempDir(), "target.sql")
	c.Assert(os.WriteFile(target, []byte(
		"CREATE TABLE first_t (id INTEGER PRIMARY KEY);\n"+
			"CREATE TABLE second_t (id INTEGER PRIMARY KEY);\n"+
			"CREATE TABLE third_t (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	// A temporary path can include a comma from the subtest name.
	source := `"file://` + strings.ReplaceAll(filepath.ToSlash(target), `"`, `""`) + `"`
	return runCompatExit("migrate", "diff", "third", "--dir", h.dirURL(),
		"--to", source, "--dev-url", "sqlite://file?mode=memory")
}

// TestCompatMigrateNewAndDiff_RefuseWhereNoVersionRunsLast covers a directory whose
// next number is wider than the others. 10_ sorts in front of 9_, so either command
// refuses and writes nothing.
func TestCompatMigrateNewAndDiff_RefuseWhereNoVersionRunsLast(t *testing.T) {
	const refusal = `(?s).*no version for a new migration comes after 9_b\.up\.sql .* and 10\); ` +
		`give every version the same number of digits, or convert the directory with .migrate import., which does so`
	files := []sourceHistoryFile{
		{"8_a.up.sql", "CREATE TABLE first_t (id INTEGER PRIMARY KEY);\n"},
		{"9_b.up.sql", "CREATE TABLE second_t (id INTEGER PRIMARY KEY);\n"},
	}

	t.Run("new", func(t *testing.T) {
		c := qt.New(t)
		history := applySourceHistory(c, "golang-migrate", files...)
		_, _, err := runCompatExit("migrate", "new", "third", "--dir", history.dirURL())
		c.Assert(err, qt.ErrorMatches, refusal)
		c.Assert(atlasDirEntryNames(c, history.dir), qt.DeepEquals, []string{"8_a.up.sql", "9_b.up.sql", "atlas.sum"})
		history.assertUpToDate(c)
	})

	t.Run("diff", func(t *testing.T) {
		c := qt.New(t)
		history := applySourceHistory(c, "golang-migrate", files...)
		_, _, err := history.diff(c)
		c.Assert(err, qt.ErrorMatches, refusal)
		c.Assert(atlasDirEntryNames(c, history.dir), qt.DeepEquals, []string{"8_a.up.sql", "9_b.up.sql", "atlas.sum"})
		history.assertUpToDate(c)
	})
}

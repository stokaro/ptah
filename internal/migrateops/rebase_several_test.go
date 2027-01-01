package migrateops_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migrateops"
	"ptah.run/migration/migrationfile"
)

// rebaseOne moves one migration and returns the version it landed on.
func rebaseOne(dir, version string, format migrationfile.DirFormat, data migrationfile.AtlasTemplateData) (int64, error) {
	moved, _, err := migrateops.Rebase(dir, []string{version}, format, data)
	if err != nil {
		return 0, err
	}
	return moved[0].NewVersion, nil
}

// fourMigrations is an Atlas directory with the versions 1 to 4.
func fourMigrations(t *testing.T) string {
	t.Helper()
	return atlasDir(t, map[string]string{
		"1_one.sql":   "CREATE TABLE one (id int);\n",
		"2_two.sql":   "CREATE TABLE two (id int);\n",
		"3_three.sql": "CREATE TABLE three (id int);\n",
		"4_four.sql":  "CREATE TABLE four (id int);\n",
	})
}

// descriptions lists the migrations of an Atlas directory in the order they run.
func descriptions(c *qt.C, dir string) []string {
	c.Helper()
	files, err := migrationfile.Reading{Format: migrationfile.DirFormatAtlas}.Discover(os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	names := make([]string, 0, len(files))
	for _, file := range files {
		_, name, _ := strings.Cut(strings.TrimSuffix(file.Path, ".sql"), "_")
		names = append(names, name)
	}
	return names
}

// snapshot is every file of a directory with its content.
func snapshot(c *qt.C, dir string) map[string]string {
	c.Helper()
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	contents := make(map[string]string, len(entries))
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		c.Assert(err, qt.IsNil)
		contents[entry.Name()] = string(data)
	}
	return contents
}

func TestRebaseSeveral_MovesThemInTheOrderGiven(t *testing.T) {
	for _, test := range []struct {
		name     string
		versions []string
		want     []string
	}{
		{name: "in history order", versions: []string{"1", "2"}, want: []string{"three", "four", "one", "two"}},
		{name: "in another order", versions: []string{"2", "1"}, want: []string{"three", "four", "two", "one"}},
		{name: "with the last one", versions: []string{"4", "1"}, want: []string{"two", "three", "four", "one"}},
		{name: "swapping the last two", versions: []string{"4", "3"}, want: []string{"one", "two", "four", "three"}},
		{name: "all of them", versions: []string{"4", "3", "2", "1"}, want: []string{"four", "three", "two", "one"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := fourMigrations(t)

			moved, res, err := migrateops.Rebase(dir, test.versions, migrationfile.DirFormatAtlas, migrationfile.AtlasTemplateData{})

			c.Assert(err, qt.IsNil)
			c.Assert(moved, qt.HasLen, len(test.versions))
			for index, migration := range moved {
				c.Assert(migration.Version, qt.Equals, test.versions[index])
				c.Assert(migration.Files, qt.HasLen, 1)
			}
			c.Assert(res.Files, qt.HasLen, len(test.versions))
			c.Assert(descriptions(c, dir), qt.DeepEquals, test.want)
			validates(c, dir, migrationfile.DirFormatAtlas)
		})
	}
}

func TestRebaseSeveral_MovesPairs(t *testing.T) {
	c := qt.New(t)
	dir := ptahFixture(t)

	moved, _, err := migrateops.Rebase(dir, []string{"1", "2"}, migrationfile.DirFormatPtah, migrationfile.AtlasTemplateData{})

	c.Assert(err, qt.IsNil)
	c.Assert(moved, qt.HasLen, 2)
	c.Assert(moved[0].NewVersion > 3, qt.IsTrue)
	c.Assert(moved[1].NewVersion > moved[0].NewVersion, qt.IsTrue)
	c.Assert(moved[0].Files, qt.DeepEquals, []string{
		fmt.Sprintf("%010d_first.down.sql", moved[0].NewVersion), fmt.Sprintf("%010d_first.up.sql", moved[0].NewVersion),
	})
	validates(c, dir, migrationfile.DirFormatPtah)
}

// A refusal about any of the migrations leaves every file where it was, the
// integrity file included.
func TestRebaseSeveral_RefusalRenamesNothing(t *testing.T) {
	for _, test := range []struct {
		name     string
		versions []string
		want     string
	}{
		{name: "one that is not there", versions: []string{"1", "9"}, want: `migration version 9 not found in .*`},
		{name: "one named twice", versions: []string{"1", "2", "1"}, want: `migration version 1 is named twice`},
		{name: "already last in this order", versions: []string{"3", "4"}, want: `migration versions 3, 4 are already last in this order; rebase would not move them`},
		{name: "a checkpoint among them", versions: []string{"1", "2"}, want: `cannot rebase checkpoint 2_two\.sql, .*`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := fourMigrations(t)
			c.Assert(os.WriteFile(filepath.Join(dir, "2_two.sql"), []byte("-- atlas:checkpoint\n\nCREATE TABLE two (id int);\n"), 0o600), qt.IsNil)
			before := snapshot(c, dir)

			_, _, err := migrateops.Rebase(dir, test.versions, migrationfile.DirFormatAtlas, migrationfile.AtlasTemplateData{})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(snapshot(c, dir), qt.DeepEquals, before)
		})
	}
}

// A failure after the renames puts the files back, so a run that reports an
// error has moved nothing. A directory in the place of the integrity file is
// what fails here.
func TestRebaseSeveral_PutsTheFilesBackWhenItCannotFinish(t *testing.T) {
	c := qt.New(t)
	dir := fourMigrations(t)
	c.Assert(os.Remove(filepath.Join(dir, "atlas.sum")), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(dir, "atlas.sum", "occupied"), 0o700), qt.IsNil)

	_, _, err := migrateops.Rebase(dir, []string{"1", "2"}, migrationfile.DirFormatAtlas, migrationfile.AtlasTemplateData{})

	c.Assert(err, qt.ErrorMatches, `(?s).*atlas\.sum.*`)
	c.Assert(descriptions(c, dir), qt.DeepEquals, []string{"one", "two", "three", "four"})
	_, statErr := os.Stat(filepath.Join(dir, "1_one.sql"))
	c.Assert(statErr, qt.IsNil)
}

// The second rename is the one that fails here: its new name has more bytes than
// a file system takes, because the new version is longer. The first migration
// then has its old name again.
func TestRebaseSeveral_PutsTheFilesBackWhenARenameFails(t *testing.T) {
	c := qt.New(t)
	long := "2_" + strings.Repeat("x", 247) + ".sql"
	dir := atlasDir(t, map[string]string{
		"1_one.sql":   "CREATE TABLE one (id int);\n",
		long:          "CREATE TABLE two (id int);\n",
		"3_three.sql": "CREATE TABLE three (id int);\n",
	})
	before := snapshot(c, dir)

	_, _, err := migrateops.Rebase(dir, []string{"1", "2"}, migrationfile.DirFormatAtlas, migrationfile.AtlasTemplateData{})

	c.Assert(err, qt.ErrorMatches, `(?s)rename 2_x+\.sql: .*`)
	c.Assert(snapshot(c, dir), qt.DeepEquals, before)
}

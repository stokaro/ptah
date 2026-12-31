package migratetests_test

import (
	"path/filepath"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

var writtenVersion = regexp.MustCompile(`\d{14}`)

// writtenNames lists the files in dir with the version of each replaced, so two
// runs in different seconds compare.
func writtenNames(c *qt.C, dir string) []string {
	c.Helper()
	var names []string
	for _, name := range dirEntryNames(c, dir) {
		names = append(names, writtenVersion.ReplaceAllString(name, "<version>"))
	}
	return names
}

// diffIntoEmptyDir runs `migrate diff` over a directory that does not exist
// yet, with a schema of one table, and returns the directory.
func diffIntoEmptyDir(c *qt.C, format string, name ...string) (dir, output string, err error) {
	c.Helper()
	dir = filepath.Join(c.TempDir(), "migrations")
	args := append([]string{"migrate", "diff"}, name...)
	output, err = runAtlasPrecondition(c, append(args,
		"--dir", "file://"+filepath.ToSlash(dir)+"?format="+format,
		"--to", "sqlite://"+atlastest.SeedSQLiteDB(c, "CREATE TABLE desired_users (id INTEGER PRIMARY KEY)"),
		"--dev-url", "sqlite://"+filepath.Join(c.TempDir(), "dev.db"),
	)...)
	return dir, output, err
}

// A script looks for the file it asked for. Both verbs write the name as it was
// given, without surrounding white space, and the directory reads back.
func TestCompatCommand_MigrateDiffAndNewWriteTheSameName(t *testing.T) {
	layouts := []struct {
		format string
		want   func(name string) []string
	}{
		{format: "atlas", want: func(name string) []string {
			return []string{"<version>_" + name + ".sql", "atlas.sum"}
		}},
		{format: "golang-migrate", want: func(name string) []string {
			return []string{"<version>_" + name + ".down.sql", "<version>_" + name + ".up.sql", "atlas.sum"}
		}},
		{format: "flyway", want: func(name string) []string {
			return []string{"U<version>__" + name + ".sql", "V<version>__" + name + ".sql", "atlas.sum"}
		}},
		{format: "goose", want: func(name string) []string {
			return []string{"<version>_" + name + ".sql", "atlas.sum"}
		}},
		{format: "dbmate", want: func(name string) []string {
			return []string{"<version>_" + name + ".sql", "atlas.sum"}
		}},
		{format: "liquibase", want: func(name string) []string {
			return []string{"<version>_" + name + ".sql", "atlas.sum"}
		}},
	}
	names := []struct{ given, written string }{
		{given: "AddUsers-V2.1", written: "AddUsers-V2.1"},
		{given: "добавить", written: "добавить"},
		{given: "add users", written: "add users"},
		{given: "  padded  ", written: "padded"},
	}
	for _, layout := range layouts {
		for _, name := range names {
			t.Run(layout.format+"/"+name.given, func(t *testing.T) {
				c := qt.New(t)
				created := filepath.Join(c.TempDir(), "migrations")
				out, err := runAtlasPrecondition(c, "migrate", "new", name.given,
					"--dir", "file://"+filepath.ToSlash(created)+"?format="+layout.format)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))

				planned, out, err := diffIntoEmptyDir(c, layout.format, name.given)

				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
				c.Assert(writtenNames(c, planned), qt.DeepEquals, layout.want(name.written))
				c.Assert(writtenNames(c, planned), qt.DeepEquals, writtenNames(c, created))
				out, err = runAtlasPrecondition(c, "migrate", "validate",
					"--dir", "file://"+filepath.ToSlash(planned)+"?format="+layout.format)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			})
		}
	}
}

// Without a name the native layout has the version alone, as the community
// binary writes it. An external layout needs a name for its own tool to run the
// file, and `migrate new` refuses there.
func TestCompatCommand_MigrateDiffWithoutAName(t *testing.T) {
	tests := []struct {
		format string
		want   []string
	}{
		{format: "atlas", want: []string{"<version>.sql", "atlas.sum"}},
		{format: "golang-migrate", want: []string{"<version>_migration.down.sql", "<version>_migration.up.sql", "atlas.sum"}},
		{format: "flyway", want: []string{"U<version>__migration.sql", "V<version>__migration.sql", "atlas.sum"}},
		{format: "goose", want: []string{"<version>_migration.sql", "atlas.sum"}},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)

			dir, out, err := diffIntoEmptyDir(c, test.format)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(writtenNames(c, dir), qt.DeepEquals, test.want)
		})
	}
}

// A name whose file Ptah would not read back as a new migration, or that a
// reader of the directory would not see as it is, is refused by both verbs, and
// neither leaves a file.
func TestCompatCommand_MigrationNameNotWritten_FailurePath(t *testing.T) {
	tests := []struct {
		name, given, format, want string
	}{
		{name: "the down half of a pair", given: "x.down", format: "atlas",
			want: `migration name "x.down" composes the file name <version>_x.down.sql, which this tool does not read back as a new migration`},
		{name: "a line break", given: "a\nb", format: "atlas",
			want: `migration name "a\nb" holds a control character or a byte that is not text, ` +
				`which a listing of the directory does not show as it is`},
		{name: "a tab", given: "a\tb", format: "atlas",
			want: `migration name "a\tb" holds a control character or a byte that is not text, ` +
				`which a listing of the directory does not show as it is`},
		{name: "a line break in an external layout", given: "a\nb", format: "goose",
			want: `migration name must be a single file name element, without a path separator or control character`},
		{name: "a tab in an external layout", given: "a\tb", format: "goose",
			want: `migration name must be a single file name element, without a path separator or control character`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			created := filepath.Join(c.TempDir(), "migrations")

			out, err := runAtlasPrecondition(c, "migrate", "new", test.given,
				"--dir", "file://"+filepath.ToSlash(created)+"?format="+test.format)
			c.Assert(err, qt.IsNotNil)
			c.Assert(out, qt.Contains, test.want)

			planned, out, err := diffIntoEmptyDir(c, test.format, test.given)
			c.Assert(err, qt.IsNotNil)
			c.Assert(out, qt.Contains, test.want)
			left, err := filepath.Glob(filepath.Join(planned, "*"))
			c.Assert(err, qt.IsNil)
			c.Assert(left, qt.HasLen, 0)
		})
	}
}

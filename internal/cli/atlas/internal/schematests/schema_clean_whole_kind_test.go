package schematests_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// A trigger goes with its table, so a cleanup that leaves out every trigger
// and drops the table of one is refused, and drops nothing. A database with no
// trigger holds nothing the selector could lose.
func TestSchemaCleanWholeKind_FailurePath(t *testing.T) {
	c := qt.New(t)
	path := atlastest.SeedSQLiteDB(c, "CREATE TABLE t (id INTEGER); CREATE TRIGGER trg AFTER INSERT ON t BEGIN SELECT 1; END;")

	_, _, err := atlastest.RunCompat("schema", "clean", "--url", "sqlite://"+path, "--auto-approve", "--exclude", "*[type=trigger]")

	c.Assert(err, qt.ErrorMatches, `the --exclude selection leaves out "\*\[type=trigger\]", and trigger "trg" would go with "main\.t", which the run drops; .*`)
	c.Assert(atlastest.SqliteHasTable(t, path, "t"), qt.IsTrue)
}

// An index or a key is part of its table and goes with it, so a list that names
// such a kind for other commands does not stop a cleanup. One line says so.
func TestSchemaCleanWholeKind_PartsOfATable(t *testing.T) {
	for _, test := range []struct {
		name, exclude, want string
	}{
		{name: "index", exclude: `"*[type=index]"`, want: `"*[type=index]"`},
		{name: "constraint", exclude: `"*[type=constraint]"`, want: `"*[type=constraint]"`},
		{name: "column", exclude: `"*[type=column]"`, want: `"*[type=column]"`},
		{
			name: "two kinds", exclude: `"*[type=check]", "*[type=foreign_key]"`,
			want: `"*[type=check]", "*[type=foreign_key]"`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := atlastest.SeedSQLiteDB(c,
				"CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER CHECK (n > 0), p INTEGER REFERENCES t (id)); CREATE INDEX i ON t (n);")
			config := filepath.Join(c.TempDir(), "atlas.hcl")
			c.Assert(os.WriteFile(config, []byte("env \"local\" {\n  url     = "+strconv.Quote("sqlite://"+filepath.ToSlash(path))+
				"\n  exclude = ["+test.exclude+"]\n}\n"), 0o600), qt.IsNil)

			_, stderr, err := atlastest.RunCompat("schema", "clean", "--config", config, "--env", "local", "--auto-approve")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(stderr, qt.Contains, "leaves out parts of a table, and they go with each table the run drops: "+test.want+".\n")
			c.Assert(strings.Count(stderr, "Warning:"), qt.Equals, 1)
			c.Assert(atlastest.SqliteHasTable(t, path, "t"), qt.IsFalse)
		})
	}
}

// A cleanup that drops no table takes no part of one, and has nothing to say.
func TestSchemaCleanWholeKind_NoTableIsDropped(t *testing.T) {
	c := qt.New(t)
	path := atlastest.SeedSQLiteDB(c, "CREATE TABLE t (id INTEGER PRIMARY KEY); CREATE VIEW v AS SELECT 1 AS one;")

	_, stderr, err := atlastest.RunCompat("schema", "clean", "--url", "sqlite://"+path, "--auto-approve",
		"--exclude", "t", "--exclude", "*[type=index]")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(stderr, qt.Not(qt.Contains), "Warning:")
	c.Assert(atlastest.SqliteHasTable(t, path, "t"), qt.IsTrue)
}

func TestSchemaCleanWholeKind_HappyPath(t *testing.T) {
	c := qt.New(t)
	path := atlastest.SeedSQLiteDB(c, "CREATE TABLE t (id INTEGER)")

	_, stderr, err := atlastest.RunCompat("schema", "clean", "--url", "sqlite://"+path, "--auto-approve", "--exclude", "*[type=trigger]")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(atlastest.SqliteHasTable(t, path, "t"), qt.IsFalse)
}

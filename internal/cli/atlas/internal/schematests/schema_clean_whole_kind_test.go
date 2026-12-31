package schematests_test

import (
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

func TestSchemaCleanWholeKind_HappyPath(t *testing.T) {
	c := qt.New(t)
	path := atlastest.SeedSQLiteDB(c, "CREATE TABLE t (id INTEGER)")

	_, stderr, err := atlastest.RunCompat("schema", "clean", "--url", "sqlite://"+path, "--auto-approve", "--exclude", "*[type=trigger]")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(atlastest.SqliteHasTable(t, path, "t"), qt.IsFalse)
}

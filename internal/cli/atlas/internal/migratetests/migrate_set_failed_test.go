package migratetests_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// An operator finishes a failed migration by hand and declares it applied with
// `migrate set`. The next apply goes on after it. The community binary resumes
// the migration at the statement that failed instead, so the declaration has no
// effect there.
func TestCompatMigrateSet_OverAFailedMigration_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	dbPath := filepath.Join(c.TempDir(), "set.db")
	for name, content := range map[string]string{
		"1_a.sql": "CREATE TABLE a (id int);\n",
		"2_b.sql": "-- atlas:txmode none\n\nCREATE TABLE b (id int);\nCREATE TABLE a (id int);\n",
		"3_c.sql": "CREATE TABLE c (id int);\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	atlastest.WriteAtlasApplyProjectSum(c, dir)
	out, err := runMigrateVerb("apply", dir, dbPath)
	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))

	out, err = runMigrateVerb("set", dir, dbPath, "2")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "Current version is 2 (1 set):")
	out, err = runMigrateVerb("status", dir, dbPath)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "  -- Next Version:    3\n")
	c.Assert(out, qt.Not(qt.Contains), "Last migration attempt had errors")
	out, err = runMigrateVerb("apply", dir, dbPath)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(atlastest.SqliteTableCount(c, dbPath, "c"), qt.Equals, 1)
}

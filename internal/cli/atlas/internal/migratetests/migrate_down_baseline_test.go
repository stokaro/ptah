package migratetests_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// `migrate apply --baseline 2` records one row for the versions 1 and 2. A
// rollback to version 1 or to nothing would delete it, and the next apply
// would run both files over the tables they created.
func TestCompatMigrateDown_BelowABaseline_FailurePath(t *testing.T) {
	for _, target := range []string{"0", "1"} {
		t.Run("to version "+target, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			dbPath := filepath.Join(c.TempDir(), "baseline.db")
			for name, content := range map[string]string{
				"1_a.sql": "-- atlas:txtar\n\n-- migration.sql --\nCREATE TABLE t1 (id INTEGER);\n-- down.sql --\nDROP TABLE t1;\n",
				"2_b.sql": "-- atlas:txtar\n\n-- migration.sql --\nCREATE TABLE t2 (id INTEGER);\n-- down.sql --\nDROP TABLE t2;\n",
				"3_c.sql": "-- atlas:txtar\n\n-- migration.sql --\nCREATE TABLE t3 (id INTEGER);\n-- down.sql --\nDROP TABLE t3;\n",
			} {
				c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
			}
			atlastest.WriteAtlasApplyProjectSum(c, dir)
			out, err := runMigrateVerb("apply", dir, dbPath, "--baseline", "2")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))

			out, err = runMigrateVerb("down", dir, dbPath, "--to-version", target)

			c.Assert(err, qt.IsNotNil)
			c.Assert(out, qt.Contains, "cannot roll back to version "+target+": it is below baseline 2, ")
			c.Assert(atlastest.SqliteTableCount(c, dbPath, "t3"), qt.Equals, 1)
			out, err = runMigrateVerb("apply", dir, dbPath)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "No migration files to execute")
		})
	}
}

// runMigrateVerb runs one `ptah-compat migrate` verb over a SQLite database.
func runMigrateVerb(verb, dir, dbPath string, args ...string) (string, error) {
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(append([]string{
		"migrate", verb, "--url", "sqlite://" + filepath.ToSlash(dbPath), "--dir", "file://" + filepath.ToSlash(dir),
	}, args...))
	err := cmd.Execute()
	return out.String(), err
}

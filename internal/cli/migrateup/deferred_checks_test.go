package migrateup_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A directory with a version that is not a number runs its files under their
// positions, and no file is named after a position.
func TestMigrateUpDryRun_DeferredChecksNameTheVersion(t *testing.T) {
	for _, test := range []struct{ name, second, want string }{
		{name: "a version with a letter", second: "v7_add.sql", want: "Deferred checks for 1 migration (v7): a dry run "},
		{name: "a number", second: "7_add.sql", want: "Deferred checks for 1 migration (7): a dry run "},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "5_init.sql"),
				[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, test.second), []byte(
				"-- +ptah check name=\"users_empty\" assert=\"SELECT count(*) = 0 FROM users\" on_fail=abort\n"+
					"ALTER TABLE users ADD COLUMN email TEXT;\n"), 0o600), qt.IsNil)

			out, err := runUp("--db-url", "sqlite://"+filepath.Join(t.TempDir(), "x.db"), "--migrations-dir", dir,
				"--dir-format", "atlas", "--revision-format", "atlas", "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, test.want)
		})
	}
}

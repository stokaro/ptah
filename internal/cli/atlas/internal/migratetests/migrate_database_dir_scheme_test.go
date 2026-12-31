package migratetests_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

// writeHashedMigrations writes ./migrations with one hashed migration.
func writeHashedMigrations(c *qt.C) {
	c.Helper()
	c.Assert(os.Mkdir("migrations", 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("migrations", "1_a.sql"),
		[]byte("CREATE TABLE t (id INTEGER);\n"), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat("migrations", migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
}

// The directory is valid, so each run would write to the database if the
// scheme were not required. The pinned community binary refuses the directory
// before it looks at any other value, which the rows with a second mistake
// pin.
func TestCompatMigrateDatabaseVerbs_RequireADirScheme_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name string
		env  map[string]string
		args []string
	}{
		{name: "apply", args: []string{"apply", "--url", "sqlite://t.db", "--dir", "migrations"}},
		{name: "apply through PTAH_DIR", env: map[string]string{"PTAH_DIR": "migrations"}, args: []string{"apply", "--url", "sqlite://t.db"}},
		{name: "apply without a URL", args: []string{"apply", "--dir", "migrations"}},
		{name: "apply with a bad tx-mode", args: []string{"apply", "--url", "sqlite://t.db", "--dir", "migrations", "--tx-mode", "nope"}},
		{name: "apply with a bad format", args: []string{"apply", "--url", "sqlite://t.db", "--dir", "migrations", "--format", "{{ .Bad"}},
		{name: "set", args: []string{"set", "1", "--url", "sqlite://t.db", "--dir", "migrations"}},
		{name: "set through PTAH_DIR", env: map[string]string{"PTAH_DIR": "migrations"}, args: []string{"set", "1", "--url", "sqlite://t.db"}},
		{name: "set with a bad dir format", args: []string{"set", "1", "--url", "sqlite://t.db", "--dir", "migrations", "--dir-format", "nope"}},
		{name: "set with two versions", args: []string{"set", "1", "2", "--url", "sqlite://t.db", "--dir", "migrations"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			writeHashedMigrations(c)
			for name, value := range test.env {
				t.Setenv(name, value)
			}

			_, _, err := atlastest.RunCompat(append([]string{"migrate"}, test.args...)...)

			c.Assert(err, qt.ErrorMatches, `missing scheme for dir url\. Did you mean "file://migrations"\? `)
			_, err = os.Stat("t.db")
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// A project file gives the directory without its scheme, however it is written
// there, so the requirement holds for the flag alone.
func TestCompatMigrateDatabaseVerbs_ReadAProjectDirWithoutAScheme(t *testing.T) {
	for _, test := range []struct {
		name string
		dir  string
		args []string
	}{
		{name: "apply, bare", dir: "migrations", args: []string{"migrate", "apply", "--env", "local"}},
		{name: "apply, URL", dir: "file://migrations", args: []string{"migrate", "apply", "--env", "local"}},
		{name: "set, bare", dir: "migrations", args: []string{"migrate", "set", "1", "--env", "local"}},
		{name: "set, URL", dir: "file://migrations", args: []string{"migrate", "set", "1", "--env", "local"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			writeHashedMigrations(c)
			c.Assert(os.WriteFile("atlas.hcl", []byte(
				"env \"local\" {\n  url = \"sqlite://t.db\"\n  migration {\n    dir = \""+test.dir+"\"\n  }\n}\n"), 0o600), qt.IsNil)

			_, stderr, err := atlastest.RunCompat(test.args...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			_, err = os.Stat("t.db")
			c.Assert(err, qt.IsNil)
		})
	}
}

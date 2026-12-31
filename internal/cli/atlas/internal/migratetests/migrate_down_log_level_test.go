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

// The rollback forwards to the native command, whose run log goes to stderr.
// This surface keeps it quiet unless the run names a level: PTAH_LOG_LEVEL
// names one, and --log-level wins over it.
func TestCompatMigrateDown_RunLogFollowsTheNamedLevel(t *testing.T) {
	for _, test := range []struct {
		name string
		env  map[string]string
		args []string
		want string
	}{
		{name: "the variable", env: map[string]string{"PTAH_LOG_LEVEL": "debug"}, want: `(?s).*level=INFO msg="\[DRY RUN\] Would execute SQL".*`},
		{name: "the flag", args: []string{"--log-level", "info"}, want: `(?s).*level=INFO msg="\[DRY RUN\] Would execute SQL".*`},
		{
			name: "the flag over the variable", env: map[string]string{"PTAH_LOG_LEVEL": "debug"},
			args: []string{"--log-level", "warn"}, want: "",
		},
		{name: "neither", want: ""},
		{name: "a quieter variable", env: map[string]string{"PTAH_LOG_LEVEL": "error"}, want: ""},
		{name: "an empty variable", env: map[string]string{"PTAH_LOG_LEVEL": ""}, want: ""},
		{name: "a variable that names no level", env: map[string]string{"PTAH_LOG_LEVEL": "loud"}, want: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.Mkdir("migrations", 0o750), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join("migrations", "1_a.up.sql"), []byte("CREATE TABLE t (id INTEGER);\n"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join("migrations", "1_a.down.sql"), []byte("DROP TABLE t;\n"), 0o600), qt.IsNil)
			_, err := migratesum.WriteWithFormat("migrations", migrationfile.DirFormatAtlas)
			c.Assert(err, qt.IsNil)
			_, stderr, err := atlastest.RunCompat("migrate", "apply", "--dir", "file://migrations", "--url", "sqlite://t.db")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			for name, value := range test.env {
				t.Setenv(name, value)
			}

			stdout, stderr, err := atlastest.RunCompat(append([]string{
				"migrate", "down", "--dir", "file://migrations", "--url", "sqlite://t.db", "--dry-run",
			}, test.args...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(stdout, qt.Contains, "Would have rolled back these migrations: [1]")
			c.Assert(stderr, qt.Matches, test.want)
		})
	}
}

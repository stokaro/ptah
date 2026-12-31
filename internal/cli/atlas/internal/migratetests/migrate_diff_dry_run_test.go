package migratetests_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// A preview of a directory that does not exist prints the plan of an empty
// history and leaves the working directory as it was, whether the flag or the
// project file names the directory.
func TestCompatMigrateDiffDryRun_CreatesNoDirectory(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		want string
	}{
		{name: "flag", args: []string{"--dir", "file://deep/er/m"}, want: "CREATE TABLE \"a\""},
		{name: "flag beside a missing name", args: []string{"--dir", "file://m"}, want: "CREATE TABLE \"a\""},
		{name: "another layout", args: []string{"--dir", "file://deep/m", "--dir-format", "goose"}, want: "CREATE TABLE \"a\""},
		{name: "project file", args: []string{"--env", "local"}, want: "CREATE TABLE \"a\""},
		{name: "JSON preview", args: []string{"--dir", "file://deep/m", "--format", "{{ json . }}"}, want: "CREATE TABLE \\\"a\\\""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.WriteFile("s.sql", []byte("CREATE TABLE a (id int);\n"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile("atlas.hcl", []byte(
				"env \"local\" {\n  migration {\n    dir = \"file://deep/er/m\"\n  }\n}\n"), 0o600), qt.IsNil)

			stdout, stderr, err := atlastest.RunCompat(append([]string{
				"migrate", "diff", "x", "--dry-run",
				"--dev-url", "sqlite://dev?mode=memory", "--to", "file://s.sql",
			}, test.args...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(stdout, qt.Contains, test.want)
			entries, err := os.ReadDir(".")
			c.Assert(err, qt.IsNil)
			c.Assert(entries, qt.HasLen, 2)
		})
	}
}

package migratetests_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// The directory URL a `migrate status --format` template reads. Every value
// was measured on the pinned community binary v1.4.0 with the same directories
// and flags.
func TestCompatMigrateStatusFormatEnvDir_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		want string
	}{
		{name: "default layout", args: []string{"--dir", "file://a"}, want: "file://a?format=atlas"},
		{name: "layout in the flag", args: []string{"--dir", "file://g", "--dir-format", "goose"}, want: "file://g?format=goose"},
		{name: "layout in the query", args: []string{"--dir", "file://g?format=goose"}, want: "file://g?format=goose"},
		{
			name: "the query wins over the flag",
			args: []string{"--dir", "file://g?format=goose", "--dir-format", "atlas"},
			want: "file://g?format=goose",
		},
		{name: "empty layout in the query", args: []string{"--dir", "file://a?format="}, want: "file://a?format="},
		{name: "empty layout in the flag", args: []string{"--dir", "file://a", "--dir-format", ""}, want: "file://a"},
		{name: "another key in the query", args: []string{"--dir", "file://a?zzz=1"}, want: "file://a?format=atlas&zzz=1"},
		{name: "layout in the project file", args: []string{"--env", "flag"}, want: "file://g?format=goose"},
		{name: "layout in the query of the project file", args: []string{"--env", "query"}, want: "file://g?format=goose"},
		{name: "default layout of the project file", args: []string{"--env", "plain"}, want: "file://a?format=atlas"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.Mkdir("a", 0o750), qt.IsNil)
			c.Assert(os.Mkdir("g", 0o750), qt.IsNil)
			atlastest.WriteHashedAtlasDir(c, "a", "1_a.sql", "CREATE TABLE t (id int);\n")
			c.Assert(os.WriteFile("g/1_a.sql", []byte(
				"-- +goose Up\nCREATE TABLE t (id int);\n-- +goose Down\nDROP TABLE t;\n"), 0o600), qt.IsNil)
			_, stderr, err := atlastest.RunCompat("migrate", "hash", "--dir", "file://g?format=goose")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(os.WriteFile("atlas.hcl", []byte(`
env "flag" {
  migration {
    dir    = "file://g"
    format = "goose"
  }
}
env "query" {
  migration {
    dir = "file://g?format=goose"
  }
}
env "plain" {
  migration {
    dir = "file://a"
  }
}
`), 0o600), qt.IsNil)

			stdout, stderr, err := atlastest.RunCompat(append([]string{
				"migrate", "status", "--url", "sqlite://t.db", "--format", "{{ .Env.Dir }}",
			}, test.args...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(stdout, qt.Equals, test.want)
		})
	}
}

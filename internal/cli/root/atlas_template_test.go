package root_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

func templateHistory(c *qt.C, sql string) {
	c.Helper()
	c.Assert(os.Mkdir("history", 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("history", "20240101000001_a.sql"), []byte(sql), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat("history", migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "prod" {
  migration {
    dir = "file://history"
  }
}
`), 0o600), qt.IsNil)
}

func TestAtlasTemplateReplayCommands(t *testing.T) {
	for _, test := range []struct {
		name, want string
		args       []string
	}{
		{"project", "prod_only", []string{"--env", "prod"}},
		{"explicit", "dev_only", []string{"--env", "prod", "--atlas-env", "dev"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(c.TempDir())
			templateHistory(c, `{{ if eq .Env "prod" }}
CREATE TABLE prod_only (id INTEGER PRIMARY KEY);
{{ else }}
CREATE TABLE dev_only (id INTEGER PRIMARY KEY);
{{ end }}
`)
			c.Assert(os.Mkdir("cases", 0o700), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join("cases", "test.yaml"), []byte(`cases:
  - name: template
    steps:
      - migrate_to: latest
      - assert:
          query: SELECT COUNT(*) FROM `+test.want+`
          scalar: "0"
`), 0o600), qt.IsNil)
			c.Assert(os.WriteFile("desired.sql", []byte("CREATE TABLE "+test.want+" (id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
			command := func(verb string, args ...string) string {
				c.Helper()
				flags := []string{"migrations", verb, "--migrations-dir", "history", "--dir-format", "atlas"}
				out, err := runNative(append(append(flags, test.args...), args...)...)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
				return out
			}
			c.Assert(command("test", "--dir", "cases"), qt.Contains, "1 passed")
			generate := []string{"migrations", "generate", "--replay", "--dev-url", "sqlite://replay.db", "--schema-file", "desired.sql", "--name", "delta",
				"--migrations-dir", "history", "--dir-format", "atlas"}
			_, err := runNative(append(generate, test.args...)...)
			c.Assert(err, qt.ErrorMatches, "cannot write Ptah migration files into an Atlas directory")
			matches, err := filepath.Glob(filepath.Join("history", "*delta*"))
			c.Assert(err, qt.IsNil)
			c.Assert(matches, qt.HasLen, 0)
			command("checkpoint", "--shadow-db", "sqlite://shadow.db", "--dialect", "sqlite", "--description", "snapshot")
			matches, err = filepath.Glob(filepath.Join("history", "*_snapshot.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(matches, qt.HasLen, 1)
			body, err := os.ReadFile(matches[0])
			c.Assert(err, qt.IsNil)
			c.Assert(string(body), qt.Contains, test.want)
		})
	}
}

func TestAtlasTemplateValidate(t *testing.T) {
	c := qt.New(t)
	t.Chdir(c.TempDir())
	templateHistory(c, `{{ if eq .Env "prod" }}
INSERT INTO prod_missing VALUES(1);
{{ else }}
SELECT 1;
{{ end }}
`)
	args := []string{"migrations", "validate", "--env", "prod", "--migrations-dir", "history", "--dir-format", "atlas", "--dev-url", "sqlite://validate.db"}
	out, err := runNative(args...)
	c.Assert(err, qt.IsNotNil)
	c.Assert(out, qt.Contains, "prod_missing")
	out, err = runNative(append(args, "--atlas-env", "dev")...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "SQL validated")
}

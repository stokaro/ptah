package migrations_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// unreachable names a registry on a port nothing listens on, so a command that
// fetches the directory fails with an error about the registry.
const unreachable = "oci://127.0.0.1:1/app/migrations:v1"

// A malformed setting is refused by what is wrong with it. Nothing is fetched
// and nothing is opened first.
func TestHistoryCommands_RefuseAMalformedSettingBeforeTheyFetch(t *testing.T) {
	commands := []struct {
		name string
		args []string
		// settings are the ones the command has beside the shared ones.
		settings []string
	}{
		{name: "up", args: []string{"up"}, settings: []string{"lock-timeout", "statement-timeout", "migration-lock-timeout"}},
		{name: "down", args: []string{"down", "--target", "0", "--confirm"}, settings: []string{"lock-timeout", "statement-timeout", "migration-lock-timeout"}},
		{name: "status", args: []string{"status"}},
		{name: "drift", args: []string{"drift", "--shadow-db", "sqlite://shadow.db"}, settings: []string{"migration-lock-timeout"}},
	}
	for _, command := range commands {
		for _, setting := range append([]string{"connect-timeout", "revision-format", "dir-format"}, command.settings...) {
			t.Run(command.name+"/"+setting, func(t *testing.T) {
				c := qt.New(t)
				c.Chdir(c.TempDir())
				args := append(slices.Clip(command.args),
					"--db-url", "postgres://app@127.0.0.1:1/app", "--migrations-dir", unreachable, "--"+setting, "bogus")

				code, _, stderr := runMigrations(c, args...)

				c.Assert(code, qt.Equals, 2)
				c.Assert(stderr, qt.Contains, "bogus")
				c.Assert(stderr, qt.Not(qt.Contains), "127.0.0.1:1")
			})
		}
	}
}

// A closed port is a failure of the target on every command that writes a
// document.
func TestHistoryCommands_NameAnUnreachableDatabase(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	for name, body := range map[string]string{"up": "CREATE TABLE a (id INTEGER);\n", "down": "DROP TABLE a;\n"} {
		c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_a."+name+".sql"), []byte(body), 0o600), qt.IsNil)
	}
	for name, args := range map[string][]string{
		"up":     {"up"},
		"down":   {"down", "--target", "0", "--confirm"},
		"status": {"status"},
		"drift":  {"drift", "--shadow-db", "sqlite://" + filepath.ToSlash(filepath.Join(dir, "shadow.db"))},
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			code, stdout, _ := runMigrations(c, append(args, "--db-url", "postgres://app@127.0.0.1:1/app?sslmode=disable", "--migrations-dir", dir, "--format=json")...)
			c.Assert(code, qt.Equals, 2)
			var document struct {
				Error struct {
					Kind string `json:"kind"`
				} `json:"error"`
			}
			c.Assert(json.Unmarshal([]byte(stdout), &document), qt.IsNil, qt.Commentf("%s", stdout))
			c.Assert(document.Error.Kind, qt.Equals, "database_unreachable")
		})
	}
}

// A command reads no project setting it has no flag for. log and tag open only
// the revision table, so a directory of another tool does not stop them.
func TestRevisionTableCommands_LeaveTheDirectoryOfAProjectAlone(t *testing.T) {
	for name, args := range map[string][]string{
		"log":       {"log"},
		"tag":       {"tag", "r1"},
		"tag, list": {"tag"},
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Chdir(c.TempDir())
			c.Assert(os.WriteFile("atlas.hcl", []byte(`env "e" {
  url = "sqlite://app.db"
  migration {
    dir    = "file://gm"
    format = "goose"
  }
}
`), 0o600), qt.IsNil)

			code, _, stderr := runMigrations(c, append(args, "--env", "e", "--revision-format", "ptah")...)

			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
		})
	}
}

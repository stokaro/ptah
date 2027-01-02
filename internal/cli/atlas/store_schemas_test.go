package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/ociregistrytest"
)

// storingProject is a directory with a hashed history, and an env that reads
// the history from the registry, checks for drift before an apply and names no
// dev database.
func storingProject(c *qt.C) (target string) {
	c.Helper()
	registry := ociregistrytest.Start(c, "app/migrations")
	c.Setenv("PTAH_ATLAS_REGISTRY", registry.Host()+"/app")
	c.Setenv("PTAH_ATLAS_REGISTRY_PLAIN_HTTP", "1")
	c.Setenv("PTAH_ATLAS_MIGRATE_DRIFT", "1")
	c.Chdir(c.TempDir())
	c.Assert(os.Mkdir("migrations", 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("migrations", "20260101000000_users.sql"), []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("migrations", "20260102000000_posts.sql"), []byte("CREATE TABLE posts (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "p" {
  url = "sqlite://target.db"
  migration {
    dir = "atlas://migrations"
  }
  check "migrate_apply" {
    drift {}
  }
}
`), 0o600), qt.IsNil)
	_, stderr, code := runCompat(c, "migrate", "hash")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	return "sqlite://target.db"
}

func TestMigratePushStoresSchemas_HappyPath(t *testing.T) {
	c := qt.New(t)
	target := storingProject(c)
	c.Setenv("PTAH_ATLAS_STORE_SCHEMAS", "1")
	_, stderr, code := runCompat(c, "migrate", "push", "migrations", "--dev-url", "sqlite://dev.db")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))

	// The first apply has no history to check, and the second compares the
	// first migration with its stored schema.
	_, stderr, code = runCompat(c, "migrate", "apply", "1", "--env", "p")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	_, stderr, code = runCompat(c, "migrate", "apply", "--env", "p")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stderr, qt.Contains, "Drift check: the database matches the schema its 1 applied migration produces\n"+
		"Expected schema: stored with the migration directory\n")

	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), "DROP TABLE posts")
	c.Assert(err, qt.IsNil)
	dbschema.CloseAndWarn(conn)
	stdout, _, code := runCompat(c, "migrate", "drift", "--env", "p")
	c.Assert(code, qt.Equals, 1)
	c.Assert(stdout, qt.Contains, "Expected schema: stored with the migration directory\n")
	c.Assert(stdout, qt.Contains, "missing table posts")
}

func TestMigratePushStoresSchemas_FailurePath(t *testing.T) {
	c := qt.New(t)
	storingProject(c)
	_, stderr, code := runCompat(c, "migrate", "push", "migrations")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))

	tests := []struct {
		name, store string
		args        []string
		code        int
		want        string
	}{
		{name: "no dev database", store: "1", args: []string{"migrate", "push", "migrations"}, code: 1, want: "(?s).*PTAH_ATLAS_STORE_SCHEMAS needs a dev database: .*"},
		{name: "a malformed value", store: "yes please", args: []string{"migrate", "push", "migrations"}, code: 1, want: "(?s).*PTAH_ATLAS_STORE_SCHEMAS.*"},
		{name: "the directory has no schemas", store: "0", args: []string{"migrate", "apply", "--env", "p"}, code: 1, want: "(?s).* needs the env's dev database: .*; the migration directory has no stored schemas.*"},
		{name: "the report asks for --dev-url", store: "0", args: []string{"migrate", "drift", "--env", "p"}, code: 2, want: "(?s).*--dev-url is required: .*; the migration directory has no stored schemas.*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv("PTAH_ATLAS_STORE_SCHEMAS", test.store)
			_, stderr, code := runCompat(c, test.args...)
			c.Assert(code, qt.Equals, test.code)
			c.Assert(stderr, qt.Matches, test.want)
		})
	}
}

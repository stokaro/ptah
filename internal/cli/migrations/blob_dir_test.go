package migrations_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/blobtest"
	"ptah.run/internal/cli/root"
)

// The native commands read the same project file, so they read the same bucket.
func TestNativeMigrationsReadABlobDir_HappyPath(t *testing.T) {
	c := qt.New(t)
	server := blobtest.Start(c, blobtest.S3, map[string]string{
		"app/20260101000000_users.sql": "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
	})
	dir := c.TempDir()
	config := filepath.Join(dir, "atlas.hcl")
	c.Assert(os.WriteFile(config, []byte(`data "blob_dir" "m" {
  url = "`+server.Reference("app")+`"
}
env "p" {
  url = "sqlite://`+filepath.ToSlash(filepath.Join(dir, "a.db"))+`"
  migration { dir = data.blob_dir.m.url }
}
`), 0o600), qt.IsNil)
	cmd := root.NewRootCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)

	code := root.RunContext(c.Context(), cmd, "migrations", "up", "--config", config, "--env", "p")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s%s", stdout.String(), stderr.String()))
	c.Assert(stdout.String(), qt.Contains, "Database is now at version: 20260101000000")
	c.Assert(server.Read(), qt.DeepEquals, []string{"app/20260101000000_users.sql"})
}

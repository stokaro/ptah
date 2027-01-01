package migrations_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/ecrtest"
)

// The native verbs take an ecr:// reference where they take an oci:// one: the
// push, the read, the apply, the report that the apply attaches and the
// listing of it.
func TestNativeVerbsReadAnECRReference_HappyPath(t *testing.T) {
	c := qt.New(t)
	server := ecrtest.Start(c, "acme/app")
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_users.up.sql"), []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_users.down.sql"), []byte("DROP TABLE users;\n"), 0o600), qt.IsNil)
	reference := "ecr://" + ecrtest.Host + "/acme/app:v1"
	database := "sqlite://" + filepath.Join(c.TempDir(), "target.db")
	run := func(args ...string) string {
		c.Helper()
		cmd := root.NewRootCommand()
		var stdout, stderr bytes.Buffer
		cmd.SetOut(&stdout)
		cmd.SetErr(&stderr)
		code := root.RunContext(c.Context(), cmd, args...)
		c.Assert(code, qt.Equals, 0, qt.Commentf("%v\n%s%s", args, stdout.String(), stderr.String()))
		return stdout.String()
	}

	run("migrations", "hash", "--migrations-dir", dir)
	run("migrations", "push", reference, "--migrations-dir", dir)
	run("migrations", "validate", "--migrations-dir", reference)
	run("migrations", "up", "--db-url", database, "--migrations-dir", reference, "--deployment-label", "prod")
	listed := run("oci", "referrers", reference, "--type", "deployment")
	resolved := run("oci", "resolve", reference)

	digest, written := server.Registry().Written("v1")
	c.Assert(written, qt.IsTrue)
	c.Assert(listed, qt.Contains, "\tprod\n")
	c.Assert(resolved, qt.Contains, digest.String())
}

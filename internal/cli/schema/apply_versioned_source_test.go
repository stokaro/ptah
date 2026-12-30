package schema_test

import (
	"os"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
)

func TestNativeVersionedSchemaSource(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	writeSchemaSQLFile(c, "migrations", "001_first.sql", "CREATE TABLE first_state(id INTEGER PRIMARY KEY);")
	writeSchemaSQLFile(c, "migrations", "002_second.sql", "CREATE TABLE second_state(id INTEGER PRIMARY KEY);")
	hash := atlas.NewCompatCommand("atlas")
	hash.SetArgs([]string{"migrate", "hash", "--dir", "file://migrations"})
	c.Assert(hash.Execute(), qt.IsNil)
	out, err := runSchema("", "apply", "--db-url", "sqlite://target.db", "--dev-url", "sqlite://dev.db", "--to", "file://migrations?version=001", "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "first_state")
	c.Assert(strings.Contains(out, "second_state"), qt.IsFalse)
}

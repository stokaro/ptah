//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

func TestMigrateDiffSelectedPostgresSchemaKeepsOnlyItsObjects(t *testing.T) {
	for _, row := range []struct {
		schema, ddl, absent string
	}{
		{"public", "CREATE SCHEMA other; CREATE SEQUENCE other.seq_other; CREATE TABLE t(id int PRIMARY KEY);", "seq_other"},
		{"other", "CREATE SCHEMA other; CREATE TABLE t(id int PRIMARY KEY, owner text); CREATE TABLE other.t(id int PRIMARY KEY, owner text); CREATE INDEX t_owner ON t(owner);", "t_owner"},
	} {
		t.Run(row.schema, func(t *testing.T) {
			c := qt.New(t)
			dev := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
			dir := c.TempDir()
			desired := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(desired, []byte(row.ddl), 0o600), qt.IsNil)
			args := []string{"--dir", "file://" + filepath.ToSlash(dir), "--to", "file://" + filepath.ToSlash(desired), "--dev-url", dev, "--schema", row.schema}
			out, err := runCompat(c, append([]string{"migrate", "diff", "initial"}, args...)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			written, err := filepath.Glob(filepath.Join(dir, "*_initial.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(written, qt.HasLen, 1)
			migration, err := os.ReadFile(written[0])
			c.Assert(err, qt.IsNil)
			c.Assert(string(migration), qt.Contains, `CREATE TABLE "`+row.schema+`"."t"`)
			c.Assert(string(migration), qt.Not(qt.Contains), row.absent)
			out, err = runCompat(c, append([]string{"migrate", "diff", "again"}, args...)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "The migration directory is synced")
		})
	}
}

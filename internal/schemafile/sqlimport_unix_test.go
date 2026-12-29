//go:build unix

package schemafile_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
)

func TestLoadPath_RejectsImportThroughOutsideLink(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writeImportTree(c, dir, "elsewhere/a.sql", "CREATE TABLE a (id int);")
	entry := writeImportTree(c, dir, "project/start.sql", "-- atlas:import dir/a.sql\n")
	c.Assert(os.Symlink("../elsewhere", filepath.Join(dir, "project", "dir")), qt.IsNil)
	_, err := schemafile.LoadPath(t.Context(), entry, schemafile.Options{SQL: builtintest.Runtime().SQL()})
	c.Assert(err, qt.ErrorIs, schemafile.ErrSQLImportEscapes)
}

func TestLoadPath_AllowsImportThroughInsideLink(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writeImportTree(c, dir, "a.sql", "CREATE TABLE a (id int);")
	entry := writeImportTree(c, dir, "start.sql", "-- atlas:import alias.sql\n")
	c.Assert(os.Symlink("a.sql", filepath.Join(dir, "alias.sql")), qt.IsNil)
	db, err := schemafile.LoadPath(t.Context(), entry, schemafile.Options{SQL: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	c.Assert(tableNames(db), qt.DeepEquals, []string{"a"})
}

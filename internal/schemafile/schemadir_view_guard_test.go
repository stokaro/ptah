package schemafile_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
)

// A CREATE VIEW IF NOT EXISTS in a later file of a schema directory, of a view
// an earlier file created, is skipped and is no redeclaration. Measured on
// sqlite3 3.54, the two files run one after the other leave the first view.
func TestLoadPath_GuardedViewInALaterFile_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := writeSchemaDir(c, map[string]string{
		"1_a.sql": "CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE VIEW v AS SELECT id FROM users;\n",
		"2_b.sql": "CREATE VIEW IF NOT EXISTS v AS SELECT 1 AS id;\n",
	})

	db, err := schemafile.LoadPath(t.Context(), dir, schemafile.Options{SQL: builtintest.Runtime().SQL(), Dialect: "sqlite"})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Views, qt.HasLen, 1)
	c.Assert(db.Views[0].Body, qt.Equals, "SELECT id FROM users")
}

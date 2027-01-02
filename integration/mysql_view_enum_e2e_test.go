//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestIntrospectWritesOneEnumForAColumnAViewSelects_HappyPathE2E generates
// models from a database whose view selects an ENUM column. The catalog lists
// the column of the view with the same type, and only the table's column is an
// enum: a type for the view's is one no model uses.
func TestIntrospectWritesOneEnumForAColumnAViewSelects_HappyPathE2E(t *testing.T) {
	for _, engine := range bothMySQLEngines {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine)
			_, target := scratch.builtFrom(c, `CREATE TABLE en (id int PRIMARY KEY, st enum('a','b'));
CREATE VIEW ev AS SELECT id, st FROM en;`)
			out := filepath.Join(c.TempDir(), "models")

			runPtahNative(c, "introspect", "--db-url", target, "--output", out)

			enums, err := os.ReadFile(filepath.Join(out, "enums.go"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(enums), qt.Contains, `//ptah:schema:enum name="en_st" values="a,b"`)
			c.Assert(strings.Count(string(enums), "//ptah:schema:enum"), qt.Equals, 1, qt.Commentf("%s", enums))
		})
	}
}

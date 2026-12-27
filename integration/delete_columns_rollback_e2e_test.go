//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestMigrationsDownRestoresADeleteColumnListE2E removes a composite foreign
// key whose ON DELETE SET NULL is limited to one column, alone and with its
// table, and rolls back. The server holds the definition it held before, and
// deleting the parent row clears that column alone.
func TestMigrationsDownRestoresADeleteColumnListE2E(t *testing.T) {
	const (
		parents  = "CREATE TABLE parents (tenant integer, id integer, PRIMARY KEY (tenant, id));\n"
		children = "CREATE TABLE children (id integer PRIMARY KEY, tenant integer, parent_id integer);\n"
		key      = "ALTER TABLE children ADD CONSTRAINT children_parent_fk FOREIGN KEY (tenant, parent_id) REFERENCES parents (tenant, id) ON DELETE SET NULL (parent_id);\n"
	)
	for _, test := range []struct{ name, schema string }{
		{name: "the key alone", schema: parents + children},
		{name: "the key with its table", schema: parents},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := newHeldStateTarget(c, parents+children+key)
			definition := func() []string {
				return queryStrings(c, target.db, "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'children_parent_fk'")
			}
			before := definition()

			down := target.upAndDown(c, test.schema)

			c.Assert(definition(), qt.DeepEquals, before, qt.Commentf("%s", down))
			_, err := target.db.ExecContext(c.Context(), "INSERT INTO parents VALUES (7, 1); INSERT INTO children VALUES (1, 7, 1); DELETE FROM parents;")
			c.Assert(err, qt.IsNil)
			c.Assert(queryStrings(c, target.db, "SELECT children::text FROM children"), qt.DeepEquals, []string{"(1,7,)"})
		})
	}
}

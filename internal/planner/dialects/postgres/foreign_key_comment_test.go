package postgres_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
)

// The comment of a foreign key is a COMMENT ON CONSTRAINT, which needs the name
// of the key, so the plan writes the name also where the server chose it.
func TestPlan_CommentOfAForeignKeyTheServerNamed(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{ConstraintsAdded: difftypes.ConstraintAdditions{{
		Name: "orders_user_id_fkey", GeneratedName: true, TableName: "orders", Type: "FOREIGN KEY", Columns: []string{"user_id"},
		ForeignTable: "users", ForeignColumn: "id", Comment: "the buyer",
	}}}

	statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), builtintest.Runtime(), diff, "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{
		`ALTER TABLE "orders" ADD CONSTRAINT "orders_user_id_fkey" FOREIGN KEY ("user_id") REFERENCES "users"("id")`,
		`COMMENT ON CONSTRAINT "orders_user_id_fkey" ON "orders" IS 'the buyer'`,
	})
}

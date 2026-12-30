package planner_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

func TestPostgresLockSafeNotNull(t *testing.T) {
	runtime := must.Must(builtin.New())
	for _, test := range []struct {
		name, check                      string
		policy, invalid, removed, staged bool
	}{
		{name: "online", staged: true},
		{name: "Atlas policy", policy: true, staged: true},
		{name: "validated check", check: "CHECK ((qty IS NOT NULL))"},
		{name: "quoted", check: `("qty" IS NOT NULL)`},
		{name: "different column", check: `("Qty" IS NOT NULL)`, staged: true},
		{name: "not valid", check: "qty IS NOT NULL", invalid: true, staged: true},
		{name: "check leaving", check: "qty IS NOT NULL", removed: true, staged: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := oneModifiedColumn(schemamodel.Field{Name: "qty", Type: "INTEGER", StructName: "Flag"}, map[string]string{"nullable": "true -> false"})
			if test.check != "" {
				diff.TablesModified[0].Current.Constraints = []catalog.Constraint{{Name: "proof", Type: "CHECK", CheckClause: &test.check, NotValid: test.invalid}}
			}
			if test.removed {
				diff.TablesModified[0].ConstraintsRemoved = []string{"proof"}
			}
			sqlText, err := planner.GenerateSchemaDiffSQLWithOptions(t.Context(), runtime, diff, "postgres", planext.Options{Capabilities: capability.Postgres18(), OnlineAlter: !test.policy, NotNullLockSafe: test.policy, Statements: planext.StatementStyleExact})
			c.Assert(err, qt.IsNil)
			c.Assert(sqlText, qt.Contains, `ALTER COLUMN "qty" SET NOT NULL`)
			c.Assert(strings.Contains(sqlText, "VALIDATE CONSTRAINT"), qt.Equals, test.staged, qt.Commentf("%s", sqlText))
			if test.staged {
				c.Assert(sqlText, qt.Matches, `(?s).*ADD CONSTRAINT "ptah_not_null_[0-9a-f]+" CHECK \("qty" IS NOT NULL\) NOT VALID;.*VALIDATE CONSTRAINT .*;.*SET NOT NULL;.*DROP CONSTRAINT "ptah_not_null_[0-9a-f]+";.*`)
			}
		})
	}
}

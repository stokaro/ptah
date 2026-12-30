package planner_test

import (
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

func TestPostgresLockSafeNotNull(t *testing.T) {
	runtime := must.Must(builtin.New())
	proof := func(clause string) []catalog.Constraint {
		return []catalog.Constraint{{Name: "proof", Type: "CHECK", CheckClause: &clause}}
	}
	unvalidated := proof("qty IS NOT NULL")
	unvalidated[0].NotValid = true
	for _, test := range []struct {
		name           string
		checks         []catalog.Constraint
		removed        difftypes.ConstraintRemovals
		policy, staged bool
	}{
		{name: "online", staged: true},
		{name: "Atlas policy", policy: true, staged: true},
		{name: "validated check", checks: proof("CHECK ((qty IS NOT NULL))")},
		{name: "quoted", checks: proof(`("qty" IS NOT NULL)`)},
		{name: "different column", checks: proof(`("Qty" IS NOT NULL)`), staged: true},
		{name: "not valid", checks: unvalidated, staged: true},
		{name: "check leaving", checks: proof("qty IS NOT NULL"), removed: difftypes.ConstraintRemovals{{Name: "proof", TableName: "flags", Type: "CHECK"}}, staged: true},
		{name: "namesake on another table", checks: proof("qty IS NOT NULL"), removed: difftypes.ConstraintRemovals{{Name: "proof", TableName: "other", Type: "CHECK"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := oneModifiedColumn(schemamodel.Field{Name: "qty", Type: "INTEGER", StructName: "Flag"}, map[string]string{"nullable": "true -> false"})
			diff.TablesModified[0].Current.Constraints = test.checks
			diff.ConstraintsRemoved = test.removed
			sqlText, err := planner.GenerateSchemaDiffSQLWithOptions(t.Context(), runtime, diff, "postgres", planext.Options{Capabilities: capability.Postgres18(), OnlineAlter: !test.policy, NotNullLockSafe: test.policy, Statements: planext.StatementStyleExact})
			c.Assert(err, qt.IsNil)
			c.Assert(sqlText, qt.Contains, `ALTER COLUMN "qty" SET NOT NULL`)
			c.Assert(strings.Contains(sqlText, "VALIDATE CONSTRAINT"), qt.Equals, test.staged, qt.Commentf("%s", sqlText))
			staged := regexp.MustCompile(`(?s).*ADD CONSTRAINT "ptah_not_null_[0-9a-f]+" CHECK \("qty" IS NOT NULL\) NOT VALID;.*VALIDATE CONSTRAINT .*;.*SET NOT NULL;.*DROP CONSTRAINT "ptah_not_null_[0-9a-f]+";.*`)
			c.Assert(staged.MatchString(sqlText), qt.Equals, test.staged)
		})
	}
}

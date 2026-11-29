package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/engine/builtin"
	oracleplanner "ptah.run/internal/planner/dialects/oracle"
)

// TestPlanner_OracleValidatesAGeneratedConstraintByDefinition plans the
// validation of a CHECK and a foreign key whose names the server chose. Each
// statement finds its constraint by its condition or its columns, so the plan
// names neither SYS_C name, which another account does not hold. A
// constraint a declaration named is validated by that name.
func TestPlanner_OracleValidatesAGeneratedConstraintByDefinition(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{ConstraintsValidated: []difftypes.ConstraintValidation{
		{TableName: "T1", Name: "SYS_C008933", Type: "CHECK", GeneratedName: true, CheckExpression: "v > 0"},
		{TableName: "T1", Name: "SYS_C008934", Type: "FOREIGN KEY", GeneratedName: true, Columns: []string{"X"}},
		{TableName: "T1", Name: "CK_T1"},
	}}

	nodes, err := oracleplanner.New().GenerateMigrationAST(t.Context(), must.Must(builtin.New()), diff)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("oracle", nodes...)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Not(qt.Matches), `(?s).*SYS_C[0-9].*`)
	c.Assert(sql, qt.Matches, `(?s).*AND REGEXP_REPLACE\(c\.search_condition_vc, '\^\\s\+\|\\s\+\$'\) = 'v > 0'.*`+
		`ENABLE VALIDATE CONSTRAINT "' \|\| generated_name.*`)
	c.Assert(sql, qt.Matches, `(?s).*WITHIN GROUP \(ORDER BY cc\.position\).* = '"X"'\n    AND \(c\.status = 'DISABLED' OR c\.validated = 'NOT VALIDATED'\);.*ENABLE VALIDATE CONSTRAINT "' \|\| generated_name.*`)
	c.Assert(sql, qt.Matches, `(?s).*ALTER TABLE T1 ENABLE VALIDATE CONSTRAINT CK_T1;.*`)
}

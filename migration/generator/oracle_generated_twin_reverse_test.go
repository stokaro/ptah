package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
)

// twinReversalDiff removes the server-named CHECK of table T1 that
// generatedNameCatalog holds, and adds back a server-named CHECK with the
// condition condition that its declaration asks to add without validating
// the rows, as a rollback adds a CHECK an up migration dropped.
func twinReversalDiff(condition string) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		ConstraintsRemoved: difftypes.ConstraintRemovals{
			{Name: "SYS_C008872", TableName: "T1", Type: "CHECK", GeneratedName: true, CheckExpression: "v > 0"},
		},
		ConstraintsAdded: difftypes.ConstraintAdditions{{
			Name: "SYS_C009001", TableName: "T1", Type: "CHECK", GeneratedName: true,
			CheckExpression: condition, NotValid: true,
		}},
	}
}

// A reversal that adds back a server-named CHECK and removes another of the
// same condition holds both where the removal runs. The removal finds its
// constraint by the state the addition left it in, enabled and not validated,
// rather than by the condition alone, which finds both and raises ORA-20001
// "more than one".
func TestPlanBidirectionalSchemaDiff_OracleRemovesATwinByItsState(t *testing.T) {
	c := qt.New(t)

	sql := planOracleRollback(c, platform.Oracle, twinReversalDiff("v > 0"), generatedNameCatalog())

	c.Assert(sql, qt.Contains, "ALTER TABLE T1 ADD CHECK (v > 0);", qt.Commentf("rollback:\n%s", sql))
	c.Assert(sql, qt.Contains, "= 'v > 0'\n    AND c.deferrable = 'NOT DEFERRABLE'\n"+
		"    AND c.status = 'ENABLED' AND c.validated = 'NOT VALIDATED';", qt.Commentf("rollback:\n%s", sql))
}

// The control: the added CHECK has another condition than the restored one,
// so no twin of it is held and its removal finds it in any state.
func TestPlanBidirectionalSchemaDiff_OracleRemovesALoneConstraintInAnyState(t *testing.T) {
	c := qt.New(t)

	sql := planOracleRollback(c, platform.Oracle, twinReversalDiff("v > 1"), generatedNameCatalog())

	c.Assert(sql, qt.Contains, "= 'v > 1'\n    AND c.deferrable = 'NOT DEFERRABLE';", qt.Commentf("rollback:\n%s", sql))
	c.Assert(sql, qt.Not(qt.Contains), "c.status", qt.Commentf("rollback:\n%s", sql))
}

package planner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

// disabledCheckAddition adds the CHECK ck_n to the table t the database holds
// and disables it, as the comparison records a CHECK the declaration holds
// disabled and the rollback one the database held disabled.
func disabledCheckAddition() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		ConstraintsAdded:    difftypes.ConstraintAdditions{{Name: "ck_n", TableName: "t", Type: "CHECK", CheckExpression: "n > 1"}},
		ConstraintsDisabled: []difftypes.ConstraintValidation{{TableName: "t", Name: "ck_n"}},
	}
}

// TestDisabledConstraintAddition_HappyPath writes the ADD of a CHECK the plan
// disables as WITH NOCHECK ADD on SQL Server, which checks no row the table
// holds, followed by NOCHECK CONSTRAINT: measured on SQL Server 2025, WITH
// NOCHECK ADD alone leaves the CHECK enabled and untrusted, and a plain ADD
// fails with error 547 on a row the CHECK refuses (stokaro/ptah#7370).
func TestDisabledConstraintAddition_HappyPath(t *testing.T) {
	c := qt.New(t)

	statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), must.Must(builtin.New()), disabledCheckAddition(), platform.SQLServer)

	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{
		"ALTER TABLE [t] WITH NOCHECK ADD CONSTRAINT [ck_n] CHECK (n > 1)",
		"ALTER TABLE [t] NOCHECK CONSTRAINT [ck_n]",
	})
}

// TestDisabledConstraintAddition_FailurePath refuses the same addition on
// every built-in planner of a target without capability disabled_constraints,
// rather than add the CHECK enforced.
func TestDisabledConstraintAddition_FailurePath(t *testing.T) {
	for _, dialect := range []string{
		platform.Postgres, platform.CockroachDB, platform.YugabyteDB, platform.MySQL, platform.MariaDB,
		platform.Oracle, platform.SQLite, platform.ClickHouse,
	} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), must.Must(builtin.New()), disabledCheckAddition(), dialect)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*the diff disables constraint "ck_n" of table "t", which requires target capability disabled_constraints.*`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

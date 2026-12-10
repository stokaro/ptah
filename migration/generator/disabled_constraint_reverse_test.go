package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// checkedTable declares `t (id, n)` with the CHECK t_n_positive over
// condition, disabled where disabled is set.
func checkedTable(condition string, disabled bool) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "n", Type: "int", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{{
			StructName: "T", Table: "t", Name: "t_n_positive", Type: "CHECK", CheckExpression: condition,
			Disabled: disabled,
		}},
	}
}

// heldTable is `t (id, n)` as a catalog reads it, with the CHECKs given.
func heldTable(checks ...catalog.Constraint) *catalog.Database {
	for i := range checks {
		checks[i].Name, checks[i].TableName, checks[i].Type = "t_n_positive", "t", "CHECK"
	}
	return &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "n", DataType: "int", IsNullable: "YES"},
		}}},
		Constraints: checks,
	}
}

// planBothWays compares desired with current on dialect and plans the change
// and its rollback.
func planBothWays(c *qt.C, dialect string, desired *schemamodel.Database, current *catalog.Database) *generator.BidirectionalSchemaPlan {
	c.Helper()
	runtime := must.Must(builtin.New())
	caps := capability.ForDialect(dialect)
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
		catalog.ServerInfo{Dialect: dialect, Capabilities: caps}, nil, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: dialect, Capabilities: caps,
	})
	c.Assert(err, qt.IsNil)
	return plan
}

// TestReverseOfADisabledConstraint validates in the rollback only a CHECK the
// change disabled and the database keeps. A CHECK the change creates disabled,
// with its table, alone or in place of one of its name, is dropped by the
// rollback, and the SQL Server planner validates before it drops: validated
// there, the rollback fails with error 547 on any row the CHECK refuses and
// never reaches the drop (stokaro/ptah#7359).
func TestReverseOfADisabledConstraint(t *testing.T) {
	enabled := catalog.Constraint{CheckClause: new("n > 0")}
	tests := []struct {
		name      string
		current   *catalog.Database
		condition string
		validated []difftypes.ConstraintValidation
	}{
		{name: "created with its table", current: &catalog.Database{}, condition: "n > 0"},
		{name: "added to a held table", current: heldTable(), condition: "n > 0"},
		{name: "in place of one of its name", current: heldTable(catalog.Constraint{CheckClause: new("n > 1")}), condition: "n > 0"},
		{
			name: "held enabled", current: heldTable(enabled), condition: "n > 0",
			validated: []difftypes.ConstraintValidation{{TableName: "t", Name: "t_n_positive"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, platform.SQLServer, checkedTable(test.condition, true), test.current)

			c.Assert(plan.Forward.Diff.ConstraintsDisabled, qt.HasLen, 1)
			c.Assert(plan.Reverse.Diff.ConstraintsValidated, qt.DeepEquals, test.validated)
		})
	}
}

// TestReverseOfAnEnabledConstraint disables again in the rollback a CHECK the
// change enabled where the database held it disabled. A CHECK held only
// unvalidated, as PostgreSQL holds NOT VALID, has no reverse statement, and
// Oracle, which reads a disabled CHECK and enables it, plans no disable, so
// its rollback leaves the CHECK enabled.
func TestReverseOfAnEnabledConstraint(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		held     catalog.Constraint
		disabled []difftypes.ConstraintValidation
	}{
		{
			name: "SQL Server, held disabled", dialect: platform.SQLServer,
			held:     catalog.Constraint{CheckClause: new("n > 0"), Disabled: true, NotValid: true},
			disabled: []difftypes.ConstraintValidation{{TableName: "t", Name: "t_n_positive"}},
		},
		{
			name: "SQL Server, held untrusted", dialect: platform.SQLServer,
			held: catalog.Constraint{CheckClause: new("n > 0"), NotValid: true},
		},
		{
			name: "PostgreSQL, held NOT VALID", dialect: platform.Postgres,
			held: catalog.Constraint{CheckClause: new("n > 0"), NotValid: true},
		},
		{
			name: "Oracle, held disabled", dialect: platform.Oracle,
			held: catalog.Constraint{CheckClause: new("n > 0"), Disabled: true, NotValid: true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, test.dialect, checkedTable("n > 0", false), heldTable(test.held))

			c.Assert(plan.Forward.Diff.ConstraintsValidated, qt.HasLen, 1)
			c.Assert(plan.Reverse.Diff.ConstraintsDisabled, qt.DeepEquals, test.disabled)
			c.Assert(plan.Reverse.Diff.ConstraintsValidated, qt.HasLen, 0)
		})
	}
}

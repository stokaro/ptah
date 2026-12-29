package planner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/synonym"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
)

// TestGenerateSchemaDiffSQLStatements_PlansSynonymChanges drives a synonym
// change through both hosts that have the owner. On Oracle the host plans
// feature changes for the synonym owner alone, and the retargeted synonym is
// compiled if Oracle holds it INVALID; on SQL Server the alias's
// schema is created first, as it is for a table, because CREATE SYNONYM in a
// schema that does not exist answers Msg 2760.
// oracleSynonymCompile is the block an Oracle plan writes after the routines
// for a synonym it creates or retargets: it compiles the synonym only where the
// catalog holds it INVALID. owner is the SQL that names the synonym's schema.
func oracleSynonymCompile(owner, name, alias string) string {
	return "BEGIN\n  FOR invalid IN (SELECT NULL FROM all_objects WHERE owner = " + owner + " AND object_name = '" + name +
		"' AND object_type = 'SYNONYM' AND status = 'INVALID') LOOP\n    EXECUTE IMMEDIATE 'ALTER SYNONYM " + alias +
		" COMPILE';\n  END LOOP;\nEND;"
}

func TestGenerateSchemaDiffSQLStatements_PlansSynonymChanges(t *testing.T) {
	retarget := &synonym.Change{
		Before: &synonym.ObservedSynonym{Synonym: synonym.Synonym{Schema: "app", Name: "orders", Target: "sales.orders"}},
		After:  &synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: "app", Name: "orders", Target: "sales.orders_v2"}},
	}
	created := &synonym.Change{After: retarget.After}
	tests := []struct {
		name    string
		dialect string
		change  *synonym.Change
		want    []string
	}{
		{name: "an Oracle retarget", dialect: platform.Oracle, change: retarget,
			want: []string{"DROP SYNONYM IF EXISTS app.orders", "CREATE SYNONYM app.orders FOR sales.orders_v2",
				oracleSynonymCompile("'APP'", "ORDERS", "app.orders")}},
		{name: "a SQL Server synonym in its own schema", dialect: platform.SQLServer, change: created,
			want: []string{"IF SCHEMA_ID(N'app') IS NULL\n    EXEC(N'CREATE SCHEMA [app]')", "CREATE SYNONYM [app].[orders] FOR [sales].[orders_v2]"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{FeatureChanges: []schemaext.ChangeRecord{{Subject: retarget.After.Ref(), Value: test.change}}}

			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), builtintest.Runtime(), diff, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, test.want)
		})
	}
}

// TestGenerateSchemaDiffSQLStatements_OrdersASynonymAgainstARoutine plans a
// synonym the plan creates beside a function whose signature names it, and a
// synonym the plan drops beside a function it drops. On Oracle the synonym is
// created first and dropped last: Oracle compiles a routine whose signature
// names a missing synonym INVALID and reports no error. The compile after the
// routine leaves the synonym alone where the routine has validated it.
func TestGenerateSchemaDiffSQLStatements_OrdersASynonymAgainstARoutine(t *testing.T) {
	nums := synonym.Synonym{Name: "nums", Target: "sys.odcinumberlist"}
	function := difftypes.FunctionChanges{{Function: schemamodel.Function{
		Name: "first_of", Parameters: "p IN nums", Returns: "NUMBER", Language: "plsql", Body: "BEGIN RETURN p(1); END;",
	}}}
	tests := []struct {
		name    string
		dialect string
		diff    *difftypes.SchemaDiff
		want    []string
	}{
		{
			name: "an Oracle creation", dialect: platform.Oracle,
			diff: &difftypes.SchemaDiff{FunctionsAdded: function, FeatureChanges: []schemaext.ChangeRecord{
				{Subject: (&synonym.DesiredSynonym{Synonym: nums}).Ref(), Value: &synonym.Change{After: &synonym.DesiredSynonym{Synonym: nums}}},
			}},
			want: []string{
				"CREATE SYNONYM nums FOR sys.odcinumberlist",
				"CREATE OR REPLACE FUNCTION first_of(p IN nums) RETURN NUMBER IS\nBEGIN RETURN p(1); END;",
				oracleSynonymCompile("SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')", "NUMS", "nums"),
			},
		},
		{
			name: "an Oracle removal", dialect: platform.Oracle,
			diff: &difftypes.SchemaDiff{FunctionsRemoved: function, FeatureChanges: []schemaext.ChangeRecord{
				{Subject: (&synonym.ObservedSynonym{Synonym: nums}).Ref(), Value: &synonym.Change{Before: &synonym.ObservedSynonym{Synonym: nums}}},
			}},
			want: []string{"-- WARNING: Ensure no other objects depend on this function\nDROP FUNCTION IF EXISTS first_of", "DROP SYNONYM IF EXISTS nums"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), builtintest.Runtime(), test.diff, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, test.want)
		})
	}
}

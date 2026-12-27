package postgres_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/planner/dialects/postgres"
)

func removeStoredGeneration() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
		TableName: "t",
		ColumnsModified: []difftypes.ColumnDiff{{
			ColumnName: "g", PreviousGeneratedKind: "STORED",
			Desired: schemamodel.Field{StructName: "T", Name: "g", Type: "INTEGER"},
			Changes: map[string]string{"generated": "STORED n + 1 -> ordinary"},
		}},
	}}}
}

func TestPlanner_DropsStoredExpressionOnPostgres13(t *testing.T) {
	c := qt.New(t)
	caps := capability.Postgres13()
	nodes, err := postgres.NewWithCapabilities(caps).GenerateMigrationAST(c.Context(), builtintest.Runtime(), removeStoredGeneration())
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQLWithCapabilities(platform.Postgres, caps, nodes...)
	c.Assert(err, qt.IsNil)
	c.Check(sql, qt.Contains, `ALTER TABLE "t" ALTER COLUMN "g" DROP EXPRESSION;`)
}

func TestPlanner_RefusesToDropStoredExpressionOnPostgres12(t *testing.T) {
	c := qt.New(t)
	nodes, err := postgres.NewWithCapabilities(capability.Postgres12()).GenerateMigrationAST(c.Context(), builtintest.Runtime(), removeStoredGeneration())
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Check(err.Error(), qt.Contains, "generated column t.g is STORED")
	c.Check(nodes, qt.IsNil)
}

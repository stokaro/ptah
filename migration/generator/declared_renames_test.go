package generator_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
)

func TestPlanBidirectionalSchemaDiff_DeclaredRenames(t *testing.T) {
	c := qt.New(t)
	field := schemamodel.Field{StructName: "Customer", Name: "email", Type: "varchar(40)", Nullable: true}
	current := &catalog.Database{Tables: []catalog.Table{{
		Name: "contacts", Schema: "public", Type: "BASE TABLE",
		Columns: []catalog.Column{{Name: "address", DataType: "text", ColumnType: "text", IsNullable: "YES"}},
	}}}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Customer", Name: "customers", Schema: "public"}},
		Fields: []schemamodel.Field{field},
	}
	diff := &difftypes.SchemaDiff{
		Renames: []difftypes.DeclaredRename{
			{From: "public.contacts", To: "public.customers"},
			{Table: "public.customers", From: "address", To: "email"},
		},
		TablesModified: []difftypes.TableDiff{{
			TableName: "public.customers",
			ColumnsModified: []difftypes.ColumnDiff{{
				ColumnName: "email",
				Desired:    field,
				Changes:    map[string]string{"type": "text -> varchar(40)"},
			}},
		}},
	}
	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: must.Must(builtin.New()), Diff: diff, DesiredSchema: desired, CurrentSchema: current,
		Dialect: platform.Postgres, Capabilities: capability.Postgres18(),
		Policy: generator.BidirectionalPlanPolicy{Shape: planext.StatementShapeCatalog},
	})
	c.Assert(err, qt.IsNil)

	forward, err := builtin.RenderSQL(platform.Postgres, plan.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	reverse, err := builtin.RenderSQL(platform.Postgres, plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)

	alterStatements := func(rendered string) []string {
		lines := strings.Split(rendered, "\n")
		return slices.DeleteFunc(lines, func(line string) bool { return !strings.HasPrefix(line, "ALTER TABLE ") })
	}
	c.Assert(alterStatements(forward), qt.DeepEquals, []string{
		`ALTER TABLE "public"."contacts" RENAME TO "customers";`,
		`ALTER TABLE "public"."customers" RENAME COLUMN "address" TO "email";`,
		`ALTER TABLE "public"."customers" ALTER COLUMN "email" TYPE character varying(40);`,
	})
	c.Assert(alterStatements(reverse), qt.DeepEquals, []string{
		`ALTER TABLE "public"."customers" ALTER COLUMN "email" TYPE text;`,
		`ALTER TABLE "public"."customers" RENAME COLUMN "email" TO "address";`,
		`ALTER TABLE "public"."customers" RENAME TO "contacts";`,
	})
	c.Assert(plan.CurrentSchema.Tables[0].Name, qt.Equals, "contacts")
	c.Assert(plan.CurrentSchema.Tables[0].Columns[0].Name, qt.Equals, "address")
}

func TestSplitMigrationPlan_RefusesDeclaredRenameAcrossAutocommitFiles(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		Renames: []difftypes.DeclaredRename{{From: "contacts", To: "customers"}},
	}
	plan := &generator.BidirectionalSchemaPlan{
		Dialect: platform.Postgres,
		Forward: generator.SchemaDirectionPlan{
			Diff: diff,
			Nodes: []ast.Node{
				&ast.AlterTableNode{Name: "contacts", Operations: []ast.AlterOperation{&ast.RenameTableOperation{NewName: "customers"}}},
				&ast.IndexNode{Name: "customers_email", Table: "customers", Columns: []string{"email"}, Concurrently: true},
			},
		},
	}
	parts, err := generator.SplitMigrationPlan(t.Context(), must.Must(builtin.New()), plan, generator.SplitMigrationOptions{})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(parts, qt.IsNil)
}

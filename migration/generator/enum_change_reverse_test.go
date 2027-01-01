package generator_test

import (
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/pgtypeaccess"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// TestPlanBidirectionalSchemaDiff_TakesAnAddedEnumValueOut pins the rollback of
// an added value. Taking a value out creates the type again, so the rollback
// converts every column the database holds of it. The forward change converts
// none, and a column it adds is gone by the time its rollback gets there.
func TestPlanBidirectionalSchemaDiff_TakesAnAddedEnumValueOut(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Type: "TABLE", Columns: []catalog.Column{
			{Name: "l", DataType: "USER-DEFINED", UDTName: "level", IsNullable: "YES", OrdinalPosition: 1},
			{Name: "many", DataType: "ARRAY", UDTName: "_level", ColumnType: "level[]", IsNullable: "YES", OrdinalPosition: 2},
		}}},
		Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "b"}}},
	}
	desired := &schemamodel.Database{
		Enums: []schemamodel.Enum{{Name: "level", Values: []string{"a", "b", "c"}}}, Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "l", Type: "level", Nullable: true},
			{StructName: "T", Name: "many", Type: "level[]", Nullable: true},
			{StructName: "T", Name: "added", Type: "level", Nullable: true},
		},
	}

	forward, rollback := planEnumBothWays(c, desired, current)

	c.Assert(statementLines(forward), qt.DeepEquals, []string{`ALTER TYPE "level" ADD VALUE 'c'`, `ALTER TABLE "t" ADD COLUMN "added" level`})
	guard, rest, _ := strings.Cut(rollback, ";\n")
	c.Assert(guard, qt.Contains, `'column l of table t (rows: ' || count(*)::text || ')' AS holder FROM "t" WHERE "l"::text IN ('c') HAVING count(*) > 0`)
	c.Assert(guard, qt.Contains, `FROM "t" WHERE "many"::text[] && ARRAY['c'] HAVING count(*) > 0`)
	c.Assert(statementLines(rest), qt.DeepEquals, strings.Split(`ALTER TYPE "level" RENAME TO "level__ptah_old"
CREATE TYPE "level" AS ENUM ('a', 'b')
ALTER TABLE "t" ALTER COLUMN "l" TYPE level USING "l"::text::level
ALTER TABLE "t" ALTER COLUMN "many" TYPE level[] USING "many"::text[]::level[]
ALTER TABLE "t" DROP COLUMN "added" CASCADE
DROP TYPE "level__ptah_old"`, "\n"))
}

// TestPlanBidirectionalSchemaDiff_KeepsAnAddedEnumValueADomainHolds pins that a
// value nothing can take out again does not stop the migration. The rollback
// leaves it and says so, and the migration runs again on a type that has it.
func TestPlanBidirectionalSchemaDiff_KeepsAnAddedEnumValueADomainHolds(t *testing.T) {
	c := qt.New(t)
	domain := pgtype.Ref(pgtype.DomainKind, "", "d")
	current := &catalog.Database{
		Enums:          []catalog.Enum{{Name: "level", Values: []string{"a"}}},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{Ref: domain, Value: &pgtype.ObservedDomain{BaseType: "level"}})),
	}
	desired := &schemamodel.Database{
		Enums:          []schemamodel.Enum{{Name: "level", Values: []string{"a", "b"}}},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{Ref: domain, Value: &pgtype.DesiredDomain{BaseType: "level"}})),
	}

	forward, rollback := planEnumBothWays(c, desired, current)

	c.Assert(forward, qt.Equals, "ALTER TYPE \"level\" ADD VALUE IF NOT EXISTS 'b';\n")
	c.Assert(rollback, qt.Equals, "-- WARNING: this rollback leaves the values [b] in enum level. Removing a value creates the type again, "+
		"and PostgreSQL has no statement that gives these the new type: domain d\n")
}

// TestPlanBidirectionalSchemaDiff_KeepsEnumAccessOnRollback holds that the
// rollback, which creates the type again, gives nobody more than the type gave
// before the migration.
func TestPlanBidirectionalSchemaDiff_KeepsEnumAccessOnRollback(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{
		ConnectedRole:      "deployer",
		Enums:              []catalog.Enum{{Name: "level", Values: []string{"a"}, Access: &catalog.TypeAccess{Owner: "app", Changed: true}}},
		CreationPrivileges: []catalog.CreationPrivilege{{ObjectType: "TYPE", Role: "ro", Privilege: "USAGE"}},
	}
	desired := &schemamodel.Database{
		Enums: []schemamodel.Enum{{Name: "level", Values: []string{"a", "b"}}},
	}

	forward, rollback := planEnumBothWays(c, desired, current)

	c.Assert(forward, qt.Equals, "ALTER TYPE \"level\" ADD VALUE 'b';\n")
	c.Assert(rollback, qt.Contains, "REVOKE USAGE ON TYPE \"level\" FROM PUBLIC;\n"+pgtypeaccess.Block(`"level"`, []pgtypeaccess.Step{
		{Action: pgtypeaccess.RevokeUsage, Role: "ro"}, {Action: pgtypeaccess.SetOwner, Role: "app"},
	})+";\n")
}

// TestPlanBidirectionalSchemaDiff_LeavesTheOrderBothWays pins the plan of an enum
// whose order nobody asked to change. The change says so once. Its rollback has
// no order to take back, and says nothing.
func TestPlanBidirectionalSchemaDiff_LeavesTheOrderBothWays(t *testing.T) {
	tests := []struct {
		name, statement, rollback string
		declared                  []string
	}{
		{name: "the order alone", declared: []string{"a", "b", "c"}},
		{name: "a value beside it", declared: []string{"a", "n", "b", "c"}, statement: "ALTER TYPE \"level\" ADD VALUE 'n' AFTER 'a';\n",
			rollback: "ALTER TYPE \"level\" RENAME TO \"level__ptah_old\";\nCREATE TYPE \"level\" AS ENUM ('a', 'c', 'b');\nDROP TYPE \"level__ptah_old\";\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := &catalog.Database{Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "c", "b"}}}}
			desired := &schemamodel.Database{Enums: []schemamodel.Enum{{Name: "level", Values: test.declared}}}

			forward, rollback := planEnumBothWays(c, desired, current)

			c.Assert(forward, qt.Matches, "-- NOT PLANNED: enum level [^\n]*\n"+regexp.QuoteMeta(test.statement))
			c.Assert(rollback, qt.Equals, test.rollback)
		})
	}
}

func planEnumBothWays(c *qt.C, desired *schemamodel.Database, current *catalog.Database) (forward, rollback string) {
	c.Helper()
	runtime := builtintest.Runtime()
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, platform.Postgres, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.Postgres, Capabilities: capability.Postgres18(),
	})
	c.Assert(err, qt.IsNil)
	return must.Must(builtin.RenderSQL(platform.Postgres, plan.Forward.Nodes...)), must.Must(builtin.RenderSQL(platform.Postgres, plan.Reverse.Nodes...))
}

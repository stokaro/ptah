package planner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

func TestDeclaredRenames_QuotedSQLiteNames(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{Renames: []difftypes.DeclaredRename{
		{From: `main."old.table"`, To: `main."new.table"`},
		{Table: `main."new.table"`, From: `old"column`, To: `new.column`},
	}}
	nodes, err := planner.GenerateSchemaDiffAST(t.Context(), must.Must(builtin.New()), diff, platform.SQLite)
	c.Assert(err, qt.IsNil)

	sql, err := builtin.RenderSQL(platform.SQLite, nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "PRAGMA legacy_alter_table = OFF;\n"+`ALTER TABLE "main"."old.table" RENAME TO "new.table";`)
	c.Assert(sql, qt.Contains, `ALTER TABLE "main"."new.table" RENAME COLUMN "old""column" TO "new.column";`)
}

func TestDeclaredRenames_RejectsUnsupportedColumnRename(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{Renames: []difftypes.DeclaredRename{
		{Table: "contacts", From: "address", To: "email"},
	}}
	nodes, err := planner.GenerateSchemaDiffASTWithOptions(t.Context(), must.Must(builtin.New()), diff,
		platform.SQLite, planext.Options{Capabilities: capability.SQLite324()})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(nodes, qt.IsNil)
}

func TestDeclaredRenames_RejectsSQLiteBeforeForeignKeyRetargeting(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{Renames: []difftypes.DeclaredRename{
		{From: "contacts", To: "customers"},
	}}
	caps := capability.ForServerVersion(platform.SQLite, "3.25.3")
	result, err := planner.GenerateSchemaDiffTextPlan(t.Context(), must.Must(builtin.New()), diff,
		platform.SQLite, planext.Options{Capabilities: caps})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Contains, "SQLite 3.26 or later")
	c.Assert(result.Result.Fragments, qt.IsNil)
}

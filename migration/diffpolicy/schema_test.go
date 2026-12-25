package diffpolicy_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/diffpolicy"
)

// fkIdentity is the identity the two records of one foreign key share.
func fkIdentity(table, name string) difftypes.ConstraintIdentity {
	return difftypes.ConstraintIdentity{Table: table, Name: name}
}

// serverDropDiff is the diff of a whole MySQL server that drops the database
// keep, which holds one of each object, and empties the database app of a
// table. keep holds a foreign key into its own table and one into app.
func serverDropDiff() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		SchemasRemoved: []string{"keep", "odd.db"},
		TablesRemoved:  difftypes.TableRemovals{{Name: "app.gone"}, {Name: "keep.orders"}, {Name: `"odd.db".t`}},
		IndexesRemoved: []difftypes.IndexRef{{Name: "i", TableName: "app.gone"}, {Name: "i", TableName: "keep.orders"}},
		ConstraintsRemoved: difftypes.ConstraintRemovals{
			{Name: "fk_app", TableName: "keep.lines", Type: "FOREIGN KEY", Identity: fkIdentity("keep.lines", "fk_app")},
			{Name: "fk_keep", TableName: "keep.lines", Type: "FOREIGN KEY", Identity: fkIdentity("keep.lines", "fk_keep")},
		},
		ForeignKeysRemovedWithTables: []difftypes.ForeignKeyRemovalInfo{
			{Name: "fk_app", TableName: "keep.lines", ForeignTable: "app.gone", Identity: fkIdentity("keep.lines", "fk_app")},
			{Name: "fk_keep", TableName: "keep.lines", ForeignTable: "keep.orders", Identity: fkIdentity("keep.lines", "fk_keep")},
		},
		ViewsRemoved:      difftypes.ViewChanges{{Name: "app.v"}, {Name: "keep.v"}},
		FunctionsRemoved:  difftypes.FunctionChanges{{Function: schemamodel.Function{Name: "keep.f"}}},
		ProceduresRemoved: difftypes.FunctionChanges{{Function: schemamodel.Function{Name: "keep.p"}}},
		TriggersRemoved:   []difftypes.TriggerRef{{TriggerName: "trg", TableName: "keep.orders"}},
		SequencesRemoved:  difftypes.SequenceChanges{{Name: "sq", Schema: "app"}, {Name: "sq", Schema: "keep"}},
		GrantsRemoved: []difftypes.GrantRef{
			{Role: "r", Privilege: "SELECT", ObjectType: "SCHEMA", ObjectName: "keep"},
			{Role: "r", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "app.gone"},
			{Role: "r", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "keep.orders"},
		},
		FeatureChanges: []schemaext.ChangeRecord{
			{Subject: objectidentity.ID{Schema: objectidentity.Part{Source: "keep"}}},
		},
	}
}

// A skipped schema drop keeps the schema with everything in it, and drops the
// foreign key a kept table holds into a table the plan still drops.
func TestApplyForDialect_SkippedSchemaDropKeepsItsContents(t *testing.T) {
	c := qt.New(t)
	diff := serverDropDiff()

	got, skipped := diffpolicy.ApplyForDialect(diff, diffpolicy.NewSkipSet(planext.DropSchema), platform.MySQL)

	c.Assert(skipped, qt.DeepEquals, []diffpolicy.SkippedChange{
		{Kind: planext.DropSchema, Object: "keep"},
		{Kind: planext.DropSchema, Object: "odd.db"},
	})
	c.Assert(got.SchemasRemoved, qt.HasLen, 0)
	c.Assert(got.TablesRemoved.Names(), qt.DeepEquals, []string{"app.gone"})
	c.Assert(got.IndexesRemoved, qt.DeepEquals, []difftypes.IndexRef{{Name: "i", TableName: "app.gone"}})
	c.Assert(got.ConstraintsRemoved, qt.HasLen, 1)
	c.Assert(got.ConstraintsRemoved[0].Name, qt.Equals, "fk_app")
	c.Assert(got.ForeignKeysRemovedWithTables, qt.HasLen, 1)
	c.Assert(got.ForeignKeysRemovedWithTables[0].Name, qt.Equals, "fk_app")
	c.Assert(got.ViewsRemoved.Names(), qt.DeepEquals, []string{"app.v"})
	c.Assert(got.FunctionsRemoved, qt.HasLen, 0)
	c.Assert(got.ProceduresRemoved, qt.HasLen, 0)
	c.Assert(got.TriggersRemoved, qt.HasLen, 0)
	c.Assert(got.SequencesRemoved, qt.DeepEquals, difftypes.SequenceChanges{{Name: "sq", Schema: "app"}})
	c.Assert(got.GrantsRemoved, qt.DeepEquals, []difftypes.GrantRef{
		{Role: "r", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "app.gone"},
	})
	c.Assert(got.FeatureChanges, qt.HasLen, 0)
	// The input is not changed.
	c.Assert(diff.SchemasRemoved, qt.HasLen, 2)
	c.Assert(diff.TablesRemoved, qt.HasLen, 3)
	c.Assert(diff.ViewsRemoved, qt.HasLen, 2)
}

// With the table drops skipped as well, no table is dropped, so no foreign key
// of a kept schema has to go.
func TestApplyForDialect_SkippedSchemaAndTableDropsKeepEveryForeignKey(t *testing.T) {
	c := qt.New(t)

	got, skipped := diffpolicy.ApplyForDialect(serverDropDiff(),
		diffpolicy.NewSkipSet(planext.DropSchema, planext.DropTable), platform.MySQL)

	c.Assert(skipped, qt.DeepEquals, []diffpolicy.SkippedChange{
		{Kind: planext.DropSchema, Object: "keep"},
		{Kind: planext.DropSchema, Object: "odd.db"},
		{Kind: planext.DropTable, Object: "app.gone"},
	})
	c.Assert(got.TablesRemoved, qt.HasLen, 0)
	c.Assert(got.ConstraintsRemoved, qt.HasLen, 0)
	c.Assert(got.ForeignKeysRemovedWithTables, qt.HasLen, 0)
}

// A database whose drop the comparison blocked is kept with its contents, and
// the blocked drop leaves the diff: no drop is planned, so no command refuses
// the run for it. The blocked table drop in another database stays.
func TestApplyForDialect_SkippedSchemaDropKeepsABlockedDatabase(t *testing.T) {
	c := qt.New(t)
	table := difftypes.BlockedRemoval{Kind: difftypes.BlockedTable, Name: "app.gone"}
	diff := &difftypes.SchemaDiff{
		RemovalsBlocked: []difftypes.BlockedRemoval{{Kind: difftypes.BlockedDatabase, Name: "keep"}, table},
		TablesRemoved:   difftypes.TableRemovals{{Name: "keep.orders"}},
		ViewsRemoved:    difftypes.ViewChanges{{Name: "keep.v"}},
	}

	got, skipped := diffpolicy.ApplyForDialect(diff, diffpolicy.NewSkipSet(planext.DropSchema), platform.MySQL)

	c.Assert(skipped, qt.DeepEquals, []diffpolicy.SkippedChange{{Kind: planext.DropSchema, Object: "keep"}})
	c.Assert(got.RemovalsBlocked, qt.DeepEquals, []difftypes.BlockedRemoval{table})
	c.Assert(got.TablesRemoved, qt.HasLen, 0)
	c.Assert(got.ViewsRemoved, qt.HasLen, 0)
	c.Assert(diff.RemovalsBlocked, qt.HasLen, 2)
}

// A skipped table drop keeps the database that holds the table, so a blocked
// drop of it is no refusal either. One of a database that holds no table the
// policy keeps stays.
func TestApplyForDialect_SkippedTableDropReleasesABlockedDatabase(t *testing.T) {
	c := qt.New(t)
	other := difftypes.BlockedRemoval{Kind: difftypes.BlockedDatabase, Name: "other"}
	diff := &difftypes.SchemaDiff{
		RemovalsBlocked: []difftypes.BlockedRemoval{{Kind: difftypes.BlockedDatabase, Name: "keep"}, other},
		TablesRemoved:   difftypes.TableRemovals{{Name: "keep.orders"}},
	}

	got, skipped := diffpolicy.ApplyForDialect(diff, diffpolicy.NewSkipSet(planext.DropTable), platform.MySQL)

	c.Assert(skipped, qt.DeepEquals, []diffpolicy.SkippedChange{
		{Kind: planext.DropTable, Object: "keep.orders"},
		{Kind: planext.DropSchema, Object: "keep", Cause: planext.DropTable},
	})
	c.Assert(got.RemovalsBlocked, qt.DeepEquals, []difftypes.BlockedRemoval{other})
}

// A skipped table drop keeps the schema that holds the table, and not one that
// holds no table.
func TestApplyForDialect_SkippedTableDropKeepsItsSchema(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		SchemasRemoved: []string{"empty", "keep", "odd.db"},
		TablesRemoved:  difftypes.TableRemovals{{Name: "keep.orders"}, {Name: `"odd.db".t`}},
		ViewsRemoved:   difftypes.ViewChanges{{Name: "empty.v"}},
	}

	got, skipped := diffpolicy.ApplyForDialect(diff, diffpolicy.NewSkipSet(planext.DropTable), platform.MariaDB)

	c.Assert(skipped, qt.DeepEquals, []diffpolicy.SkippedChange{
		{Kind: planext.DropTable, Object: "keep.orders"},
		{Kind: planext.DropTable, Object: `"odd.db".t`},
		{Kind: planext.DropSchema, Object: "keep", Cause: planext.DropTable},
		{Kind: planext.DropSchema, Object: "odd.db", Cause: planext.DropTable},
	})
	c.Assert(got.SchemasRemoved, qt.DeepEquals, []string{"empty"})
	c.Assert(got.ViewsRemoved.Names(), qt.DeepEquals, []string{"empty.v"})
	c.Assert(diff.SchemasRemoved, qt.DeepEquals, []string{"empty", "keep", "odd.db"})
}

func TestSkippedChange_CommentNamesTheSkippedKind(t *testing.T) {
	tests := []struct {
		name   string
		change diffpolicy.SkippedChange
		want   string
	}{
		{
			name:   "schema drop",
			change: diffpolicy.SkippedChange{Kind: planext.DropSchema, Object: "keep"},
			want:   "SKIP: DROP SCHEMA of keep omitted by diff policy (skip: drop_schema)",
		},
		{
			name:   "schema kept for its table",
			change: diffpolicy.SkippedChange{Kind: planext.DropSchema, Object: "keep", Cause: planext.DropTable},
			want:   "SKIP: DROP SCHEMA of keep omitted by diff policy (skip: drop_table)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(tt.change.Comment(), qt.Equals, tt.want)
		})
	}
}

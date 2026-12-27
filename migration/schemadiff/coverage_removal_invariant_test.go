package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestCompare_NotInspectedNeverBecomesAbsent holds the first of the three
// invariants stokaro/ptah#2315 lists as unheld.
//
// docs/architecture_boundaries.md records it as "nothing on the shipping path
// -- core/coverage carries the record and the comparison threads it, but no
// test holds the property end to end". The threading is real: Coverage gates
// removals on what the DESIRED description says it does not describe. What was
// missing is a test that runs the property through schemadiff.Compare, which is
// the entry point every caller reaches.
//
// The failure it prevents is deletion by omission. `ptah-compat schema inspect`
// omits the block types the pinned Atlas community binary refuses to read;
// applying that document back to the database it came from once planned
// DROP EXTENSION, because a presentation decision had become deletion intent.
//
// EVERY ROW CARRIES ITS OWN INVERSE. The same fixture with no limit recorded
// must plan the removal -- without that half, a row would pass against a
// comparison that had stopped planning removals for that family at all, which
// is the same silence the invariant is about.
func TestCompare_NotInspectedNeverBecomesAbsent(t *testing.T) {
	tests := []struct {
		name    string
		kind    coverage.Kind
		current func(*catalog.Database)
		removed func(*difftypes.SchemaDiff) int
	}{
		{
			name:    "sequence",
			kind:    coverage.Sequence,
			current: func(db *catalog.Database) { db.Sequences = []catalog.Sequence{{Name: "s"}} },
			removed: func(d *difftypes.SchemaDiff) int { return len(d.SequencesRemoved) },
		},
		{
			name:    "view",
			kind:    coverage.View,
			current: func(db *catalog.Database) { db.Views = []catalog.View{{Name: "public_view", Body: "SELECT 1"}} },
			removed: func(d *difftypes.SchemaDiff) int { return len(d.ViewsRemoved) },
		},
		{
			name:    "materialized view",
			kind:    coverage.MaterializedView,
			current: func(db *catalog.Database) { db.MatViews = []catalog.MaterializedView{{Name: "m", Body: "SELECT 1"}} },
			removed: func(d *difftypes.SchemaDiff) int { return len(d.MaterializedViewsRemoved) },
		},
		{
			name: "routines",
			kind: coverage.Routine,
			current: func(db *catalog.Database) {
				db.Functions = []catalog.Function{{Name: "f", Kind: "FUNCTION"}, {Name: "p", Kind: "PROCEDURE"}}
			},
			removed: func(d *difftypes.SchemaDiff) int { return len(d.FunctionsRemoved) + len(d.ProceduresRemoved) },
		},
		{
			name: "trigger",
			kind: coverage.Trigger,
			current: func(db *catalog.Database) {
				db.Triggers = []catalog.Trigger{{Name: "inert", Table: "t", Event: "INSERT", Timing: "AFTER"}}
			},
			removed: func(d *difftypes.SchemaDiff) int { return len(d.TriggersRemoved) },
		},
		// No role row, deliberately. compare/roles.go documents RolesRemoved as
		// "always empty (roles are not automatically removed for safety)", so a
		// row for it would assert that nothing is withheld from a family that
		// plans nothing -- a control that cannot fire, which is the shape this
		// test's inverse half exists to refuse. Roles reach coverage through
		// the ADDITIVE gate instead, which is a different property.
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			current := &catalog.Database{}
			test.current(current)

			// The control first: with nothing recorded, the object the desired
			// description does not name IS a removal. A row whose control does
			// not fire proves nothing about the row below it.
			planned := must.Must(schemadiff.Compare(t.Context(), &schemamodel.Database{}, current, must.Must(builtin.New())))
			c.Assert(test.removed(planned), qt.Not(qt.Equals), 0,
				qt.Commentf("the inverse: an unlimited description does plan this removal"))

			// The invariant: the same comparison, with the desired side saying
			// it does not describe this kind, plans nothing.
			desired := &schemamodel.Database{}
			desired.NotDescribed = desired.NotDescribed.With(coverage.Refused(test.kind))
			withheld := must.Must(schemadiff.Compare(t.Context(), desired, current, must.Must(builtin.New())))
			c.Assert(test.removed(withheld), qt.Equals, 0,
				qt.Commentf("a kind the description does not describe is not a kind to drop"))
		})
	}
}

func TestCompare_ScopedRelationPartOmissions(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{NotDescribed: coverage.Set{}.With(
		coverage.Object{Kind: coverage.Trigger, Name: `public."items.today".log`},
		coverage.Object{Kind: coverage.Index, Name: `public."items.today".kept`},
	)}
	current := &catalog.Database{
		Triggers: []catalog.Trigger{
			{Name: "log", Schema: "public", Table: "items.today"},
			{Name: "Log", Schema: "public", Table: "items.today"},
			{Name: "log", Schema: "app", Table: "items.today"},
			{Name: "log", Schema: "public", Table: "other"},
		},
		Indexes: []catalog.Index{
			{Name: "kept", Schema: "public", TableName: "items.today", Columns: []string{"id"}},
			{Name: "Kept", Schema: "public", TableName: "items.today", Columns: []string{"id"}},
			{Name: "kept", Schema: "app", TableName: "items.today", Columns: []string{"id"}},
		},
	}
	planned, err := schemadiff.CompareWithOptions(t.Context(), desired, current,
		&config.CompareOptions{Dialect: platform.Postgres}, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	c.Assert(planned.TriggersRemoved, qt.DeepEquals, []difftypes.TriggerRef{
		{TriggerName: "log", TableName: `app."items.today"`},
		{TriggerName: "Log", TableName: `public."items.today"`},
		{TriggerName: "log", TableName: "public.other"},
	})
	c.Assert(planned.IndexRemovals(), qt.ContentEquals, []difftypes.IndexRef{
		{Name: "Kept", TableName: `public."items.today"`},
		{Name: "kept", TableName: `app."items.today"`},
	})
}

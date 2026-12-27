package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestSQLiteViewReplacementPreservesUndescribedTrigger(t *testing.T) {
	c := qt.New(t)
	const stored = "CREATE TRIGGER kept INSTEAD OF UPDATE OF label ON v BEGIN SELECT NEW.label; END"
	current := &catalog.Database{
		Views: []catalog.View{{Name: "v", Body: "SELECT 1 AS label"}},
		Triggers: []catalog.Trigger{
			{Name: "kept", Table: "v", Definition: stored},
			{Name: "removed", Table: "v"},
		},
	}
	desired := &schemamodel.Database{
		Views:        []schemamodel.View{{Name: "v", Body: "SELECT 2 AS label"}},
		NotDescribed: coverage.Set{}.With(coverage.Object{Kind: coverage.Trigger, Name: "main.v.kept"}),
	}
	runtime := must.Must(builtin.New())
	opts := config.DefaultCompareOptions()
	opts.Dialect = platform.SQLite
	diff, err := schemadiff.CompareWithOptions(c.Context(), desired, current, opts, runtime)
	c.Assert(err, qt.IsNil)

	sql, err := planner.GenerateSchemaDiffSQL(c.Context(), runtime, diff, platform.SQLite)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TriggersRemoved, qt.HasLen, 1)
	c.Assert(diff.TriggersRemoved[0].TriggerName, qt.Equals, "removed")
	c.Assert(sql, qt.Contains, `CREATE VIEW "v" AS`)
	c.Assert(sql, qt.Contains, stored+";")
}

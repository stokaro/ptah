package lintbaseline_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/lintbaseline"
)

// TestListedObjects lists the kinds the dialect's descriptor names for a read
// on a dialect without user-defined types, in the order the linter knows them.
// A dialect no descriptor declares lists nothing, so every drop on it is judged
// as a drop of something there.
func TestListedObjects(t *testing.T) {
	for _, row := range []struct {
		name, dialect string
		want          []lintext.BaselineObjectKind
	}{
		{"MySQL", platform.MySQL, []lintext.BaselineObjectKind{lintext.BaselineView, lintext.BaselineTrigger}},
		{"SQLite", platform.SQLite, []lintext.BaselineObjectKind{lintext.BaselineView, lintext.BaselineTrigger}},
		{"a dialect no descriptor declares", "nosuch", nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintbaseline.ListedObjects(&catalog.Database{}, row.dialect), qt.DeepEquals, row.want)
		})
	}
}

// TestListedObjects_TypesOnlyWhereTheReadDescribedThem leaves types out of the
// listing for each family of user-defined types a read did not describe, so a
// DROP TYPE IF EXISTS of a type the read never saw is judged as the drop of a
// type that is there. A read that describes every family lists types.
func TestListedObjects_TypesOnlyWhereTheReadDescribedThem(t *testing.T) {
	withTypes := []lintext.BaselineObjectKind{
		lintext.BaselineType, lintext.BaselineView, lintext.BaselineMaterializedView, lintext.BaselineTrigger, lintext.BaselineSequence,
	}
	missed := func(kind coverage.Kind) coverage.Set {
		return coverage.Set{}.With(coverage.Object{Kind: kind, Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget})
	}
	for _, row := range []struct {
		name         string
		notDescribed coverage.Set
		ranges       schemaext.Knowledge
		want         []lintext.BaselineObjectKind
	}{
		{name: "every family", ranges: schemaext.Knowledge{State: schemaext.Complete}, want: withTypes},
		{name: "no domains", notDescribed: missed(coverage.Domain), ranges: schemaext.Knowledge{State: schemaext.Complete}, want: withTypes[1:]},
		{name: "no composite types", notDescribed: missed(coverage.Composite), ranges: schemaext.Knowledge{State: schemaext.Complete}, want: withTypes[1:]},
		{name: "no range types", ranges: schemaext.Knowledge{State: schemaext.Uninspected, Reason: "not read"}, want: withTypes[1:]},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			schema := &catalog.Database{NotDescribed: row.notDescribed}
			for _, kind := range []schemaext.Kind{pgtype.DomainKind, pgtype.CompositeKind} {
				known := must.Must(pgtype.Coverage(kind, schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil))
				schema.FeatureCoverage = must.Must(schema.FeatureCoverage.Combine(known))
			}
			ranges := must.Must(pgtype.Coverage(pgtype.RangeKind, schemaext.Observed, row.ranges, nil))
			schema.FeatureCoverage = must.Must(schema.FeatureCoverage.Combine(ranges))

			c.Assert(lintbaseline.ListedObjects(schema, platform.Postgres), qt.DeepEquals, row.want)
		})
	}
}

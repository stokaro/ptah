package schemadiff_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// A local view and its coverage must bind to the connection's database
// together. Otherwise an unread storage clause or refresh schedule disappears
// before the replacement checks whether it would lose that setting.
func TestMaterializedViewCoverageKeepsLocalLimits(t *testing.T) {
	for _, kind := range []schemaext.Kind{chschema.RefreshKind, chschema.ViewStorageKind, chschema.ViewSecurityKind} {
		for _, schema := range []string{"", "analytics"} {
			t.Run(string(kind)+"/"+schema, func(t *testing.T) {
				c := qt.New(t)
				runtime := must.Must(builtin.New())
				models := runtime.Codecs().Definitions()
				model := models[slices.IndexFunc(models, func(model schemaext.CodecIdentity) bool {
					return model.Kind == kind && model.Representation == schemaext.Observed
				})]
				subject := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindMatView, schema, "daily")
				coverage, err := schemaext.NewCoverage(schemaext.Observed,
					[]schemaext.KindCoverage{{Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})}},
					[]schemaext.SubjectCoverage{{Kind: kind, Subject: subject, Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "unreadable"}}})
				c.Assert(err, qt.IsNil)
				current := &catalog.Database{MatViews: []catalog.MaterializedView{{Schema: schema, Name: "daily", Body: "SELECT 1 AS c"}}, FeatureCoverage: coverage}
				desired := &schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{Name: "daily", Body: "SELECT 2 AS c"}}}

				diff, err := schemadiff.CompareWithOptions(t.Context(), desired, current, liveOptions(), runtime)

				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(err, qt.ErrorMatches, `.*materialized view daily is replaced, and its ".*" could not be read \(unreadable\).*`)
				c.Assert(diff, qt.IsNil)
				c.Assert(current.FeatureCoverage.SubjectRecords()[0].Subject, qt.Equals, subject)
			})
		}
	}
}

// The same binding for a plain view, whose CREATE OR REPLACE would drop a clause
// the read could not describe.
func TestPlainViewCoverageKeepsLocalLimits(t *testing.T) {
	for _, schema := range []string{"", "analytics"} {
		t.Run("schema "+schema, func(t *testing.T) {
			c := qt.New(t)
			subject := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindView, schema, "recent")
			unread := schemaext.SubjectCoverage{Kind: chschema.ViewSecurityKind, Subject: subject, Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "unreadable"}}
			current := &catalog.Database{
				Views:           []catalog.View{{Schema: schema, Name: "recent", Body: "SELECT 1 AS c"}},
				FeatureCoverage: must.Must(chschema.ViewSecurityCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, []schemaext.SubjectCoverage{unread})),
			}
			desired := &schemamodel.Database{Views: []schemamodel.View{{Name: "recent", Body: "SELECT 2 AS c"}}}

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, current, liveOptions(), must.Must(builtin.New()))

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*view recent is replaced, and its ".*" could not be read \(unreadable\).*`)
			c.Assert(diff, qt.IsNil)
		})
	}
}

// clickHouseViewStorage is a materialized view a ClickHouse database holds with
// storage, and what the read knows of the storage of every view.
func clickHouseViewStorage(c *qt.C, storage *chschema.ObservedViewStorage, subjects ...schemaext.SubjectCoverage) *catalog.Database {
	c.Helper()
	view := catalog.MaterializedView{Name: "daily", Body: "SELECT 1 AS c"}
	if storage != nil {
		view.Facets = must.Must(schemaext.NewFacets(storage))
	}
	return &catalog.Database{
		MatViews:        []catalog.MaterializedView{view},
		FeatureCoverage: must.Must(chschema.ViewStorageCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, subjects)),
	}
}

// Dropping a view that keeps its rows in a table of its own drops the table, so
// a change that replaces the view is refused, whether the source states the
// storage or leaves it to the database. Without the refusal the plan is DROP
// VIEW and CREATE, which succeeds and leaves the view empty.
func TestReplacingAViewThatKeepsItsRowsIsRefused(t *testing.T) {
	held := &chschema.ObservedViewStorage{Inner: &chschema.InnerStorage{Engine: "SummingMergeTree", OrderBy: "c", PrimaryKey: "c"}}
	unread := schemaext.SubjectCoverage{
		Kind:      chschema.ViewStorageKind,
		Subject:   objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindMatView, "", "daily"),
		Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "unreadable"},
	}
	stated := func(engine string) schemaext.Facets {
		return must.Must(schemaext.NewFacets(&chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{Engine: engine, OrderBy: "c", PrimaryKey: "c"}}))
	}
	const rows = `.*materialized view daily keeps its rows in a table of its own, stored with ENGINE = SummingMergeTree ORDER BY c, and a replacement would drop them; .*`
	tests := []struct {
		name    string
		desired schemaext.Facets
		held    *chschema.ObservedViewStorage
		unread  []schemaext.SubjectCoverage
		want    string
	}{
		{name: "a source that states no storage", held: held, want: rows},
		{name: "a source that states the same storage", desired: stated("SummingMergeTree"), held: held, want: rows},
		{name: "a source that states another storage", desired: stated("MergeTree"), held: held, want: rows},
		{name: "a storage the read could not describe, stated by the source", desired: stated("SummingMergeTree"),
			unread: []schemaext.SubjectCoverage{unread}, want: `.*materialized view daily is replaced, and its ".*" could not be read \(unreadable\).*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := clickHouseViewStorage(c, test.held, test.unread...)
			desired := &schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{Name: "daily", Body: "SELECT 2 AS c", Facets: test.desired}}}

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, current, liveOptions(), must.Must(builtin.New()))

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(diff, qt.IsNil)
		})
	}
}

// A view that sends its rows to a table loses none when it is replaced, and a
// view with the default storage is replaced with the warning every replacement
// carries.
func TestReplacingAViewWithNoStorageOfItsOwnIsPlanned(t *testing.T) {
	tests := []struct {
		name string
		held *chschema.ObservedViewStorage
	}{
		{name: "a view with a target", held: &chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}},
		{name: "a view with the default storage"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := clickHouseViewStorage(c, test.held)
			desired := &schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{Name: "daily", Body: "SELECT 2 AS c"}}}

			diff, err := schemadiff.CompareWithOptions(t.Context(), desired, current, liveOptions(), must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.MaterializedViewsModified, qt.HasLen, 1)
			c.Assert(diff.MaterializedViewsModified[0].Replaces(), qt.IsTrue)
		})
	}
}

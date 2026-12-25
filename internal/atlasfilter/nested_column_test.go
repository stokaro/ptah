package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
)

// ClickHouse holds a Nested column n as the columns n.a and n.b, and a file may
// declare it either way. A selector of n leaves out all of them, with the index
// over a part, whose key the catalog reports in quotes. A selector that left
// out the declared column alone would plan to drop the parts and their rows.
func TestExclude_ANestedColumnLeavesWithItsParts(t *testing.T) {
	c := qt.New(t)
	scope := atlasfilter.Scope{
		Dialect: platform.ClickHouse, Selections: ownerSelections(),
		Exclude: []string{"events.n"}, DefaultSchema: "app",
	}
	held := &catalog.Database{
		Tables: []catalog.Table{{Schema: "app", Name: "events", Columns: []catalog.Column{{Name: "id"}, {Name: "n.a"}, {Name: "n.b"}, {Name: "note"}}}},
		Indexes: []catalog.Index{
			{Schema: "app", TableName: "events", Name: "by_a", Columns: []string{"`n.a`"}},
			{Schema: "app", TableName: "events", Name: "by_note", Columns: []string{"note"}},
		},
	}
	table := []schemamodel.Table{{StructName: "Event", Schema: "app", Name: "events"}}
	indexes := []schemamodel.Index{
		{StructName: "Event", Name: "by_a", Fields: []string{"n.a"}},
		{StructName: "Event", Name: "by_note", Fields: []string{"note"}},
	}
	whole := &schemamodel.Database{Tables: table, Indexes: indexes, Fields: []schemamodel.Field{
		{StructName: "Event", Name: "id"}, {StructName: "Event", Name: "n", Type: "Nested(a String, b UInt8)"}, {StructName: "Event", Name: "note"},
	}}
	parts := &schemamodel.Database{Tables: table, Indexes: indexes, Fields: []schemamodel.Field{
		{StructName: "Event", Name: "id"}, {StructName: "Event", Name: "n.a"}, {StructName: "Event", Name: "note"},
	}}

	current, _, err := atlasfilter.ExcludeDatabaseScopeReport(held, scope)
	c.Assert(err, qt.IsNil)
	desired, report, err := atlasfilter.ExcludeGeneratedScopeReport(whole, scope)
	c.Assert(err, qt.IsNil)
	desiredParts, _, err := atlasfilter.ExcludeGeneratedScopeReport(parts, scope)
	c.Assert(err, qt.IsNil)

	c.Assert(columnNames(current.Tables[0].Columns), qt.DeepEquals, []string{"id", "note"})
	c.Assert(indexNames(current.Indexes), qt.DeepEquals, []string{"by_note"})
	c.Assert(generatedFieldNames(desired.Fields), qt.DeepEquals, []string{"Event.id", "Event.note"})
	c.Assert(generatedIndexNames(desired.Indexes), qt.DeepEquals, []string{"by_note"})
	c.Assert(report.Unmatched, qt.HasLen, 0)
	c.Assert(generatedFieldNames(desiredParts.Fields), qt.DeepEquals, []string{"Event.id", "Event.note"})
}

// A selector of a column still counts as matched where another one takes out the
// table, also where the table has the column in parts.
func TestExclude_ANestedColumnOfAnExcludedTableIsMatched(t *testing.T) {
	c := qt.New(t)
	scope := atlasfilter.Scope{
		Dialect: platform.ClickHouse, Selections: ownerSelections(),
		Exclude: []string{"events", "events.n"}, DefaultSchema: "app",
	}
	held := &catalog.Database{Tables: []catalog.Table{{Schema: "app", Name: "events", Columns: []catalog.Column{{Name: "n.a"}}}}}
	declared := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Event", Schema: "app", Name: "events"}},
		Fields: []schemamodel.Field{{StructName: "Event", Name: "n.a"}},
	}

	_, heldReport, err := atlasfilter.ExcludeDatabaseScopeReport(held, scope)
	c.Assert(err, qt.IsNil)
	_, declaredReport, err := atlasfilter.ExcludeGeneratedScopeReport(declared, scope)
	c.Assert(err, qt.IsNil)

	c.Assert(heldReport.Unmatched, qt.HasLen, 0)
	c.Assert(declaredReport.Unmatched, qt.HasLen, 0)
}

// Another engine has no such columns, so a dot in a name means nothing there.
func TestExclude_ADottedColumnOfAnotherEngineStays(t *testing.T) {
	c := qt.New(t)
	held := &catalog.Database{Tables: []catalog.Table{{Schema: "app", Name: "events", Columns: []catalog.Column{{Name: "n"}, {Name: "n.a"}}}}}

	got, _, err := atlasfilter.ExcludeDatabaseScopeReport(held, atlasfilter.Scope{
		Dialect: platform.Postgres, Selections: ownerSelections(), Exclude: []string{"events.n"}, DefaultSchema: "app",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(columnNames(got.Tables[0].Columns), qt.DeepEquals, []string{"n.a"})
}

package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/selectext"
	"ptah.run/internal/atlasfilter"
)

// unreadViewDatabase is a read of SQL Server's dbo schema holding a table, a
// view it read, and two views it holds no definition of.
func unreadViewDatabase() *catalog.Database {
	return &catalog.Database{
		Schemas: []catalog.Schema{{Name: "dbo"}},
		Tables:  []catalog.Table{{Schema: "dbo", Name: "t", Columns: []catalog.Column{{Name: "id"}}}},
		Views:   []catalog.View{{Schema: "dbo", Name: "vr", Body: "SELECT id FROM dbo.t"}},
		UnreadViews: []catalog.UnreadView{
			{Schema: "dbo", Name: "ve", Reason: "it is created WITH ENCRYPTION, and the server answers no definition of it"},
			{Schema: "dbo", Name: "vh", Reason: "the connection lacks VIEW DEFINITION on it, so the server answers no definition of it"},
		},
	}
}

// TestScopeDatabase_UnreadViewsFollowTheSelection projects the read under
// each selection: a view the read holds no definition of leaves where a
// selector leaves out a view of its name, so the comparison's refusal does
// not reach it, and stays where nothing names it.
func TestScopeDatabase_UnreadViewsFollowTheSelection(t *testing.T) {
	tests := []struct {
		name  string
		scope atlasfilter.Scope
		want  []string
	}{
		{name: "an exclusion by name", scope: atlasfilter.Scope{Exclude: []string{"dbo.ve"}}, want: []string{"dbo.vh"}},
		{name: "an exclusion by pattern", scope: atlasfilter.Scope{Exclude: []string{"*.v*"}}, want: nil},
		{name: "an exclusion of views", scope: atlasfilter.Scope{Exclude: []string{"*[type=view]"}}, want: nil},
		{name: "an exclusion of another view", scope: atlasfilter.Scope{Exclude: []string{"dbo.vr"}}, want: []string{"dbo.ve", "dbo.vh"}},
		{name: "an exclusion of the schema", scope: atlasfilter.Scope{Exclude: []string{"dbo"}}, want: nil},
		{name: "an inclusion of one", scope: atlasfilter.Scope{Include: []string{"dbo.vh"}}, want: []string{"dbo.vh"}},
		{name: "an inclusion of the table", scope: atlasfilter.Scope{Include: []string{"dbo.t"}}, want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := test.scope
			scope.Selections, scope.DefaultSchema, scope.Dialect = ownerSelections(), "dbo", "sqlserver"

			got, err := atlasfilter.ScopeDatabase(unreadViewDatabase(), scope)

			c.Assert(err, qt.IsNil)
			c.Assert(unreadViewNames(got.UnreadViews), qt.DeepEquals, test.want)
		})
	}
}

func unreadViewNames(views []catalog.UnreadView) []string {
	var names []string
	for _, view := range views {
		names = append(names, view.QualifiedName())
	}
	return names
}

// viewChildrenDatabase is a read of dbo holding a table, a view it read with
// an index, and a view it holds no definition of with an INSTEAD OF trigger.
func viewChildrenDatabase() *catalog.Database {
	return &catalog.Database{
		Schemas:     []catalog.Schema{{Name: "dbo"}},
		Tables:      []catalog.Table{{Schema: "dbo", Name: "t", Columns: []catalog.Column{{Name: "id"}}}},
		Views:       []catalog.View{{Schema: "dbo", Name: "vr", Body: "SELECT id FROM dbo.t"}},
		UnreadViews: []catalog.UnreadView{{Schema: "dbo", Name: "vt", Reason: "it is created WITH ENCRYPTION"}},
		Indexes: []catalog.Index{
			{Schema: "dbo", TableName: "vr", Name: "ix_vr", Columns: []string{"id"}, IsUnique: true},
			{Schema: "dbo", TableName: "t", Name: "ix_t", Columns: []string{"id"}},
		},
		Triggers: []catalog.Trigger{
			{Schema: "dbo", Table: "vt", Name: "tr_vt"},
			{Schema: "dbo", Table: "t", Name: "tr_t"},
		},
	}
}

// TestScopeDatabase_ExcludedViewTakesItsChildren excludes a view, read or
// unread, and its indexes and triggers leave with it, as a table's do. Kept,
// the plan drops them: an index or a trigger the desired side cannot have.
func TestScopeDatabase_ExcludedViewTakesItsChildren(t *testing.T) {
	tests := []struct {
		name         string
		exclude      []string
		wantIndexes  []string
		wantTriggers []string
	}{
		{name: "the read view", exclude: []string{"dbo.vr"}, wantIndexes: []string{"ix_t"}, wantTriggers: []string{"tr_vt", "tr_t"}},
		{name: "the unread view", exclude: []string{"dbo.vt"}, wantIndexes: []string{"ix_vr", "ix_t"}, wantTriggers: []string{"tr_t"}},
		{name: "every view", exclude: []string{"*[type=view]"}, wantIndexes: []string{"ix_t"}, wantTriggers: []string{"tr_t"}},
		{name: "nothing about views", exclude: []string{"dbo.other"}, wantIndexes: []string{"ix_vr", "ix_t"},
			wantTriggers: []string{"tr_vt", "tr_t"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := atlasfilter.ScopeDatabase(viewChildrenDatabase(), atlasfilter.Scope{
				Exclude: test.exclude, Selections: ownerSelections(), DefaultSchema: "dbo", Dialect: "sqlserver",
			})

			c.Assert(err, qt.IsNil)
			c.Assert(indexNames(got.Indexes), qt.DeepEquals, test.wantIndexes)
			c.Assert(triggerNames(got.Triggers), qt.DeepEquals, test.wantTriggers)
		})
	}
}

// TestUnreadViewsKept_HappyPath answers the views a read holds no definition
// of that a selection keeps, as the projection of the whole read keeps them.
func TestUnreadViewsKept_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		scope atlasfilter.Scope
		want  []string
	}{
		{name: "no selection", scope: atlasfilter.Scope{}, want: []string{"dbo.ve", "dbo.vh"}},
		{name: "an exclusion by name", scope: atlasfilter.Scope{Exclude: []string{"dbo.ve"}}, want: []string{"dbo.vh"}},
		{name: "an exclusion of views", scope: atlasfilter.Scope{Exclude: []string{"*[type=view]"}}, want: nil},
		{name: "an exclusion of the schema", scope: atlasfilter.Scope{Exclude: []string{"dbo"}}, want: nil},
		{name: "an inclusion of one", scope: atlasfilter.Scope{Include: []string{"dbo.vh"}}, want: []string{"dbo.vh"}},
		{name: "an inclusion of the table", scope: atlasfilter.Scope{Include: []string{"dbo.t"}}, want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := test.scope
			scope.Selections, scope.DefaultSchema, scope.Dialect = ownerSelections(), "dbo", "sqlserver"

			got, err := atlasfilter.UnreadViewsKept(unreadViewDatabase(), scope)

			c.Assert(err, qt.IsNil)
			c.Assert(unreadViewNames(got), qt.DeepEquals, test.want)
		})
	}
}

// TestUnreadViewsKept_FailurePath reports a selection the projection refuses:
// one naming no owners' selections.
func TestUnreadViewsKept_FailurePath(t *testing.T) {
	c := qt.New(t)

	got, err := atlasfilter.UnreadViewsKept(unreadViewDatabase(), atlasfilter.Scope{Exclude: []string{"dbo.ve"}})

	c.Assert(err, qt.ErrorIs, selectext.ErrUnselected)
	c.Assert(got, qt.IsNil)
}

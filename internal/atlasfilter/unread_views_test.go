package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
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

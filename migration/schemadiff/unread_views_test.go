package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// unreadViewCurrent is a SQL Server read of dbo.t that found dbo.ve and holds
// no definition of it.
func unreadViewCurrent(unread ...catalog.UnreadView) *catalog.Database {
	return &catalog.Database{
		Tables:      []catalog.Table{{Name: "t", Schema: "dbo", Columns: []catalog.Column{{Name: "id", DataType: "int", IsPrimaryKey: true}}}},
		UnreadViews: unread,
	}
}

// unreadViewDesired declares dbo.t as the read describes it, and a view.
func unreadViewDesired(views ...schemamodel.View) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "t", Schema: "dbo", StructName: "T"}},
		Fields: []schemamodel.Field{{Name: "id", StructName: "T", Type: "int", Primary: true}},
		Views:  views,
	}
}

// TestCompareUnreadViews_FailurePath compares a read that holds a view it has
// no definition of, whether the desired schema declares the view or not. The
// comparison refuses it with the reader's reason, since it can tell neither
// whether the view matches nor what a plan would replace.
func TestCompareUnreadViews_FailurePath(t *testing.T) {
	encrypted := catalog.UnreadView{Schema: "dbo", Name: "ve", Reason: "it is created WITH ENCRYPTION, and the server answers no definition of it"}
	tests := []struct {
		name    string
		desired *schemamodel.Database
	}{
		{name: "an undeclared view", desired: unreadViewDesired()},
		{name: "a declared view", desired: unreadViewDesired(schemamodel.View{Name: "dbo.ve", Body: "SELECT id FROM dbo.t"})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDialect(c.Context(), test.desired, unreadViewCurrent(encrypted), "sqlserver",
				must.Must(builtin.New()))

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*view dbo\.ve: it is created WITH ENCRYPTION, and the server answers no definition of it; `+
				`a comparison cannot tell whether the view matches the desired schema, so exclude it from the run`)
			c.Assert(diff, qt.IsNil)
		})
	}
}

// TestCompareUnreadViews_HappyPath is the control: a read with no unread view
// compares, and plans nothing about a view it does not hold.
func TestCompareUnreadViews_HappyPath(t *testing.T) {
	c := qt.New(t)

	diff, err := schemadiff.CompareWithDialect(c.Context(), unreadViewDesired(), unreadViewCurrent(), "sqlserver", must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsRemoved, qt.HasLen, 0)
	c.Assert(diff.TablesAdded, qt.HasLen, 0)
}

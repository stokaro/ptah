package atlasschema

// White-box testing required: the policy check of the current side runs in
// the compat apply plan, which an engine test covers, and in the strict-mode
// PreflightApplyTarget. Strict mode refuses a SQL Server URL before it reads,
// and only the SQL Server reader fills catalog.Database.UnreadViews, so no
// exported path shows the strict preflight a read holding such a view. This
// asserts what both callers share: the policy judges the read without those
// views, which stay on the read for the comparison to refuse after the run's
// selection.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

func TestValidateCurrentApplySchema_LeavesUnreadViewsToTheComparison(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{
		Views:       []catalog.View{{Schema: "dbo", Name: "vr", Body: "SELECT 1 AS one"}},
		UnreadViews: []catalog.UnreadView{{Schema: "dbo", Name: "ve", Reason: "it is created WITH ENCRYPTION"}},
	}
	var judged *schemamodel.Database

	err := validateCurrentApplySchema(t.Context(), read, "sqlserver", func(database *schemamodel.Database) error {
		judged = database
		return nil
	}, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(judged.Views, qt.HasLen, 1)
	c.Assert(judged.Views[0].Name, qt.Equals, "dbo.vr")
	c.Assert(read.UnreadViews, qt.DeepEquals, []catalog.UnreadView{
		{Schema: "dbo", Name: "ve", Reason: "it is created WITH ENCRYPTION"},
	})
}

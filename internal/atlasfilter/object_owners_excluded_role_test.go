package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/atlasfilter"
)

// Excluding a role removes the role from the description, not the objects it
// owns. Their ownership rows stay so a view rebuild can give the view back to
// its owner and the plan records the owner it found (stokaro/ptah#7597).
func TestExcludeRoleKeepsTheOwnersOfItsObjects(t *testing.T) {
	for _, test := range []struct {
		name      string
		patterns  []string
		wantRoles []catalog.Role
		wantOwn   []catalog.ObjectOwner
	}{
		{
			name:      "the owning role is excluded",
			patterns:  []string{"reporting[type=role]"},
			wantRoles: []catalog.Role{{Name: "app"}},
			wantOwn: []catalog.ObjectOwner{
				{Kind: "view", Name: "order_report", Owner: "reporting"},
				{Kind: "materialized view", Name: "order_totals", Owner: "reporting"},
				{Kind: "table", Name: "orders", Owner: "reporting"},
			},
		},
		{
			name:      "an object is excluded",
			patterns:  []string{"order_report"},
			wantRoles: []catalog.Role{{Name: "reporting"}, {Name: "app"}},
			wantOwn: []catalog.ObjectOwner{
				{Kind: "materialized view", Name: "order_totals", Owner: "reporting"},
				{Kind: "table", Name: "orders", Owner: "reporting"},
			},
		},
		{
			name:      "the owning role and an object are excluded",
			patterns:  []string{"reporting[type=role]", "order_report"},
			wantRoles: []catalog.Role{{Name: "app"}},
			wantOwn: []catalog.ObjectOwner{
				{Kind: "materialized view", Name: "order_totals", Owner: "reporting"},
				{Kind: "table", Name: "orders", Owner: "reporting"},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			live := &catalog.Database{
				Views:    []catalog.View{{Name: "order_report"}},
				MatViews: []catalog.MaterializedView{{Name: "order_totals"}},
				Tables:   []catalog.Table{{Name: "orders"}},
				Roles:    []catalog.Role{{Name: "reporting"}, {Name: "app"}},
				ObjectOwners: []catalog.ObjectOwner{
					{Kind: "view", Name: "order_report", Owner: "reporting"},
					{Kind: "materialized view", Name: "order_totals", Owner: "reporting"},
					{Kind: "table", Name: "orders", Owner: "reporting"},
				},
			}

			read, report, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), live, test.patterns, "")

			c.Assert(err, qt.IsNil)
			c.Assert(read.Roles, qt.DeepEquals, test.wantRoles)
			c.Assert(read.ObjectOwners, qt.DeepEquals, test.wantOwn)
			c.Assert(report.Unmatched, qt.HasLen, 0)
		})
	}
}

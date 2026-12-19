package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/atlasfilter"
)

// An exclude selector that matches a role takes the role out of the
// description, so the description names no role it does not define. The
// objects the role owns stay in the description, and stay the role's: a plan
// that drops one and creates it again reads its owner in
// ObjectOwnersOutOfScope (stokaro/ptah#7597).

var (
	recentOwner = catalog.ObjectOwner{Kind: "view", Schema: "public", Name: "recent", Owner: "reporting"}
	draftsOwner = catalog.ObjectOwner{Kind: "view", Schema: "public", Name: "drafts", Owner: "app"}
	totalsOwner = catalog.ObjectOwner{Kind: "materialized view", Schema: "public", Name: "totals", Owner: "reporting"}
)

// ownedViews is a read of two views and a materialized view, two of which the
// role reporting owns.
func ownedViews() *catalog.Database {
	return &catalog.Database{
		Schemas:      []catalog.Schema{{Name: "public"}},
		Views:        []catalog.View{{Schema: "public", Name: "recent"}, {Schema: "public", Name: "drafts"}},
		MatViews:     []catalog.MaterializedView{{Schema: "public", Name: "totals"}},
		Roles:        []catalog.Role{{Name: "reporting"}, {Name: "app"}},
		ObjectOwners: []catalog.ObjectOwner{recentOwner, draftsOwner, totalsOwner},
	}
}

// excludeOwned is ownedViews, or held, scoped by exclude as `schema apply
// --exclude` scopes the read.
func excludeOwned(c *qt.C, held *catalog.Database, exclude ...string) *catalog.Database {
	c.Helper()
	return must.Must(atlasfilter.ScopeDatabase(held, atlasfilter.Scope{
		Selections: ownerSelections(), Dialect: platform.Postgres, DefaultSchema: "public", Exclude: exclude,
	}))
}

// TestScopeDatabase_KeepsTheOwnerOfAnExcludedRole_HappyPath excludes roles and
// views from ownedViews. A row whose role a selector matches leaves
// ObjectOwners for ObjectOwnersOutOfScope, and the role leaves Roles for
// RolesOutOfScope, since the server still holds it. A row whose object a
// selector matches leaves both lists, as the object leaves the description.
func TestScopeDatabase_KeepsTheOwnerOfAnExcludedRole_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		exclude    []string
		owners     []catalog.ObjectOwner
		outOfScope []catalog.ObjectOwner
		roles      []catalog.Role
		// rolesOutOfScope are the roles the selection took out.
		rolesOutOfScope []catalog.Role
	}{
		{
			name:    "the owning role by name",
			exclude: []string{"reporting[type=role]"},
			owners:  []catalog.ObjectOwner{draftsOwner}, outOfScope: []catalog.ObjectOwner{recentOwner, totalsOwner},
			roles: []catalog.Role{{Name: "app"}}, rolesOutOfScope: []catalog.Role{{Name: "reporting"}},
		},
		{
			name:    "every role",
			exclude: []string{"*[type=role]"},
			owners:  make([]catalog.ObjectOwner, 0), outOfScope: []catalog.ObjectOwner{recentOwner, draftsOwner, totalsOwner},
			roles: make([]catalog.Role, 0), rolesOutOfScope: []catalog.Role{{Name: "reporting"}, {Name: "app"}},
		},
		{
			name:    "the owning role and a view it owns",
			exclude: []string{"reporting[type=role]", "recent"},
			owners:  []catalog.ObjectOwner{draftsOwner}, outOfScope: []catalog.ObjectOwner{totalsOwner},
			roles: []catalog.Role{{Name: "app"}}, rolesOutOfScope: []catalog.Role{{Name: "reporting"}},
		},
		{
			name:    "a view alone",
			exclude: []string{"recent"},
			owners:  []catalog.ObjectOwner{draftsOwner, totalsOwner},
			roles:   []catalog.Role{{Name: "reporting"}, {Name: "app"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := excludeOwned(c, ownedViews(), test.exclude...)

			c.Assert(got.ObjectOwners, qt.DeepEquals, test.owners)
			c.Assert(got.ObjectOwnersOutOfScope, qt.DeepEquals, test.outOfScope)
			c.Assert(got.Roles, qt.DeepEquals, test.roles)
			c.Assert(got.RolesOutOfScope, qt.DeepEquals, test.rolesOutOfScope)
		})
	}
}

// TestScopeDatabase_DropsTheOwnerOfAnObjectInAnExcludedSchema_HappyPath reads a
// view in the schema audit beside ownedViews and excludes that schema. The
// view leaves with its schema, so its ownership row leaves both lists, whether
// its owner role is excluded too or not: a row kept out of scope would give
// the comparison an owner for a view the description no longer holds. The
// rows of the objects in public are filtered as without the schema selector.
func TestScopeDatabase_DropsTheOwnerOfAnObjectInAnExcludedSchema_HappyPath(t *testing.T) {
	auditOwner := catalog.ObjectOwner{Kind: "view", Schema: "audit", Name: "trail", Owner: "reporting"}
	tests := []struct {
		name       string
		exclude    []string
		owners     []catalog.ObjectOwner
		outOfScope []catalog.ObjectOwner
	}{
		{
			name:    "the schema",
			exclude: []string{"audit[type=schema]"},
			owners:  []catalog.ObjectOwner{recentOwner, draftsOwner, totalsOwner},
		},
		{
			name:    "the schema and the owning role",
			exclude: []string{"audit[type=schema]", "reporting[type=role]"},
			owners:  []catalog.ObjectOwner{draftsOwner}, outOfScope: []catalog.ObjectOwner{recentOwner, totalsOwner},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := ownedViews()
			read.Schemas = append(read.Schemas, catalog.Schema{Name: "audit"})
			read.Views = append(read.Views, catalog.View{Schema: "audit", Name: "trail"})
			read.ObjectOwners = append(read.ObjectOwners, auditOwner)

			got := excludeOwned(c, read, test.exclude...)

			c.Assert(got.Views, qt.HasLen, 2)
			c.Assert(got.ObjectOwners, qt.DeepEquals, test.owners)
			c.Assert(got.ObjectOwnersOutOfScope, qt.DeepEquals, test.outOfScope)
		})
	}
}

// TestScopeDatabase_KeepsWhatAnEarlierFilterMovedOutOfScope_HappyPath filters
// a read an exclusion of reporting already narrowed. The rows it moved out of
// scope stay while their objects do, after the rows this filter moves, and
// leave with an object this filter takes out.
func TestScopeDatabase_KeepsWhatAnEarlierFilterMovedOutOfScope_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		exclude    []string
		owners     []catalog.ObjectOwner
		outOfScope []catalog.ObjectOwner
	}{
		{
			name:    "another role",
			exclude: []string{"app[type=role]"},
			owners:  make([]catalog.ObjectOwner, 0), outOfScope: []catalog.ObjectOwner{recentOwner, totalsOwner, draftsOwner},
		},
		{
			name:    "a view the excluded role owns",
			exclude: []string{"recent"},
			owners:  []catalog.ObjectOwner{draftsOwner}, outOfScope: []catalog.ObjectOwner{totalsOwner},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			narrowed := excludeOwned(c, ownedViews(), "reporting[type=role]")

			got := excludeOwned(c, narrowed, test.exclude...)

			c.Assert(got.ObjectOwners, qt.DeepEquals, test.owners)
			c.Assert(got.ObjectOwnersOutOfScope, qt.DeepEquals, test.outOfScope)
			c.Assert(narrowed.ObjectOwnersOutOfScope, qt.DeepEquals, []catalog.ObjectOwner{recentOwner, totalsOwner})
		})
	}
}

// TestScopeDatabaseReport_AsksTheRoleOfAnOwnerOutOfScope_HappyPath filters a
// read an exclusion of reporting already narrowed, with the same selector. The
// read lists reporting in neither role list, as a PostgreSQL read leaves out
// the bootstrap superuser, so only the rows naming it say the database holds
// it. They are out of scope after the first filter, and the selector still
// names a role the database holds, so the report does not call it unmatched.
func TestScopeDatabaseReport_AsksTheRoleOfAnOwnerOutOfScope_HappyPath(t *testing.T) {
	c := qt.New(t)
	read := ownedViews()
	read.Roles = []catalog.Role{{Name: "app"}}
	narrowed := excludeOwned(c, read, "reporting[type=role]")

	_, report, err := atlasfilter.ScopeDatabaseReport(narrowed, atlasfilter.Scope{
		Selections: ownerSelections(), Dialect: platform.Postgres, DefaultSchema: "public", Exclude: []string{"reporting[type=role]"},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(narrowed.RolesOutOfScope, qt.IsNil)
	c.Assert(report.Unmatched, qt.IsNil)
}

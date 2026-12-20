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
		{
			name:    "a materialized view by its type",
			exclude: []string{"totals[type=materialized_view]"},
			owners:  []catalog.ObjectOwner{recentOwner, draftsOwner},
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

// TestScopeDatabase_DropsTheOwnerOfAnObjectInAnExcludedSchema_HappyPath reads
// the schema Audit and a view in it beside ownedViews, the ownership rows of
// both schemas, and the row of a publication, which has no schema, as a
// provider may report one. An object leaves with its schema, so its row leaves
// both lists, whether its owner role is excluded too or not: a row kept out of
// scope would give the comparison an owner for a view the description no
// longer holds. A schema's own row leaves with the schema, under each spelling
// the schema selector reads, and the row of an object with no schema stays
// when the default schema leaves.
func TestScopeDatabase_DropsTheOwnerOfAnObjectInAnExcludedSchema_HappyPath(t *testing.T) {
	trailOwner := catalog.ObjectOwner{Kind: "view", Schema: "Audit", Name: "trail", Owner: "reporting"}
	auditOwner := catalog.ObjectOwner{Kind: "schema", Name: "Audit", Owner: "app"}
	publicOwner := catalog.ObjectOwner{Kind: "schema", Name: "public", Owner: "app"}
	feedOwner := catalog.ObjectOwner{Kind: "publication", Name: "feed", Owner: "app"}
	tests := []struct {
		name    string
		exclude []string
		// views is how many views stay.
		views      int
		owners     []catalog.ObjectOwner
		outOfScope []catalog.ObjectOwner
	}{
		{
			name:    "the schema",
			exclude: []string{"Audit[type=schema]"}, views: 2,
			owners: []catalog.ObjectOwner{recentOwner, draftsOwner, totalsOwner, publicOwner, feedOwner},
		},
		{
			name:    "the schema by its quoted name",
			exclude: []string{`"Audit"[type=schema]`}, views: 2,
			owners: []catalog.ObjectOwner{recentOwner, draftsOwner, totalsOwner, publicOwner, feedOwner},
		},
		{
			name:    "the schema and the owning role",
			exclude: []string{"Audit[type=schema]", "reporting[type=role]"}, views: 2,
			owners: []catalog.ObjectOwner{draftsOwner, publicOwner, feedOwner}, outOfScope: []catalog.ObjectOwner{recentOwner, totalsOwner},
		},
		{
			name:    "the default schema",
			exclude: []string{"public[type=schema]"}, views: 1,
			owners: []catalog.ObjectOwner{auditOwner, trailOwner, feedOwner},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := ownedViews()
			read.Schemas = append(read.Schemas, catalog.Schema{Name: "Audit"})
			read.Views = append(read.Views, catalog.View{Schema: "Audit", Name: "trail"})
			read.ObjectOwners = append(read.ObjectOwners, publicOwner, auditOwner, trailOwner, feedOwner)

			got := excludeOwned(c, read, test.exclude...)

			c.Assert(got.Views, qt.HasLen, test.views)
			c.Assert(got.ObjectOwners, qt.DeepEquals, test.owners)
			c.Assert(got.ObjectOwnersOutOfScope, qt.DeepEquals, test.outOfScope)
		})
	}
}

// TestScopeDatabase_DropsTheOwnerOfATableAndItsSequence_HappyPath reads a
// table and the sequence its column owns, with their ownership rows. A row
// leaves with its object, whatever took the object out: the table by a type
// only a table answers to, and the sequence with the table its column belongs
// to. The table's row stays when only the sequence leaves.
func TestScopeDatabase_DropsTheOwnerOfATableAndItsSequence_HappyPath(t *testing.T) {
	ordersOwner := catalog.ObjectOwner{Kind: "table", Schema: "public", Name: "orders", Owner: "app"}
	sequenceOwner := catalog.ObjectOwner{Kind: "sequence", Schema: "public", Name: "orders_id_seq", Owner: "app"}
	tests := []struct {
		name    string
		exclude []string
		owners  []catalog.ObjectOwner
	}{
		{name: "the table by its type", exclude: []string{"orders[type=base_table]"}, owners: make([]catalog.ObjectOwner, 0)},
		{name: "the table", exclude: []string{"orders"}, owners: make([]catalog.ObjectOwner, 0)},
		{name: "the sequence alone", exclude: []string{"orders_id_seq"}, owners: []catalog.ObjectOwner{ordersOwner}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := &catalog.Database{
				Schemas:      []catalog.Schema{{Name: "public"}},
				Tables:       []catalog.Table{{Schema: "public", Name: "orders", Type: "BASE TABLE", Columns: []catalog.Column{{Name: "id"}}}},
				Sequences:    []catalog.Sequence{{Schema: "public", Name: "orders_id_seq", OwnedBy: "public.orders.id"}},
				ObjectOwners: []catalog.ObjectOwner{ordersOwner, sequenceOwner},
			}

			got := excludeOwned(c, read, test.exclude...)

			c.Assert(got.ObjectOwners, qt.DeepEquals, test.owners)
			c.Assert(got.ObjectOwnersOutOfScope, qt.IsNil)
		})
	}
}

// TestScopeDatabaseReport_DropsTheOwnerOfAnObjectOnlyItsRowNames_HappyPath
// reads ownership rows whose objects the read lists nowhere else: the
// materialized view totals, a view in the schema Audit, and the schema Quoted.
// A selector that names such an object in the object filter's terms takes the
// row out, and the report does not call the selector empty, even where an
// exclusion of the object's schema takes the row out too.
func TestScopeDatabaseReport_DropsTheOwnerOfAnObjectOnlyItsRowNames_HappyPath(t *testing.T) {
	ghostOwner := catalog.ObjectOwner{Kind: "view", Schema: "Audit", Name: "ghost", Owner: "app"}
	quotedOwner := catalog.ObjectOwner{Kind: "schema", Name: "Quoted", Owner: "app"}
	tests := []struct {
		name    string
		exclude []string
		owners  []catalog.ObjectOwner
	}{
		{
			name:    "a materialized view by its type",
			exclude: []string{"totals[type=materialized_view]"},
			owners:  []catalog.ObjectOwner{recentOwner, draftsOwner, ghostOwner, quotedOwner},
		},
		{
			name:    "a schema by its quoted name",
			exclude: []string{`"Quoted"[type=schema]`},
			owners:  []catalog.ObjectOwner{recentOwner, draftsOwner, totalsOwner, ghostOwner},
		},
		{
			name:    "a view in an excluded schema",
			exclude: []string{"Audit[type=schema]"},
			owners:  []catalog.ObjectOwner{recentOwner, draftsOwner, totalsOwner, quotedOwner},
		},
		{
			name:    "a view in an excluded schema, named too",
			exclude: []string{"Audit[type=schema]", "Audit.ghost[type=view]"},
			owners:  []catalog.ObjectOwner{recentOwner, draftsOwner, totalsOwner, quotedOwner},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := ownedViews()
			read.MatViews = nil
			read.Schemas = append(read.Schemas, catalog.Schema{Name: "Audit"})
			read.ObjectOwners = append(read.ObjectOwners, ghostOwner, quotedOwner)

			got, report, err := atlasfilter.ScopeDatabaseReport(read, atlasfilter.Scope{
				Selections: ownerSelections(), Dialect: platform.Postgres, DefaultSchema: "public", Exclude: test.exclude,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(got.ObjectOwners, qt.DeepEquals, test.owners)
			c.Assert(report.Unmatched, qt.IsNil)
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

// TestScopeDatabase_IncludeKeepsTheOwnersOfTheObjectsItKeeps_HappyPath reads
// ownedViews with the owner of totals already out of scope, beside the schema
// Audit and a view in it, a view the read holds no definition of, a table and
// the sequence its column owns, which a PostgreSQL read lists under the column
// and not among the sequences, a sequence of its own, the schemas' own
// ownership rows, and the row of a publication, which has no schema. An
// include selection keeps the row of an object it keeps and drops the row of
// one it leaves out, as an exclusion does. A row whose role the selection
// leaves out moves out of scope, after the rows an earlier filter moved there,
// and a row with no schema stays where no include selector narrows the
// selection.
func TestScopeDatabase_IncludeKeepsTheOwnersOfTheObjectsItKeeps_HappyPath(t *testing.T) {
	publicOwner := catalog.ObjectOwner{Kind: "schema", Name: "public", Owner: "app"}
	auditOwner := catalog.ObjectOwner{Kind: "schema", Name: "Audit", Owner: "app"}
	trailOwner := catalog.ObjectOwner{Kind: "view", Schema: "Audit", Name: "trail", Owner: "reporting"}
	ordersOwner := catalog.ObjectOwner{Kind: "table", Schema: "public", Name: "orders", Owner: "app"}
	sequenceOwner := catalog.ObjectOwner{Kind: "sequence", Schema: "public", Name: "orders_id_seq", Owner: "app"}
	feedOwner := catalog.ObjectOwner{Kind: "publication", Name: "feed", Owner: "app"}
	staleOwner := catalog.ObjectOwner{Kind: "view", Schema: "public", Name: "stale", Owner: "reporting"}
	invoiceOwner := catalog.ObjectOwner{Kind: "sequence", Schema: "public", Name: "invoice_seq", Owner: "app"}
	tests := []struct {
		name       string
		schemas    []string
		include    []string
		owners     []catalog.ObjectOwner
		outOfScope []catalog.ObjectOwner
	}{
		{
			name:    "a view and its owner",
			include: []string{"recent", "reporting[type=role]"},
			owners:  []catalog.ObjectOwner{recentOwner}, outOfScope: []catalog.ObjectOwner{publicOwner},
		},
		{
			name:    "a table and its owner",
			include: []string{"orders", "app[type=role]"},
			owners:  []catalog.ObjectOwner{publicOwner, ordersOwner, sequenceOwner},
		},
		{
			name:    "a view another role owns",
			include: []string{"trail", "app[type=role]"},
			owners:  []catalog.ObjectOwner{auditOwner}, outOfScope: []catalog.ObjectOwner{trailOwner},
		},
		{
			name:    "a view the read holds no definition of",
			include: []string{"stale", "reporting[type=role]"},
			owners:  []catalog.ObjectOwner{staleOwner},
		},
		{
			name:    "a sequence",
			include: []string{"invoice_seq", "app[type=role]"},
			owners:  []catalog.ObjectOwner{publicOwner, invoiceOwner},
		},
		{
			name:    "a materialized view whose owner is out of scope",
			include: []string{"totals", "reporting[type=role]"},
			owners:  make([]catalog.ObjectOwner, 0), outOfScope: []catalog.ObjectOwner{totalsOwner, publicOwner},
		},
		{
			name:    "a schema",
			schemas: []string{"Audit"},
			owners:  []catalog.ObjectOwner{auditOwner, trailOwner, feedOwner},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := ownedViews()
			read.Schemas = append(read.Schemas, catalog.Schema{Name: "Audit"})
			read.Views = append(read.Views, catalog.View{Schema: "Audit", Name: "trail"})
			read.UnreadViews = []catalog.UnreadView{{Schema: "public", Name: "stale"}}
			read.Tables = []catalog.Table{{Schema: "public", Name: "orders", Type: "BASE TABLE", Columns: []catalog.Column{{Name: "id", OwnedSequence: "orders_id_seq"}}}}
			read.Sequences = []catalog.Sequence{{Schema: "public", Name: "invoice_seq"}}
			read.ObjectOwners = []catalog.ObjectOwner{
				recentOwner, draftsOwner, publicOwner, auditOwner, trailOwner, ordersOwner, sequenceOwner, feedOwner, staleOwner, invoiceOwner,
			}
			read.ObjectOwnersOutOfScope = []catalog.ObjectOwner{totalsOwner}

			got := must.Must(atlasfilter.ScopeDatabase(read, atlasfilter.Scope{
				Selections: ownerSelections(), Dialect: platform.Postgres, DefaultSchema: "public", Schemas: test.schemas, Include: test.include,
			}))

			c.Assert(got.ObjectOwners, qt.DeepEquals, test.owners)
			c.Assert(got.ObjectOwnersOutOfScope, qt.DeepEquals, test.outOfScope)
		})
	}
}

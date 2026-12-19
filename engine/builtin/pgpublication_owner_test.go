package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/feature/pgpublication"
)

// heldPublication is a database holding feed as observed, read by the role
// applier, with roles described and outOfScope left out of the description.
func heldPublication(feed pgpublication.ObservedPublication, roles, outOfScope []catalog.Role) *catalog.Database {
	current := observedPublications(map[string]pgpublication.ObservedPublication{"feed": feed})
	current.ConnectedRole = "applier"
	current.Roles = roles
	current.RolesOutOfScope = outOfScope
	return current
}

// TestPublicationPlan_GivesARebuiltPublicationBack_HappyPath pins the owner a
// rebuild gives a publication. CREATE PUBLICATION gives it to the role that
// runs the plan, so a publication whose owner no declaration names goes back
// to the owner the read reported, whether that role is described, out of the
// description, or not read at all. A publication the connecting role owns
// needs no statement, and a declared owner is the one it receives. An owner
// the plan makes a superuser may keep a publication FOR ALL TABLES.
func TestPublicationPlan_GivesARebuiltPublicationBack_HappyPath(t *testing.T) {
	keeper := catalog.Role{Name: "keeper", Superuser: true}
	replicator := catalog.Role{Name: "replicator"}
	rebuiltEverything := []string{`DROP PUBLICATION "feed"`, `CREATE PUBLICATION "feed" FOR ALL TABLES`}
	rebuiltList := []string{`DROP PUBLICATION "feed"`, `CREATE PUBLICATION "feed" FOR TABLE ONLY "public"."orders"`}
	tests := []struct {
		name        string
		desired     string
		feed        pgpublication.ObservedPublication
		roles, left []catalog.Role
		want        []string
	}{
		{name: "a list made FOR ALL TABLES for a superuser", desired: "CREATE PUBLICATION feed FOR ALL TABLES;",
			feed: pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "keeper"}, roles: []catalog.Role{keeper},
			want: append(rebuiltEverything, `ALTER PUBLICATION "feed" OWNER TO "keeper"`)},
		{name: "FOR ALL TABLES made a list for a role that is not a superuser", desired: "CREATE PUBLICATION feed FOR TABLE orders;",
			feed: pgpublication.ObservedPublication{AllTables: true, Owner: "replicator"}, roles: []catalog.Role{replicator},
			want: append(rebuiltList, `ALTER PUBLICATION "feed" OWNER TO "replicator"`)},
		{name: "an owner out of the description", desired: "CREATE PUBLICATION feed FOR ALL TABLES;",
			feed: pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "keeper"}, left: []catalog.Role{keeper},
			want: append(rebuiltEverything, `ALTER PUBLICATION "feed" OWNER TO "keeper"`)},
		{name: "an owner whose attributes the read did not establish", desired: "CREATE PUBLICATION feed FOR ALL TABLES;",
			feed: pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "keeper"},
			left: []catalog.Role{{Name: "keeper", AttributesUnknown: true}},
			want: append(rebuiltEverything, `ALTER PUBLICATION "feed" OWNER TO "keeper"`)},
		{name: "an owner the read did not name", desired: "CREATE PUBLICATION feed FOR ALL TABLES;",
			feed: pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "keeper"},
			want: append(rebuiltEverything, `ALTER PUBLICATION "feed" OWNER TO "keeper"`)},
		{name: "an owner the plan makes a superuser", desired: "CREATE ROLE replicator SUPERUSER;\nCREATE PUBLICATION feed FOR ALL TABLES;",
			feed: pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "replicator"}, roles: []catalog.Role{replicator},
			want: append(rebuiltEverything, `ALTER PUBLICATION "feed" OWNER TO "replicator"`)},
		{name: "the role the plan connects as", desired: "CREATE PUBLICATION feed FOR ALL TABLES;",
			feed:  pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "applier"},
			roles: []catalog.Role{{Name: "applier"}}, want: rebuiltEverything},
		{name: "a declared owner", desired: "CREATE PUBLICATION feed FOR ALL TABLES;\nALTER PUBLICATION feed OWNER TO keeper;",
			feed:  pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "replicator"},
			roles: []catalog.Role{keeper, replicator}, want: append(rebuiltEverything, `ALTER PUBLICATION "feed" OWNER TO "keeper"`)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			script, err := planPublications(c, declaredPublications(c, test.desired), heldPublication(test.feed, test.roles, test.left),
				capability.Postgres16())
			c.Assert(err, qt.IsNil)
			c.Assert(publicationStatements(script), qt.DeepEquals, test.want, qt.Commentf("%s", script))
		})
	}
}

// TestPublicationPlan_GivesARebuiltPublicationBack_FailurePath pins the
// rebuilds refused because the owner the publication goes back to is not a
// superuser, which PostgreSQL requires of the owner of a publication FOR ALL
// TABLES or FOR TABLES IN SCHEMA: as the read describes the role, as it
// describes a role out of its description, and as the plan's own role change
// leaves it.
func TestPublicationPlan_GivesARebuiltPublicationBack_FailurePath(t *testing.T) {
	replicator := catalog.Role{Name: "replicator"}
	tests := []struct {
		name        string
		desired     string
		feed        pgpublication.ObservedPublication
		roles, left []catalog.Role
		wantErr     string
	}{
		{name: "a list made FOR ALL TABLES", desired: "CREATE PUBLICATION feed FOR ALL TABLES;",
			feed: pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "replicator"}, roles: []catalog.Role{replicator},
			wantErr: `(?s).*publication "feed": the plan drops it and creates it again FOR ALL TABLES, and its owner "replicator" is not a superuser.*`},
		{name: "FOR ALL TABLES made FOR TABLES IN SCHEMA", desired: "CREATE PUBLICATION feed FOR TABLES IN SCHEMA audit;",
			feed: pgpublication.ObservedPublication{AllTables: true, Owner: "replicator"}, roles: []catalog.Role{replicator},
			wantErr: `(?s).*publication "feed": the plan drops it and creates it again FOR TABLES IN SCHEMA, and its owner "replicator" is not a superuser.*`},
		{name: "an owner out of the description", desired: "CREATE PUBLICATION feed FOR ALL TABLES;",
			feed: pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "replicator"}, left: []catalog.Role{replicator},
			wantErr: `(?s).*publication "feed": the plan drops it and creates it again FOR ALL TABLES, and its owner "replicator" is not a superuser.*`},
		{name: "an owner the plan stops being a superuser", desired: "CREATE ROLE keeper;\nCREATE PUBLICATION feed FOR ALL TABLES;",
			feed:    pgpublication.ObservedPublication{Tables: []pgpublication.Member{orders}, Owner: "keeper"},
			roles:   []catalog.Role{{Name: "keeper", Superuser: true}},
			wantErr: `(?s).*publication "feed": the plan drops it and creates it again FOR ALL TABLES, and its owner "keeper" is not a superuser.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			script, err := planPublications(c, declaredPublications(c, test.desired), heldPublication(test.feed, test.roles, test.left),
				capability.Postgres16())
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(script, qt.Equals, "")
		})
	}
}

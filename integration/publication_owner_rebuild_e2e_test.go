//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A change between FOR ALL TABLES and a list of tables drops a publication and
// creates it again, and CREATE PUBLICATION gives the publication to the role
// that runs it. A subscriber connects as a role the publication's owner
// decides nothing about, but the owner is who may alter or drop the
// publication, so a rebuild that left it with the role applying the plan would
// hand it over without a word in the plan (stokaro/ptah#7601).

// rebuiltPublicationTarget is a [publicationTarget] that also holds
// {superowner}, a superuser role that does not log in.
type rebuiltPublicationTarget struct {
	publicationTarget
	superowner string
}

// newRebuiltPublicationTarget creates {superowner} and then the target, and
// runs held there with every placeholder expanded.
func newRebuiltPublicationTarget(c *qt.C, held string) rebuiltPublicationTarget {
	c.Helper()
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, dbtarget.URL(c, dbtarget.PostgreSQL)))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	superowner := fmt.Sprintf("ptah_pub_superowner_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(c.Context(), "CREATE ROLE "+quoteE2EIdent(superowner)+" SUPERUSER NOLOGIN")
	c.Assert(err, qt.IsNil)
	// Registered before the target's, so it runs after the database that
	// holds the role's publication is gone.
	c.Cleanup(func() {
		_, err := admin.ExecContext(context.Background(), "DROP ROLE "+quoteE2EIdent(superowner))
		c.Check(err, qt.IsNil)
	})
	return rebuiltPublicationTarget{
		publicationTarget: newPublicationTarget(c, strings.ReplaceAll(held, "{superowner}", superowner)),
		superowner:        superowner,
	}
}

// expand is text with {superowner}, {replicator} and {admin} replaced.
func (t rebuiltPublicationTarget) expand(text string) string {
	return t.publicationTarget.expand(strings.ReplaceAll(text, "{superowner}", t.superowner))
}

// want is each line of want expanded.
func (t rebuiltPublicationTarget) want(want ...string) []string {
	expanded := make([]string, len(want))
	for i, line := range want {
		expanded[i] = t.expand(line)
	}
	return expanded
}

// feedOwner reads back the owner of the publication feed.
func (t rebuiltPublicationTarget) feedOwner(c *qt.C) string {
	c.Helper()
	var owner string
	c.Assert(t.db.QueryRowContext(c.Context(), "SELECT pg_get_userbyid(pubowner) FROM pg_publication WHERE pubname = 'feed'").Scan(&owner), qt.IsNil)
	return owner
}

// TestSchemaApplyKeepsTheOwnerOfARebuiltPublicationE2E applies a change
// between FOR ALL TABLES, FOR TABLES IN SCHEMA and a list of tables to a
// publication a role other than the applying one owns, where the schema
// declares no owner. The publication is dropped and created again, and
// pg_publication.pubowner names the owner read before the plan. The applying
// role is a superuser, which PostgreSQL requires to create FOR ALL TABLES or
// FOR TABLES IN SCHEMA, and a superuser may give either form to a role that is
// not one, so {replicator} keeps every form. An exclude selector that matches
// the owner role keeps Ptah from managing the role, and the publication still
// goes back to it.
func TestSchemaApplyKeepsTheOwnerOfARebuiltPublicationE2E(t *testing.T) {
	tests := []struct {
		name, held, declared, owner string
		extra                       []string
		want                        []string
	}{
		{
			name:     "a list made FOR ALL TABLES",
			held:     "CREATE PUBLICATION feed FOR TABLE orders;\nALTER PUBLICATION feed OWNER TO {superowner};\n",
			declared: "CREATE PUBLICATION feed FOR ALL TABLES;\n",
			owner:    "{superowner}",
			want:     []string{"feed all=true publish=insert,update,delete,truncate root=false owner={superowner}"},
		},
		{
			name:     "FOR ALL TABLES made a list",
			held:     "CREATE PUBLICATION feed FOR ALL TABLES;\nALTER PUBLICATION feed OWNER TO {superowner};\n",
			declared: "CREATE PUBLICATION feed FOR TABLE orders;\n",
			owner:    "{superowner}",
			want: []string{
				"feed all=false publish=insert,update,delete,truncate root=false owner={superowner}",
				"feed table public.orders",
			},
		},
		{
			name:     "a list made FOR ALL TABLES, owned by a role that is not a superuser",
			held:     "CREATE PUBLICATION feed FOR TABLE orders;\nALTER PUBLICATION feed OWNER TO {replicator};\n",
			declared: "CREATE PUBLICATION feed FOR ALL TABLES;\n",
			owner:    "{replicator}",
			want:     []string{"feed all=true publish=insert,update,delete,truncate root=false owner={replicator}"},
		},
		{
			name:     "FOR ALL TABLES made FOR TABLES IN SCHEMA, owned by a role that is not a superuser",
			held:     "CREATE PUBLICATION feed FOR ALL TABLES;\nALTER PUBLICATION feed OWNER TO {replicator};\n",
			declared: "CREATE PUBLICATION feed FOR TABLES IN SCHEMA audit;\n",
			owner:    "{replicator}",
			want: []string{
				"feed all=false publish=insert,update,delete,truncate root=false owner={replicator}",
				"feed schema audit",
			},
		},
		{
			name:     "FOR ALL TABLES made a list, owned by a role that is not a superuser",
			held:     "CREATE PUBLICATION feed FOR ALL TABLES;\nALTER PUBLICATION feed OWNER TO {replicator};\n",
			declared: "CREATE PUBLICATION feed FOR TABLE orders;\n",
			owner:    "{replicator}",
			want: []string{
				"feed all=false publish=insert,update,delete,truncate root=false owner={replicator}",
				"feed table public.orders",
			},
		},
		{
			name:     "an exclude selector that matches the owner role",
			held:     "CREATE PUBLICATION feed FOR TABLE orders;\nALTER PUBLICATION feed OWNER TO {superowner};\n",
			declared: "CREATE PUBLICATION feed FOR ALL TABLES;\n",
			owner:    "{superowner}",
			extra:    []string{"--exclude", "{superowner}[type=role]"},
			want:     []string{"feed all=true publish=insert,update,delete,truncate root=false owner={superowner}"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := newRebuiltPublicationTarget(c, test.held)
			schema := target.schemaFile(c, test.declared)
			before := target.publicationIDs(c)
			owner := target.feedOwner(c)
			extra := make([]string, len(test.extra))
			for i, argument := range test.extra {
				extra[i] = target.expand(argument)
			}

			applied := runPtahIn(c, slices.Concat([]string{"schema", "apply", "--db-url", target.url, "--auto-approve", "--schema-file", schema}, extra)...)

			assertRunExited(c, applied, 0)
			c.Assert(owner, qt.Equals, target.expand(test.owner))
			c.Assert(target.feedOwner(c), qt.Equals, owner, qt.Commentf("%s", applied.Stdout))
			c.Assert(target.publications(c), qt.DeepEquals, target.want(test.want...), qt.Commentf("%s", applied.Stdout))
			c.Assert(target.publicationIDs(c), qt.Not(qt.DeepEquals), before)
		})
	}
}

// TestSchemaApplyGivesAPublicationToAnOwnerBesideANamesakeTableE2E applies a
// declared owner to the publication feed as {applier}, a role that is not a
// superuser and so is not exempt from the server's checks on a new owner. The
// database also holds a table named feed, in public, where {keeper} holds no
// CREATE privilege. A publication belongs to the database, and the server
// requires its new owner to hold CREATE there, which {keeper} does: the check
// before the plan runs reads the publication from pg_publication, not the
// table of the same name, and the apply gives the publication to {keeper}.
func TestSchemaApplyGivesAPublicationToAnOwnerBesideANamesakeTableE2E(t *testing.T) {
	c := qt.New(t)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, dbtarget.URL(c, dbtarget.PostgreSQL)))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	suffix := time.Now().UnixNano()
	applier, keeper := fmt.Sprintf("ptah_pub_applier_%d", suffix), fmt.Sprintf("ptah_pub_keeper_%d", suffix)
	for _, statement := range []string{
		"CREATE ROLE " + quoteE2EIdent(applier) + " LOGIN PASSWORD '" + connectingRolePassword + "'",
		"CREATE ROLE " + quoteE2EIdent(keeper) + " NOLOGIN",
		"GRANT " + quoteE2EIdent(keeper) + " TO " + quoteE2EIdent(applier),
	} {
		_, err = admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	// Registered before the database, so it runs after the database that
	// holds the roles' objects and grants is gone.
	c.Cleanup(func() {
		_, err := admin.ExecContext(context.Background(), "DROP ROLE "+quoteE2EIdent(applier)+", "+quoteE2EIdent(keeper))
		c.Check(err, qt.IsNil)
	})
	scratch := postgresScratchDevURL(c, "ptah_publication_namesake")
	database := quoteE2EIdent(databaseNameOf(c, scratch))
	execPostgresFamilySQL(c, c.Context(), scratch, "GRANT CREATE ON DATABASE "+database+" TO "+quoteE2EIdent(applier)+", "+quoteE2EIdent(keeper)+";\n"+
		"GRANT USAGE, CREATE ON SCHEMA public TO "+quoteE2EIdent(applier)+";\n")
	parsed, err := url.Parse(scratch)
	c.Assert(err, qt.IsNil)
	parsed.User = url.UserPassword(applier, connectingRolePassword)
	address := parsed.String()
	tables := "CREATE TABLE orders (id integer PRIMARY KEY);\nCREATE TABLE feed (id integer PRIMARY KEY);\n"
	execPostgresFamilySQL(c, c.Context(), address, tables+"CREATE PUBLICATION feed FOR TABLE orders;\n")
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, scratch))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	owner := func() []string {
		return queryStrings(c, db, "SELECT pg_get_userbyid(pubowner) FROM pg_publication WHERE pubname = 'feed'")
	}
	held := owner()
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(tables+"CREATE PUBLICATION feed FOR TABLE orders;\nALTER PUBLICATION feed OWNER TO "+quoteE2EIdent(keeper)+";\n"), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", address, "--auto-approve", "--schema-file", schema)

	assertRunExited(c, applied, 0)
	c.Assert(held, qt.DeepEquals, []string{applier})
	c.Assert(owner(), qt.DeepEquals, []string{keeper}, qt.Commentf("%s", applied.Stdout))
}

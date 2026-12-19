//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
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

// demotedReplicatorOwnsEverything holds feed FOR ALL TABLES, owned by
// {replicator}, which is not a superuser: PostgreSQL checks the owner of such
// a publication only when it is given one, so the role is a superuser for the
// transfer alone.
const demotedReplicatorOwnsEverything = `CREATE PUBLICATION feed FOR ALL TABLES;
ALTER ROLE {replicator} SUPERUSER;
ALTER PUBLICATION feed OWNER TO {replicator};
ALTER ROLE {replicator} NOSUPERUSER;
`

// TestSchemaApplyKeepsTheOwnerOfARebuiltPublicationE2E applies a change
// between FOR ALL TABLES and a list of tables to a publication a role other
// than the applying one owns, where the schema declares no owner. The
// publication is dropped and created again, and pg_publication.pubowner names
// the owner it had before the plan. An exclude selector that matches the
// owner role keeps Ptah from managing the role, and the publication still
// goes back to it.
func TestSchemaApplyKeepsTheOwnerOfARebuiltPublicationE2E(t *testing.T) {
	tests := []struct {
		name, held, declared string
		extra                []string
		want                 []string
	}{
		{
			name:     "a list made FOR ALL TABLES",
			held:     "CREATE PUBLICATION feed FOR TABLE orders;\nALTER PUBLICATION feed OWNER TO {superowner};\n",
			declared: "CREATE PUBLICATION feed FOR ALL TABLES;\n",
			want:     []string{"feed all=true publish=insert,update,delete,truncate root=false owner={superowner}"},
		},
		{
			name:     "FOR ALL TABLES made a list",
			held:     "CREATE PUBLICATION feed FOR ALL TABLES;\nALTER PUBLICATION feed OWNER TO {superowner};\n",
			declared: "CREATE PUBLICATION feed FOR TABLE orders;\n",
			want: []string{
				"feed all=false publish=insert,update,delete,truncate root=false owner={superowner}",
				"feed table public.orders",
			},
		},
		{
			name:     "FOR ALL TABLES made a list, owned by a role that is not a superuser",
			held:     demotedReplicatorOwnsEverything,
			declared: "CREATE PUBLICATION feed FOR TABLE orders;\n",
			want: []string{
				"feed all=false publish=insert,update,delete,truncate root=false owner={replicator}",
				"feed table public.orders",
			},
		},
		{
			name:     "an exclude selector that matches the owner role",
			held:     "CREATE PUBLICATION feed FOR TABLE orders;\nALTER PUBLICATION feed OWNER TO {superowner};\n",
			declared: "CREATE PUBLICATION feed FOR ALL TABLES;\n",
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
			extra := make([]string, len(test.extra))
			for i, argument := range test.extra {
				extra[i] = target.expand(argument)
			}

			applied := runPtahIn(c, slices.Concat([]string{"schema", "apply", "--db-url", target.url, "--auto-approve", "--schema-file", schema}, extra)...)

			assertRunExited(c, applied, 0)
			c.Assert(target.publications(c), qt.DeepEquals, target.want(test.want...), qt.Commentf("%s", applied.Stdout))
			c.Assert(target.publicationIDs(c), qt.Not(qt.DeepEquals), before)
		})
	}
}

// TestSchemaApplyRefusesToRebuildAPublicationItsOwnerCannotKeepE2E applies a
// rebuild into FOR ALL TABLES or FOR TABLES IN SCHEMA of a publication owned
// by a role the read reports is not a superuser, which PostgreSQL requires of
// the owner of either. Giving the publication back would fail at the server,
// and keeping it with the applying role would hand it over in silence, so the
// plan is refused before any statement runs: the publication keeps its oid,
// its tables and its owner, and the refusal names the publication and the
// owner.
func TestSchemaApplyRefusesToRebuildAPublicationItsOwnerCannotKeepE2E(t *testing.T) {
	tests := []struct {
		name, held, declared string
		want                 []string
	}{
		{
			name:     "a list made FOR ALL TABLES",
			held:     "CREATE PUBLICATION feed FOR TABLE orders;\nALTER PUBLICATION feed OWNER TO {replicator};\n",
			declared: "CREATE PUBLICATION feed FOR ALL TABLES;\n",
			want: []string{
				"feed all=false publish=insert,update,delete,truncate root=false owner={replicator}",
				"feed table public.orders",
			},
		},
		{
			name:     "FOR ALL TABLES made FOR TABLES IN SCHEMA",
			held:     demotedReplicatorOwnsEverything,
			declared: "CREATE PUBLICATION feed FOR TABLES IN SCHEMA audit;\n",
			want:     []string{"feed all=true publish=insert,update,delete,truncate root=false owner={replicator}"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := newRebuiltPublicationTarget(c, test.held)
			schema := target.schemaFile(c, test.declared)
			before := target.publicationIDs(c)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target.url, "--auto-approve", "--schema-file", schema)

			assertRunExited(c, applied, 2)
			c.Assert(applied.Stderr, qt.Contains, target.expand(`publication "feed"`))
			c.Assert(applied.Stderr, qt.Contains, target.expand(`"{replicator}" is not a superuser`))
			c.Assert(target.publications(c), qt.DeepEquals, target.want(test.want...))
			c.Assert(target.publicationIDs(c), qt.DeepEquals, before)
		})
	}
}

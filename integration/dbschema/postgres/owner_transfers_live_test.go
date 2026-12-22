//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/dbschema/postgres"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/objectowner"
)

// TestRelation_LiveFindsAPublicationByANameTooLongToStore creates a
// publication under a name longer than the server's identifier length, which
// the server cuts as it stores the name: after the last whole character that
// fits, so a two-byte letter that crosses the limit is dropped whole. A
// statement that names the publication as written still finds it, owned by
// the role that created it, so a refusal message reads that role as the owner.
func TestRelation_LiveFindsAPublicationByANameTooLongToStore(t *testing.T) {
	tests := []struct {
		name        string
		publication string
	}{
		{name: "ASCII", publication: "pub_" + strings.Repeat("a", 70)},
		{name: "a letter across the limit", publication: "pub_" + strings.Repeat("a", 58) + "éé"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			liveDatabase := newPostgresWriterLiveDatabase(c, ctx, requirePostgresWriterFamilyLiveURL(c, dbtarget.PostgreSQL))
			c.Cleanup(liveDatabase.cleanup)
			written := pgx.Identifier{test.publication}.Sanitize()
			_, err := liveDatabase.db.ExecContext(ctx, "CREATE PUBLICATION "+written)
			c.Assert(err, qt.IsNil)
			var owner string
			c.Assert(liveDatabase.db.QueryRowContext(ctx, `SELECT current_user`).Scan(&owner), qt.IsNil)

			got, err := postgres.NewPostgreSQLWriter(liveDatabase.db, "public").Relation(ctx, descriptor.OwnerKindPublication, written, owner)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, objectowner.Relation{Owner: owner})
		})
	}
}

//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/dbschema"
	"ptah.run/internal/dbschema/postgres"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/lintbaseline"
)

// listedWithTypes is what a PostgreSQL read lists in full when it described
// every user-defined type, and listedWithoutTypes what it lists when it did not.
var (
	listedWithTypes = []lintext.BaselineObjectKind{
		lintext.BaselineType, lintext.BaselineView, lintext.BaselineMaterializedView, lintext.BaselineTrigger, lintext.BaselineSequence,
	}
	listedWithoutTypes = []lintext.BaselineObjectKind{
		lintext.BaselineView, lintext.BaselineMaterializedView, lintext.BaselineTrigger, lintext.BaselineSequence,
	}
)

// The migration linter shows a type absent only where the read that holds its
// starting state described every user-defined type. The database holds a
// domain, a composite type and a range type. Each row reads it with the real
// reader as it reads a server without pg_depend, which skips the user-type
// read, holding one type family. For each family the read missed, the listing
// leaves types out, so a DROP TYPE IF EXISTS of a type the read never saw is
// judged as the drop of a type that is there, not as a statement that drops
// nothing. The reader records a missed range type on the type owner's coverage
// and a missed domain or composite type as a common not-described record, so
// the range row proves the listing reads the owner's record. A read without
// pg_depend on a server holding no type family missed nothing, and its listing
// keeps types.
func TestLintListsTypesOnlyWhereTheReadDescribedThem_Live(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	setup := qt.New(t)
	liveDatabase := newPostgresWriterLiveDatabase(setup, ctx, requirePostgresWriterFamilyLiveURL(setup, dbtarget.PostgreSQL))
	defer liveDatabase.cleanup()
	_, err := liveDatabase.db.ExecContext(ctx, `CREATE DOMAIN quantity AS integer;
CREATE TYPE pair AS (a integer, b integer);
CREATE TYPE span AS RANGE (SUBTYPE = numeric)`)
	setup.Assert(err, qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(ctx, engineURLFor(setup, dbtarget.PostgreSQL, liveDatabase.name))
	setup.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	server := conn.Info().Capabilities

	for _, row := range []struct {
		name                                             string
		catalogDependencies, domains, composites, ranges bool
		want                                             []lintext.BaselineObjectKind
	}{
		{name: "pg_depend, every type family", catalogDependencies: true, domains: true, composites: true, ranges: true, want: listedWithTypes},
		{name: "no pg_depend, domains", domains: true, want: listedWithoutTypes},
		{name: "no pg_depend, composite types", composites: true, want: listedWithoutTypes},
		{name: "no pg_depend, range types", ranges: true, want: listedWithoutTypes},
		{name: "no pg_depend, no type family", want: listedWithTypes},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			caps := server.
				With(capability.CatalogDependencies, row.catalogDependencies).
				With(capability.DomainTypes, row.domains).
				With(capability.CompositeTypes, row.composites).
				With(capability.RangeTypes, row.ranges)
			schema, err := postgres.NewPostgreSQLReaderWithCapabilities(liveDatabase.db, "public", caps).ReadSchemaContext(ctx)
			c.Assert(err, qt.IsNil)
			c.Assert(lintbaseline.ListedObjects(schema, platform.Postgres), qt.DeepEquals, row.want)
		})
	}
}

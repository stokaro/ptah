//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/lintbaseline"
)

// The migration linter shows a type absent only where the read that holds its
// starting state described every user-defined type. The database holds a
// domain, a composite type and a range type, and a read of it describes all
// three, so the listing keeps types. A read that missed one family is the unit
// tests' subject, in internal/lintbaseline.
func TestLintListsTypesWhereTheReadDescribedThem_Live(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	liveDatabase := newPostgresWriterLiveDatabase(c, ctx, requirePostgresWriterFamilyLiveURL(c, dbtarget.PostgreSQL))
	defer liveDatabase.cleanup()
	_, err := liveDatabase.db.ExecContext(ctx, `CREATE DOMAIN quantity AS integer;
CREATE TYPE pair AS (a integer, b integer);
CREATE TYPE span AS RANGE (SUBTYPE = numeric)`)
	c.Assert(err, qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(ctx, engineURLFor(c, dbtarget.PostgreSQL, liveDatabase.name))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	schema, err := conn.Reader().ReadSchemaContext(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(lintbaseline.ListedObjects(schema, platform.Postgres), qt.DeepEquals, []lintext.BaselineObjectKind{
		lintext.BaselineType, lintext.BaselineView, lintext.BaselineMaterializedView, lintext.BaselineTrigger, lintext.BaselineSequence,
	})
}

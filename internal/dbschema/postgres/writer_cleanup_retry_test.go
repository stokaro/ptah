package postgres_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
)

// catalogChanged is the error YugabyteDB 2026.1.2 answers a statement with
// when another session changed the catalog under it.
var catalogChanged = &pgconn.PgError{
	Severity: "ERROR",
	Code:     "40001",
	Message:  "The catalog snapshot used for this transaction has been invalidated: expected: 9, got: 7: MISMATCHED_SCHEMA",
}

// failingSchemaRead answers through realm, but fails its read of the user
// schemas with fail the first times it is asked, and counts the attempts the
// cleanup made by the times it asked for the server's version.
type failingSchemaRead struct {
	realm    *postgresRealmQuery
	fail     error
	times    int
	attempts int
}

func (f *failingSchemaRead) query(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	f.attempts += strings.Count(query, "SELECT version()")
	if f.times > 0 && strings.Contains(query, "ORDER BY n.nspname") {
		f.times--
		return dbtest.QueryResult{}, f.fail
	}
	return f.realm.query(query, args)
}

// newFailingRealm is a realm cleanup of a server reporting version, whose
// first times reads of the user schemas fail with fail.
func newFailingRealm(version string, fail error, times int) *failingSchemaRead {
	realm := newPostgresRealmMetadataQuery()
	realm.version = version
	return &failingSchemaRead{realm: realm, fail: fail, times: times}
}

// yugabyteVersion is what YugabyteDB 2026.1.2 answers SELECT version() with.
const yugabyteVersion = "PostgreSQL 15.12-YB-2026.1.2.0-b0"

// A YugabyteDB realm cleanup whose catalog read fails with SQLSTATE 40001
// runs again from its first read after a wait, and finishes. The time is the
// bubble's, so the wait is measured without being spent.
func TestWriterDropDatabaseRealm_RetriesASerializationFailureOnYugabyteDBHappyPath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := qt.New(t)
		fake := newFailingRealm(yugabyteVersion, catalogChanged, 2)
		db := dbtest.OpenWithExec(t, fake.query, nil)
		writer := postgres.NewPostgreSQLWriter(db.SQL, "public")
		start := time.Now()

		err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

		c.Assert(err, qt.IsNil)
		c.Assert(fake.attempts, qt.Equals, 3)
		c.Assert(time.Since(start), qt.Equals, 300*time.Millisecond)
		c.Assert(db.BeginCount(), qt.Equals, 0)
	})
}

func TestWriterDropDatabaseRealm_RetriesASerializationFailureOnYugabyteDBFailurePath(t *testing.T) {
	t.Run("PostgreSQL holds the cleanup in a transaction and does not retry it", func(t *testing.T) {
		c := qt.New(t)
		fake := newFailingRealm("PostgreSQL 18.0", catalogChanged, 1)
		db := dbtest.OpenWithExec(t, fake.query, nil)
		writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

		err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

		c.Assert(err, qt.ErrorAs, new(*pgconn.PgError))
		c.Assert(err, qt.ErrorMatches, `failed to query PostgreSQL user schemas: .*MISMATCHED_SCHEMA.*`)
		c.Assert(fake.attempts, qt.Equals, 1)
		c.Assert(db.RollbackCount(), qt.Equals, 1)
	})
	t.Run("another failure is not retried", func(t *testing.T) {
		c := qt.New(t)
		refused := errors.New("permission denied for schema audit")
		fake := newFailingRealm(yugabyteVersion, refused, 1)
		db := dbtest.OpenWithExec(t, fake.query, nil)
		writer := postgres.NewPostgreSQLWriter(db.SQL, "public")

		err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

		c.Assert(err, qt.ErrorIs, refused)
		c.Assert(fake.attempts, qt.Equals, 1)
	})
	t.Run("a catalog that changes under every attempt", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := qt.New(t)
			fake := newFailingRealm(yugabyteVersion, catalogChanged, 10)
			db := dbtest.OpenWithExec(t, fake.query, nil)
			writer := postgres.NewPostgreSQLWriter(db.SQL, "public")
			start := time.Now()

			err := writer.DropDatabaseRealmKeeping(t.Context(), dbreset.Kept{Server: dbreset.OwnedServer})

			c.Assert(err, qt.ErrorAs, new(*pgconn.PgError))
			c.Assert(err, qt.ErrorMatches, `(?s).*MISMATCHED_SCHEMA.*; another session changed the catalog under each of 5 attempts`)
			c.Assert(fake.attempts, qt.Equals, 5)
			c.Assert(time.Since(start), qt.Equals, 1500*time.Millisecond)
		})
	})
	t.Run("a context that ends during the wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := qt.New(t)
			fake := newFailingRealm(yugabyteVersion, catalogChanged, 10)
			db := dbtest.OpenWithExec(t, fake.query, nil)
			writer := postgres.NewPostgreSQLWriter(db.SQL, "public")
			ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
			defer cancel()

			err := writer.DropDatabaseRealmKeeping(ctx, dbreset.Kept{Server: dbreset.OwnedServer})

			c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
			c.Assert(err, qt.ErrorAs, new(*pgconn.PgError))
			c.Assert(fake.attempts, qt.Equals, 2)
		})
	})
}

package postgres_test

import (
	"database/sql/driver"
	"regexp"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
)

var droppedObject = regexp.MustCompile(`DROP [^;]*`)

// cleanupOf opens a PostgreSQL server whose cleanup lists objects. It records
// each drop it is sent in drops and answers with the refusal of that drop, as
// long as the drop it waits for has not run.
func cleanupOf(c *qt.C, objects [][]driver.Value, refusals map[string]refusedUntil, drops *[]string) *postgres.PostgreSQLWriter {
	c.Helper()
	db := dbtest.OpenWithExec(c.TB.(*testing.T), func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		return postgresCleanupCatalogQuery(query, "PostgreSQL 18.0", objects)
	}, func(query string, _ []driver.NamedValue) (driver.Result, error) {
		drop := droppedObject.FindString(query)
		if drop == "" {
			return driver.RowsAffected(0), nil
		}
		refusal, refused := refusals[drop]
		refused = refused && !slices.Contains(*drops, refusal.drop)
		*drops = append(*drops, drop)
		if refused {
			return nil, refusal.err
		}
		return driver.RowsAffected(0), nil
	})
	return postgres.NewPostgreSQLWriter(db.SQL, "public")
}

// refusedUntil is the answer to a drop until the server has run another one.
type refusedUntil struct {
	drop string
	err  *pgconn.PgError
}

// An index and a sequence a column owns go with their relation, so the cleanup
// sends no drop for one whose relation it has dropped. It drops a sequence no
// column owns, and the index of a table the server would not drop yet.
func TestWriterDropAllTables_SkipsWhatWentWithItsTable(t *testing.T) {
	c := qt.New(t)
	late, lateSequence := `DROP TABLE IF EXISTS "public"."late" RESTRICT`, `DROP SEQUENCE IF EXISTS "public"."late_id_seq" RESTRICT`
	shared := `DROP SEQUENCE IF EXISTS "public"."shared" RESTRICT`
	notYet := refusedUntil{drop: shared, err: &pgconn.PgError{Severity: "ERROR", Code: "2BP01", Message: "not yet"}}
	var drops []string
	writer := cleanupOf(c, [][]driver.Value{
		{"materialized view", "public", "stats", nil, `DROP MATERIALIZED VIEW IF EXISTS "public"."stats" RESTRICT`},
		{"table", "public", "users", nil, `DROP TABLE IF EXISTS "public"."users" RESTRICT`},
		{"table", "public", "late", nil, late},
		{"index", "public", "late_idx", "late", `DROP INDEX IF EXISTS "public"."late_idx" RESTRICT`},
		{"index", "public", "stats_idx", "stats", `DROP INDEX IF EXISTS "public"."stats_idx" RESTRICT`},
		{"index", "public", "users_pkey", "users", `DROP INDEX IF EXISTS "public"."users_pkey" RESTRICT`},
		{"sequence", "public", "late_id_seq", "late", lateSequence},
		{"sequence", "public", "shared", nil, shared},
		{"sequence", "public", "users_id_seq", "users", `DROP SEQUENCE IF EXISTS "public"."users_id_seq" RESTRICT`},
	}, map[string]refusedUntil{late: notYet, lateSequence: notYet}, &drops)

	err := writer.DropAllTables(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(drops, qt.DeepEquals, []string{
		`DROP MATERIALIZED VIEW IF EXISTS "public"."stats" RESTRICT`,
		`DROP TABLE IF EXISTS "public"."users" RESTRICT`,
		late,
		`DROP INDEX IF EXISTS "public"."late_idx" RESTRICT`,
		lateSequence,
		shared,
		late,
	})
}

// A refused drop names what depends on the object, which the server sends
// beside its message. The detail of any other error stays out of the text,
// because it may quote a row.
func TestWriterDropAllTables_NamesWhatHoldsAnObject_FailurePath(t *testing.T) {
	const drop = `DROP TABLE IF EXISTS "public"."w1" RESTRICT`
	for _, test := range []struct {
		name    string
		refusal *pgconn.PgError
		want    string
	}{
		{name: "dependents", refusal: &pgconn.PgError{Severity: "ERROR", Code: "2BP01",
			Message: "cannot drop table w1 because other objects depend on it",
			Detail:  "view app.v depends on table w1\nview app.w depends on table w1"},
			want: `failed to drop table w1 (view app.v depends on table w1; view app.w depends on table w1): SQL execution failed: ` +
				`ERROR: cannot drop table w1 because other objects depend on it (SQLSTATE 2BP01)`},
		{name: "another error", refusal: &pgconn.PgError{Severity: "ERROR", Code: "23505", Message: "duplicate key", Detail: "Key (a)=(secret) exists"},
			want: `failed to drop table w1: SQL execution failed: ERROR: duplicate key (SQLSTATE 23505)`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var drops []string
			writer := cleanupOf(c, [][]driver.Value{{"table", "public", "w1", nil, drop}},
				map[string]refusedUntil{drop: {drop: "never", err: test.refusal}}, &drops)

			err := writer.DropAllTables(t.Context())

			c.Assert(err, qt.ErrorAs, new(*pgconn.PgError))
			c.Assert(err.Error(), qt.Equals, `refusing to clean schema "public": `+test.want+"\nSQL: "+drop)
		})
	}
}

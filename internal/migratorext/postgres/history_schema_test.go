package postgres_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/dataext"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/postgres"
)

// historySession answers the questions [migratorext.HistorySchema] asks: the
// session's schema, role and search_path, and the first schema of the path
// that holds the table, which is empty where none does.
type historySession struct {
	migratorext.Queryer
	current, role, path string
	holding             string
	err                 error
	asked               int
}

type historyRow struct {
	session *historySession
	first   bool
}

func (r historyRow) Scan(dest ...any) error {
	if r.session.err != nil {
		return r.session.err
	}
	if !r.first {
		if r.session.holding == "" {
			return sql.ErrNoRows
		}
		*dest[0].(*sql.NullString) = sql.NullString{String: r.session.holding, Valid: true}
		return nil
	}
	if len(dest) != 3 {
		return fmt.Errorf("unexpected scan of %d values", len(dest))
	}
	*dest[0].(*sql.NullString) = sql.NullString{String: r.session.current, Valid: r.session.current != ""}
	*dest[1].(*string), *dest[2].(*string) = r.session.role, r.session.path
	return nil
}

func (r historyRow) Err() error { return r.session.err }

func (s *historySession) QueryRowContext(context.Context, string, ...any) dataext.Row {
	s.asked++
	return historyRow{session: s, first: s.asked == 1}
}

// TestHistorySchema_HappyPath locates the schema the migrator's tables live
// in. Where "$user" gives the current schema, a migration created the schema
// named after the role, and the table stays in the first schema of the path
// that holds it; where the path names the current schema itself, or nothing
// holds the table, the table is where CREATE TABLE puts it.
func TestHistorySchema_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		session   historySession
		want      string
		wantAsked int
	}{
		{
			name:    "the role's schema reached through $user holds no table",
			session: historySession{current: "postgres", role: "postgres", path: `"$user", public`, holding: "public"},
			want:    "public", wantAsked: 2,
		},
		{
			name:    "unquoted $user",
			session: historySession{current: "postgres", role: "postgres", path: `$user,public`, holding: "public"},
			want:    "public", wantAsked: 2,
		},
		{
			name:    "the role's schema holds the table",
			session: historySession{current: "postgres", role: "postgres", path: `"$user", public`, holding: "postgres"},
			want:    "postgres", wantAsked: 2,
		},
		{
			name:    "no schema holds the table",
			session: historySession{current: "postgres", role: "postgres", path: `"$user", public`},
			want:    "postgres", wantAsked: 2,
		},
		{
			name:    "the role's schema does not exist",
			session: historySession{current: "public", role: "postgres", path: `"$user", public`, holding: "other"},
			want:    "public", wantAsked: 1,
		},
		{
			name:    "the path names the role's schema itself",
			session: historySession{current: "postgres", role: "postgres", path: `postgres, "$user", public`, holding: "public"},
			want:    "postgres", wantAsked: 1,
		},
		{
			name:    "a tenant schema the path names",
			session: historySession{current: "tenant1", role: "app", path: `tenant1, public`, holding: "public"},
			want:    "tenant1", wantAsked: 1,
		},
		{
			name:    "a quoted name with a comma and a quote ahead of $user",
			session: historySession{current: "Ap,p", role: "Ap,p", path: `"a"",b", "$user", public`, holding: "public"},
			want:    "public", wantAsked: 2,
		},
		{
			name:    "a quoted name with a comma that names the current schema",
			session: historySession{current: "Ap,p", role: "Ap,p", path: `"Ap,p", "$user", public`, holding: "public"},
			want:    "Ap,p", wantAsked: 1,
		},
		{
			name:    "an unquoted entry folds to lower case",
			session: historySession{current: "app", role: "app", path: `APP, "$user"`, holding: "public"},
			want:    "app", wantAsked: 1,
		},
		{
			name:    "no current schema",
			session: historySession{role: "postgres", path: `"$user"`},
			want:    "", wantAsked: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			session := test.session

			got, err := postgres.Postgres().HistorySchema.Locate(c.Context(), &session, "schema_migrations")

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(session.asked, qt.Equals, test.wantAsked)
		})
	}
}

// TestHistorySchema_FailurePath returns the server's error rather than a
// schema, so a run never guesses where its history is.
func TestHistorySchema_FailurePath(t *testing.T) {
	c := qt.New(t)
	refused := errors.New("permission denied")
	session := historySession{err: refused}

	got, err := postgres.Postgres().HistorySchema.Locate(c.Context(), &session, "schema_migrations")

	c.Assert(err, qt.ErrorIs, refused)
	c.Assert(err, qt.ErrorMatches, "failed to read the schema of the migration history: permission denied")
	c.Assert(got, qt.Equals, "")
}

// TestHistorySchema_FamilyLeavesTheTable keeps CockroachDB and YugabyteDB on
// the session's current schema: the search_path reading above is measured on
// PostgreSQL alone.
func TestHistorySchema_FamilyLeavesTheTable(t *testing.T) {
	c := qt.New(t)

	c.Assert(postgres.CockroachDB().HistorySchema, qt.IsNil)
	c.Assert(postgres.YugabyteDB().HistorySchema, qt.IsNil)
}

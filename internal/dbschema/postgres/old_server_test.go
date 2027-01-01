package postgres_test

import (
	"database/sql/driver"
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
)

// serverRefusing answers the version question as a server of the given version
// and refuses every other query with refusal.
func serverRefusing(number int64, version string, refusal error) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.Contains(query, "current_setting('server_version')") {
			return dbtest.QueryResult{Columns: []string{"number", "version"}, Rows: [][]driver.Value{{number, version}}}, nil
		}
		return dbtest.QueryResult{}, refusal
	}
}

// TestReadSchema_NamesTheOldestReadableServer reads a server whose catalog lacks
// an object a read asks for. The server's message names the object alone, so on
// a server below PostgreSQL 11 the error says why it is missing.
func TestReadSchema_NamesTheOldestReadableServer(t *testing.T) {
	c := qt.New(t)
	missing := &pgconn.PgError{Severity: "ERROR", Code: "42703", Message: "column ix.indnkeyatts does not exist"}
	db := dbtest.Open(t, serverRefusing(100021, "10.21", missing))

	_, err := postgres.NewPostgreSQLReaderWithCapabilities(db.SQL, "public", capability.Postgres11()).ReadSchemaContext(c.Context())

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*the server is PostgreSQL 10\.21, and the oldest version whose schema Ptah reads is PostgreSQL 11: .*column ix\.indnkeyatts does not exist.*`)
	c.Assert(err, qt.ErrorAs, new(*pgconn.PgError))
}

// TestReadSchema_KeepsTheErrorOfAnyOtherFailure is the control: a missing object
// on a server new enough to have it is a defect to report as it is, and so is a
// refused permission on any server.
func TestReadSchema_KeepsTheErrorOfAnyOtherFailure(t *testing.T) {
	for _, test := range []struct {
		name    string
		number  int64
		refusal *pgconn.PgError
	}{
		{name: "a missing column on the oldest readable server", number: 110000, refusal: &pgconn.PgError{Code: "42703", Message: "column x does not exist"}},
		{name: "a permission on an old server", number: 100021, refusal: &pgconn.PgError{Code: "42501", Message: "permission denied"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, serverRefusing(test.number, "some version", test.refusal))

			_, err := postgres.NewPostgreSQLReaderWithCapabilities(db.SQL, "public", capability.Postgres11()).ReadSchemaContext(c.Context())

			c.Assert(err, qt.ErrorAs, new(*pgconn.PgError))
			c.Assert(err, qt.Not(qt.ErrorIs), ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.Not(qt.ErrorMatches), ".*oldest version.*")
		})
	}
}

// newerThanEleven matches a catalog column PostgreSQL 12 or 13 added, named as
// a column. Read through to_jsonb its name is a key, and an older catalog row
// answers NULL for it.
var newerThanEleven = regexp.MustCompile(`\b[a-z]+\.(attgenerated|collisdeterministic|pubviaroot)\b`)

// TestReadSchema_AsksPostgreSQL11ForNoNewerColumn runs a whole read over an
// empty schema and looks at each query it sent. PostgreSQL 11 refuses a query
// that names a column its catalog lacks, and the read returns nothing at all.
func TestReadSchema_AsksPostgreSQL11ForNoNewerColumn(t *testing.T) {
	c := qt.New(t)
	var queries []string
	db := dbtest.Open(t, catalogAnswers(intact, &queries))

	_, err := postgres.NewPostgreSQLReaderWithCapabilities(db.SQL, "public", capability.Postgres11()).ReadSchemaContext(c.Context())

	c.Assert(err, qt.IsNil)
	sent := strings.Join(queries, "\n")
	c.Assert(sent, qt.Contains, "pg_catalog.pg_publication p")
	c.Assert(sent, qt.Contains, "pg_catalog.pg_collation c")
	c.Assert(newerThanEleven.FindAllString(sent, -1), qt.HasLen, 0)
}

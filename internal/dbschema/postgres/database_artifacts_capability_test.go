package postgres_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
)

// answerArtifacts answers a PostgreSQL 14.1 server that holds one event
// trigger.
func answerArtifacts(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(query, "version()") {
		return dbtest.QueryResult{Columns: []string{"version"}, Rows: [][]driver.Value{{"PostgreSQL 14.1"}}}, nil
	}
	if strings.Contains(query, "database_scoped_artifacts") {
		return dbtest.QueryResult{
			Columns: []string{"object_kind", "object_name"},
			Rows:    [][]driver.Value{{"event trigger", "watch_ddl"}},
		}, nil
	}
	return dbtest.QueryResult{}, nil
}

// TestDatabaseScopedArtifactsReadsAServerWithTheCatalogsItJoins lists the
// event trigger of a PostgreSQL server.
func TestDatabaseScopedArtifactsReadsAServerWithTheCatalogsItJoins(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, answerArtifacts)
	writer := postgres.NewPostgreSQLWriterForRunnerWithCapabilities(db.SQL, "public", "", capability.Postgres14())

	artifacts, err := writer.DatabaseScopedArtifacts(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(artifacts, qt.DeepEquals, []dbreset.Object{{Kind: "event trigger", Name: "watch_ddl"}})
}

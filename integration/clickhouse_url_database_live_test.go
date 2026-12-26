//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"net/url"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// TestClickHouseURLDatabaseParameterNamesTheSchemaLive connects with a URL
// whose path names one database and whose database parameter names another.
// clickhouse-go puts the session in the parameter's, so that database is the
// one Ptah reads and cleans (stokaro/ptah#8919 has the PostgreSQL spelling).
func TestClickHouseURLDatabaseParameterNamesTheSchemaLive(t *testing.T) {
	serverURL := dbtarget.URL(t, dbtarget.ClickHouse)
	c := qt.New(t)

	server, err := dbschema.ConnectToDatabase(t.Context(), serverURL)
	c.Assert(err, qt.IsNil)
	t.Cleanup(func() { c.Check(server.Close(), qt.IsNil) })
	suffix := time.Now().UnixNano()
	inPath, inQuery := fmt.Sprintf("ptah_url_path_%d", suffix), fmt.Sprintf("ptah_url_query_%d", suffix)
	for _, database := range []string{inPath, inQuery} {
		_, err := server.ExecContext(t.Context(), "CREATE DATABASE "+database)
		c.Assert(err, qt.IsNil)
		t.Cleanup(func() {
			_, err := server.ExecContext(context.Background(), "DROP DATABASE "+database+" SYNC")
			c.Check(err, qt.IsNil)
		})
		_, err = server.ExecContext(t.Context(), "CREATE TABLE "+database+".t_"+database+" (id Int32) ENGINE = MergeTree ORDER BY id")
		c.Assert(err, qt.IsNil)
	}
	parsed, err := url.Parse(serverURL)
	c.Assert(err, qt.IsNil)
	parsed.Path, parsed.RawPath = "/"+inPath, ""
	query := parsed.Query()
	query.Set("database", inQuery)
	parsed.RawQuery = query.Encode()

	connection, err := dbschema.ConnectToDatabase(t.Context(), parsed.String())
	c.Assert(err, qt.IsNil)
	defer connection.Close()

	c.Assert(connection.Info().Schema, qt.Equals, inQuery)
	schema, err := connection.Reader().ReadSchema()
	c.Assert(err, qt.IsNil)
	c.Assert(schema.Tables, qt.HasLen, 1)
	c.Assert(schema.Tables[0].Name, qt.Equals, "t_"+inQuery)
}

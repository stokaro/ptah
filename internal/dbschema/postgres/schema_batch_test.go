package postgres_test

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
)

func schemaCount(c *qt.C, n int) int {
	c.Helper()
	db := dbtest.Open(c, func(q string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.Contains(q, "SELECT EXISTS") {
			return dbtest.QueryResult{Columns: []string{"exists"}, Rows: [][]driver.Value{{true}}}, nil
		}
		if strings.Contains(q, "has_table_privilege") {
			return dbtest.QueryResult{Columns: []string{"has_table_privilege"}, Rows: [][]driver.Value{{false}}}, nil
		}
		return dbtest.QueryResult{Columns: []string{"unused"}}, nil
	})
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("tenant_%d", i)
	}
	r := postgres.NewPostgreSQLReader(db.SQL, "public")
	r.SetSchemas(names)
	_, err := r.ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	return db.QueryCount()
}

func TestPostgresSchemaCountDoesNotChangeQueryCount(t *testing.T) {
	c := qt.New(t)
	two := schemaCount(c, 2)
	c.Assert(two > 10, qt.IsTrue)
	c.Assert(schemaCount(c, 10), qt.Equals, two)
}

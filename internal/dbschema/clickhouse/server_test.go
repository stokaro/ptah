package clickhouse_test

import (
	"database/sql/driver"
	qt "github.com/frankban/quicktest"
	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
	"strings"
	"testing"
)

func TestReadServerDatabasesClickHouse(t *testing.T) {
	for _, tc := range []struct {
		name      string
		selection []string
		want      []catalog.Schema
	}{
		{"whole", nil, []catalog.Schema{{Name: "default"}, {Name: "raw"}}},
		{"selected", []string{"raw"}, []catalog.Schema{{Name: "raw"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(c, func(q string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
				if strings.Contains(q, "FROM system.databases") {
					c.Assert(q, qt.Contains, "'system', 'information_schema', 'INFORMATION_SCHEMA'")
					return dbtest.QueryResult{Columns: []string{"name"}, Rows: [][]driver.Value{{"default"}, {"raw"}}}, nil
				}
				return dbtest.QueryResult{Columns: []string{"unused"}}, nil
			})
			reader := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "", "24.10", capability.Capabilities{})
			reader.ReadServer()
			reader.SetSchemas(tc.selection)
			got, err := reader.ReadSchemaContext(t.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(got.Schemas, qt.DeepEquals, tc.want)
		})
	}
}

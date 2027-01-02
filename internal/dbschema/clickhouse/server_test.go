package clickhouse_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

func serverDatabaseQuery(c *qt.C) dbtest.QueryHandler {
	c.Helper()
	// The engine and the comment of each database.
	databases := map[string][]driver.Value{"default": {"Atomic", ""}, "raw": {"Lazy(60)", "landing"}}
	return func(q string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.Contains(q, "SELECT engine_full, comment FROM system.databases") {
			return dbtest.QueryResult{Columns: []string{"engine_full", "comment"}, Rows: [][]driver.Value{databases[args[0].Value.(string)]}}, nil
		}
		if strings.Contains(q, "FROM system.databases") {
			c.Assert(q, qt.Contains, "'system', 'information_schema', 'INFORMATION_SCHEMA'")
			return dbtest.QueryResult{Columns: []string{"name"}, Rows: [][]driver.Value{{"default"}, {"raw"}}}, nil
		}
		if strings.HasPrefix(q, "CHECK GRANT") {
			return dbtest.QueryResult{Columns: []string{"result"}, Rows: [][]driver.Value{{uint8(1)}}}, nil
		}
		return dbtest.QueryResult{Columns: []string{"unused"}}, nil
	}
}

func TestReadServerDatabasesClickHouse(t *testing.T) {
	for _, tc := range []struct {
		name      string
		selection []string
		want      []catalog.Schema
	}{
		{"whole", nil, []catalog.Schema{{Name: "default"}, {Name: "raw", Engine: "Lazy(60)", Comment: "landing"}}},
		{"selected", []string{"raw"}, []catalog.Schema{{Name: "raw", Engine: "Lazy(60)", Comment: "landing"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(c, serverDatabaseQuery(c))
			reader := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "", "24.10", capability.Capabilities{})
			reader.ReadServer()
			reader.SetSchemas(tc.selection)
			got, err := reader.ReadSchemaContext(t.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(got.Schemas, qt.DeepEquals, tc.want)
		})
	}
}

// serverTableQuery is [serverDatabaseQuery] with one table t in each database.
func serverTableQuery(c *qt.C) dbtest.QueryHandler {
	c.Helper()
	databases := serverDatabaseQuery(c)
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if !strings.Contains(query, "engine_full, partition_key") {
			return databases(query, args)
		}
		return dbtest.QueryResult{
			Columns: []string{"name", "comment", "sorting_key", "primary_key", "engine_full", "partition_key", "sampling_key", "create_table_query"},
			Rows:    [][]driver.Value{{"t", "", "", "", "Memory", "", "", "CREATE TABLE t (`id` UInt64) ENGINE = Memory"}},
		}, nil
	}
}

// A read of a whole server joins the reads of its databases, and each of them
// says it inspected the settings of its own tables alone. What one database's
// read knows of its table holds whatever the reads of the others say, so the
// settings of both tables are inspected, and the kind as a whole is not.
func TestReadServerDatabasesClickHouse_KeepsWhatEachReadInspected(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, serverTableQuery(c))
	reader := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "", "24.10", capability.Capabilities{})
	reader.ReadServer()

	got, err := reader.ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(got.Tables, qt.HasLen, 2)
	builder := objectidentity.NewBuilder(identifier.ForDialect("clickhouse"))
	for _, table := range []struct {
		database string
		want     schemaext.KnowledgeState
	}{{"default", schemaext.Complete}, {"raw", schemaext.Complete}, {"elsewhere", schemaext.Uninspected}} {
		known := got.FeatureCoverage.Lookup(chschema.TableKind, builder.TableParts(table.database, "t"))
		c.Assert(known.State, qt.Equals, table.want, qt.Commentf("%s", table.database))
	}
}

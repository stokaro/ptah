package clickhouse_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// tablesOf answers the reader's queries for a database that holds the tables
// rows lists, each with the columns id and v.
func tablesOf(rows ...[]driver.Value) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "SELECT table, name, type"):
			result := dbtest.QueryResult{Columns: []string{"table", "name", "type", "default_kind", "default_expression", "position", "comment", "is_in_primary_key"}}
			for _, row := range rows {
				result.Rows = append(result.Rows,
					[]driver.Value{row[0], "id", "UInt64", "", "", uint64(1), "", uint8(0)},
					[]driver.Value{row[0], "v", "String", "", "", uint64(2), "", uint8(0)})
			}
			return result, nil
		case strings.Contains(query, "engine_full, partition_key"):
			return dbtest.QueryResult{Columns: []string{"name", "comment", "sorting_key", "primary_key", "engine_full", "partition_key", "sampling_key", "create_table_query"}, Rows: rows}, nil
		}
		return clickHouseViewReaderQuery(query, args)
	}
}

// engineRow is the row of system.tables for a table of engineFull.
func engineRow(name, engineFull string) []driver.Value {
	return []driver.Value{name, "", "", "", engineFull, "", "", "CREATE TABLE analytics." + name + " (`id` UInt64, `v` String) ENGINE = " + engineFull}
}

// TestReaderReadSchema_ReadsATableOfEveryEngine reads tables that keep no rows on
// the server beside one that does. Each comes with its engine, its settings and
// the keys its clause states, without a password 24.10 prints, and with a reason
// not to drop it where no schema declares it.
func TestReaderReadSchema_ReadsATableOfEveryEngine(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, tablesOf(
		engineRow("dist", "Distributed('default', 'analytics', 'l') SETTINGS fsync_after_insert = 1"),
		engineRow("kv", "Redis('h:1', 0, 'S3cretPw') PRIMARY KEY id"),
		engineRow("l", "Log"),
		engineRow("s", "S3('http://h/x', 'CSV') PARTITION BY id"),
	))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.Tables, qt.HasLen, 4)
	for i, want := range []struct {
		storage chschema.ObservedTable
		keys    []bool
		kept    string
	}{
		{storage: chschema.ObservedTable{Engine: "Distributed('default', currentDatabase(), 'l')", Settings: "fsync_after_insert = 1"}, keys: []bool{false, false}, kept: "Distributed"},
		{storage: chschema.ObservedTable{Engine: "Redis('h:1', 0, '[HIDDEN]')", PrimaryKey: "id"}, keys: []bool{true, false}, kept: "Redis"},
		{storage: chschema.ObservedTable{Engine: "Log"}, keys: []bool{false, false}},
		{storage: chschema.ObservedTable{Engine: "S3('http://h/x', 'CSV')", PartitionBy: "id"}, keys: []bool{false, false}, kept: "S3"},
	} {
		table := schema.Tables[i]
		storage, _, err := schemaext.FacetAs[*chschema.ObservedTable](table.Facets, chschema.TableKind)
		c.Assert(err, qt.IsNil)
		c.Assert(*storage, qt.Equals, want.storage)
		c.Assert([]bool{table.Columns[0].IsPrimaryKey, table.Columns[1].IsPrimaryKey}, qt.DeepEquals, want.keys)
		c.Assert(strings.Contains(table.KeptUndeclared, "Ptah drops no table of the engine "+want.kept), qt.Equals, want.kept != "")
	}
	c.Assert(schema.UnreadTables, qt.HasLen, 0)
}

// TestReaderReadSchema_RecordsATableItDoesNotRead leaves out a table whose engine
// the server does not state, and one whose columns are not its own, and records
// each with the reason. A comparison refuses a declaration of one by the record.
func TestReaderReadSchema_RecordsATableItDoesNotRead(t *testing.T) {
	tests := []struct {
		name string
		row  []driver.Value
		want string
	}{
		{
			name: "a table function",
			row:  []driver.Value{"x", "", "", "", "", "", "", "CREATE TABLE analytics.x (`id` UInt64, `engine` String) AS url('http://h/x', CSV, 'id UInt64')"},
			want: "the server states no engine for it, as for a table created AS a table function",
		},
		{
			name: "a dictionary",
			row:  []driver.Value{"x", "", "", "", "", "", "", "CREATE DICTIONARY analytics.x (`id` UInt64) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT())"},
			want: "the source or clauses are outside the supported dictionary grammar",
		},
		{name: "a table over a dictionary", row: engineRow("x", "Dictionary(`analytics.d`)"), want: "Ptah does not read a table of the engine Dictionary"},
		{name: "an alias", row: engineRow("x", "Alias('l')"), want: "Ptah does not read a table of the engine Alias"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, tablesOf(test.row, engineRow("l", "Memory")))

			schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(clickHouseTableNames(schema), qt.DeepEquals, []string{"l"})
			c.Assert(schema.UnreadTables, qt.HasLen, 1)
			c.Assert(schema.UnreadTables[0].Identity.Path(), qt.Equals, "analytics.x")
			c.Assert(schema.UnreadTables[0].Reason, qt.Equals, test.want)
		})
	}
}

// withRowPolicy answers the reader's queries as tables does, for a database with
// the row policy p on the table name of engine.
func withRowPolicy(name, engine string, tables dbtest.QueryHandler) dbtest.QueryHandler {
	policies := answerRowPolicyRelations([][]driver.Value{{"p", name, "id = 1", uint8(0), uint8(1), make([]string, 0), make([]string, 0)}}, nil,
		[][]driver.Value{{name, engine}}, nil)
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.Contains(query, "engine_full, partition_key") || strings.Contains(query, "SELECT table, name, type") {
			return tables(query, args)
		}
		return policies(query, args)
	}
}

// A policy on a table a plan keeps undeclared is kept with it.
func TestReaderReadSchema_KeepsThePolicyOfATableOfAnotherEngine(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, withRowPolicy("dist", "Distributed", tablesOf(engineRow("dist", "Distributed('default', 'analytics', 'l')"))))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.Tables, qt.HasLen, 1)
	c.Assert(schema.FeatureObjects.Len(), qt.Equals, 0)
	knowledge, recorded := schema.FeatureCoverage.SubjectKnowledge(chschema.RowPolicyKind, chschema.RowPolicyRef("", "dist", "p"))
	c.Assert(recorded, qt.IsTrue)
	c.Assert(knowledge.State, qt.Equals, schemaext.Unrepresentable)
}

// Both catalog queries see the same Alias. Keep the specific reason the
// detailed table read gives, even when the list of all objects names it too.
func TestReaderRecordsAnUnreadTableOnce(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, aliasTableQueries)
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")

	schema, err := reader.ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.UnreadTables, qt.HasLen, 1)
	c.Assert(schema.UnreadTables[0].Identity.Path(), qt.Equals, "analytics.alias")
	c.Assert(schema.UnreadTables[0].Reason, qt.Equals, "Ptah does not read a table of the engine Alias")
}

func aliasTableQueries(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(query, "SELECT name, engine FROM system.tables") {
		return dbtest.QueryResult{Columns: []string{"name", "engine"}, Rows: [][]driver.Value{{"alias", "Alias"}}}, nil
	}
	return tablesOf(engineRow("alias", "Alias('l')"))(query, args)
}

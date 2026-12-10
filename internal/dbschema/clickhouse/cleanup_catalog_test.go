package clickhouse_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// unreadCleanupObjectsQuery is the catalog query of the cleanup plan, spelled
// out so the test pins the engines it leaves to the reader.
const unreadCleanupObjectsQuery = `
	SELECT database, name, engine, create_table_query
	FROM system.tables
	WHERE database = if(? = '', currentDatabase(), ?)
	  AND is_temporary = 0
	  AND NOT (
	engine LIKE '%MergeTree'
	OR engine = 'Memory'
	OR engine = 'Log'
	OR engine = 'TinyLog'
	OR engine = 'StripeLog'
)
	  AND engine NOT IN ('View', 'MaterializedView')
	ORDER BY name
`

// TestCleanupCatalogObjects_HappyPath pins the plan rows of the objects
// DropAllTables drops and the reader does not describe, each with the
// statement the reset drops it with: a dictionary and a table of the
// Dictionary engine report the same engine and differ in their statements.
func TestCleanupCatalogObjects_HappyPath(t *testing.T) {
	c := qt.New(t)
	args := []driver.NamedValue{{Ordinal: 1, Value: "ptah_test"}, {Ordinal: 2, Value: "ptah_test"}}
	queries := []sqlMockQuery{{
		sql:  unreadCleanupObjectsQuery,
		args: args,
		result: dbtest.QueryResult{
			Columns: []string{"database", "name", "engine", "create_table_query"},
			Rows: [][]driver.Value{
				{"ptah_test", "live", "LiveView", "CREATE LIVE VIEW ptah_test.live AS SELECT 1"},
				{"ptah_test", "lookup", "Dictionary", "CREATE DICTIONARY ptah_test.lookup (id UInt64) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT())"},
				{"ptah_test", "lookup_table", "Dictionary", "CREATE TABLE ptah_test.lookup_table (id UInt64) ENGINE = Dictionary(ptah_test.lookup)"},
				{"ptah_test", "merged", "Merge", "CREATE TABLE ptah_test.merged (id UInt64) ENGINE = Merge(ptah_test, '^t$')"},
			},
		},
	}}
	db := openClickHouseSQLMock(t, c, queries, nil)

	objects, err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").CleanupCatalog().Objects(t.Context(), db.SQL, "ptah_test")

	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.DeepEquals, []dbreset.CleanupObject{
		{Kind: "view", Schema: "ptah_test", Name: "live", Statement: "DROP VIEW IF EXISTS `ptah_test`.`live` SYNC"},
		{Kind: "dictionary", Schema: "ptah_test", Name: "lookup", Statement: "DROP DICTIONARY IF EXISTS `ptah_test`.`lookup` SYNC"},
		{Kind: "table", Schema: "ptah_test", Name: "lookup_table", Statement: "DROP TABLE IF EXISTS `ptah_test`.`lookup_table` SYNC"},
		{Kind: "table", Schema: "ptah_test", Name: "merged", Statement: "DROP TABLE IF EXISTS `ptah_test`.`merged` SYNC"},
	})
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

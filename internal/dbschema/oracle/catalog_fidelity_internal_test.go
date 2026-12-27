package oracle

// White-box testing required: the individual Oracle catalog queries and their result shapes are package-local.

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
)

func TestOracleCatalogReturnsLongQueriesAndConditions(t *testing.T) {
	c := qt.New(t)
	query := "SELECT '" + strings.Repeat("x", 4100) + "' AS LABEL FROM dual"
	check := "name <> '" + strings.Repeat("x", 4100) + "'"
	db := dbtest.Open(t, longOracleDefinitions(query, check))
	reader := NewOracleReader(db.SQL, "APP")
	views, unread, err := reader.readViews(t.Context(), map[string][]catalog.Column{"LONG_VIEW": {{Name: "LABEL"}}})
	c.Assert(err, qt.IsNil)
	c.Assert(unread, qt.HasLen, 0)
	c.Assert(views, qt.HasLen, 1)
	c.Assert(views[0].Body, qt.Contains, strings.Repeat("x", 4100))
	constraints, _, err := reader.readConstraints(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(constraints, qt.HasLen, 1)
	c.Assert(*constraints[0].CheckClause, qt.Equals, check)
}

func selectedLong(query, fullColumn, value string) string {
	if strings.Contains(query, fullColumn) {
		return value
	}
	return value[:4000]
}

func TestOracleCatalogRecordsUnsupportedTableStorage(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, oracleStorageCatalog(c))
	reader := NewOracleReader(db.SQL, "APP")

	read, err := reader.readTables(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(read.tables, qt.HasLen, 1)
	c.Assert(read.tables[0].Name, qt.Equals, "PLAIN")
	c.Assert(read.unread, qt.HasLen, 2)
	c.Assert(read.unread[0].Identity.Name.Source, qt.Equals, "AUDIT")
	c.Assert(read.unread[0].Reason, qt.Contains, "a partitioned table")
	c.Assert(read.unread[1].Reason, qt.Contains, "an invisible column")
}

func TestOracleCatalogHoldsObjectsWithUnsupportedOptions(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, oracleOptionsCatalog(c))
	reader := NewOracleReader(db.SQL, "APP")
	schema := &catalog.Database{}

	seqs, err := reader.readSequences(t.Context(), schema)
	c.Assert(err, qt.IsNil)
	c.Assert(seqs, qt.HasLen, 0)
	views, err := reader.readMaterializedViews(t.Context(), schema)
	c.Assert(err, qt.IsNil)
	c.Assert(views, qt.HasLen, 0)
	functions, err := reader.readFunctions(t.Context(), schema)
	c.Assert(err, qt.IsNil)
	c.Assert(functions, qt.HasLen, 0)
	c.Assert(schema.UnmodeledObjects, qt.HasLen, 3)
	c.Assert(snapshotRefusal(schema), qt.ErrorMatches, ".*SESSION_SEQ.*LIVE_MV.*PIPE_FN.*")
}

func longOracleDefinitions(query, check string) dbtest.QueryHandler {
	return func(sqlText string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(sqlText, "FROM all_views"):
			return dbtest.QueryResult{Columns: []string{"view_name", "text"}, Rows: [][]driver.Value{
				{"LONG_VIEW", selectedLong(sqlText, "v.view_name, v.text\n", query)},
			}}, nil
		case strings.Contains(sqlText, "c.constraint_type IN ('P', 'U', 'R', 'C')"):
			return dbtest.QueryResult{Columns: []string{"name", "kind", "generated", "table", "condition", "r_owner",
				"r_name", "delete_rule", "deferrable", "deferred", "status", "validated", "column", "position"}, Rows: [][]driver.Value{
				{"LONG_CHECK", "C", "USER NAME", "T", selectedLong(sqlText, "c.search_condition,", check),
					" ", " ", " ", "NOT DEFERRABLE", "IMMEDIATE", "ENABLED", "VALIDATED", "NAME", int64(1)},
			}}, nil
		default:
			return dbtest.QueryResult{}, nil
		}
	}
}

func oracleStorageCatalog(c *qt.C) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if !strings.Contains(query, "FROM all_tables t") {
			return dbtest.QueryResult{}, nil
		}
		c.Check(query, qt.Contains, "tc.hidden_column = 'YES'")
		c.Check(query, qt.Contains, "tc.default_on_null = 'YES'")
		c.Check(query, qt.Contains, "i.index_type IN ('BITMAP', 'FUNCTION-BASED BITMAP')")
		c.Check(query, qt.Contains, "FROM all_mview_logs ml")
		return dbtest.QueryResult{Columns: []string{"name", "comment", "option"}, Rows: [][]driver.Value{
			{"PLAIN", " ", "N"}, {"AUDIT", " ", "a partitioned table"}, {"DATA", " ", "an invisible column"},
		}}, nil
	}
}

func oracleOptionsCatalog(c *qt.C) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "FROM all_sequences s"):
			c.Check(query, qt.Contains, "s.session_flag")
			return dbtest.QueryResult{Columns: []string{"name", "min", "max", "increment", "option", "cache", "last"}, Rows: [][]driver.Value{
				{"SESSION_SEQ", "1", "99", "1", "SESSION", "20", "1"},
			}}, nil
		case strings.Contains(query, "FROM all_mviews m"):
			c.Check(query, qt.Contains, "m.refresh_mode")
			return dbtest.QueryResult{Columns: []string{"name", "query", "option"}, Rows: [][]driver.Value{
				{"LIVE_MV", "SELECT id FROM t", "REFRESH ON COMMIT"},
			}}, nil
		case strings.Contains(query, "FROM all_procedures p"):
			c.Check(query, qt.Contains, "a.defaulted = 'Y'")
			return dbtest.QueryResult{Columns: []string{"name", "kind", "option", "deterministic"}, Rows: [][]driver.Value{
				{"PIPE_FN", "FUNCTION", "PIPELINED", "NO"},
			}}, nil
		default:
			return dbtest.QueryResult{}, nil
		}
	}
}

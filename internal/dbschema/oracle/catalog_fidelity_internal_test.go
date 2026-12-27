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
	views, unread, err := reader.readViews(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(unread, qt.DeepEquals, []catalog.UnreadView{{Schema: "APP", Name: "EMPTY_VIEW", Reason: "Oracle returned no view text"}})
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

	schema := &catalog.Database{
		Tables:  []catalog.Table{{Name: "PLAIN"}, {Name: "AUDIT"}, {Name: "DATA"}},
		Indexes: []catalog.Index{{Name: "STATUS_I"}},
	}
	c.Assert(reader.readUnmodeledProperties(t.Context(), schema), qt.IsNil)
	c.Assert(schema.UnmodeledObjects, qt.HasLen, 3)
	c.Assert(schema.UnmodeledObjects[0].Name, qt.Equals, "AUDIT")
	c.Assert(schema.UnmodeledObjects[0].Kind, qt.Equals, "table partitioning")
	c.Assert(schema.UnmodeledObjects[1].Name, qt.Equals, "DATA.HIDDEN")
	c.Assert(schema.UnmodeledObjects[1].Kind, qt.Equals, "invisible column")
	c.Assert(schema.UnmodeledObjects[2].Reason, qt.Contains, "BITMAP")
	c.Assert(snapshotRefusal(schema), qt.ErrorMatches, ".*AUDIT.*DATA.HIDDEN.*STATUS_I.*")
}

func TestOracleCatalogHoldsObjectsWithUnsupportedOptions(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, oracleOptionsCatalog(c))
	reader := NewOracleReader(db.SQL, "APP")
	schema := &catalog.Database{
		Sequences: []catalog.Sequence{{Name: "SESSION_SEQ"}},
		MatViews:  []catalog.MaterializedView{{Name: "LIVE_MV"}},
	}

	c.Assert(reader.readUnmodeledProperties(t.Context(), schema), qt.IsNil)
	c.Assert(reader.readRoutines(t.Context(), schema), qt.IsNil)
	c.Assert(schema.UnmodeledObjects, qt.HasLen, 3)
	c.Assert(schema.UnmodeledObjects[0].Reason, qt.Contains, "SESSION")
	c.Assert(schema.UnmodeledObjects[1].Reason, qt.Contains, "REFRESH FAST ON COMMIT")
	c.Assert(schema.UnmodeledObjects[2].Reason, qt.Contains, "PIPELINED")
	c.Assert(snapshotRefusal(schema), qt.ErrorMatches, ".*SESSION_SEQ.*LIVE_MV.*PIPE_FN.*")
}

func longOracleDefinitions(query, check string) dbtest.QueryHandler {
	return func(sqlText string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(sqlText, "FROM all_views"):
			return dbtest.QueryResult{Columns: []string{"view_name", "text"}, Rows: [][]driver.Value{
				{"EMPTY_VIEW", nil},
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
		switch {
		case strings.Contains(query, "FROM all_tables ut"):
			c.Check(query, qt.Contains, "ut.partitioned = 'YES'")
			return dbtest.QueryResult{Columns: []string{"name", "partitioned", "iot", "external", "cluster"}, Rows: [][]driver.Value{
				{"AUDIT", "YES", " ", "NO", " "},
			}}, nil
		case strings.Contains(query, "FROM all_tab_cols uc"):
			c.Check(query, qt.Contains, "uc.hidden_column = 'YES'")
			c.Check(query, qt.Contains, "uc.default_on_null = 'YES'")
			return dbtest.QueryResult{Columns: []string{"table", "name", "hidden"}, Rows: [][]driver.Value{
				{"DATA", "HIDDEN", "YES"},
			}}, nil
		case strings.Contains(query, "FROM all_indexes ui"):
			c.Check(query, qt.Contains, "ui.index_type NOT IN ('NORMAL', 'FUNCTION-BASED NORMAL')")
			return dbtest.QueryResult{Columns: []string{"name", "table", "type", "partitioned"}, Rows: [][]driver.Value{
				{"STATUS_I", "DATA", "BITMAP", "NO"},
			}}, nil
		default:
			return dbtest.QueryResult{}, nil
		}
	}
}

func oracleOptionsCatalog(c *qt.C) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "FROM all_sequences us"):
			c.Check(query, qt.Contains, "us.session_flag")
			return dbtest.QueryResult{Columns: []string{"name", "order", "session", "scale", "keep"}, Rows: [][]driver.Value{
				{"SESSION_SEQ", "N", "Y", "N", "N"},
			}}, nil
		case strings.Contains(query, "FROM all_mviews um"):
			c.Check(query, qt.Contains, "um.refresh_mode")
			return dbtest.QueryResult{Columns: []string{"name", "build", "method", "mode", "rewrite", "updatable", "interval"}, Rows: [][]driver.Value{
				{"LIVE_MV", "IMMEDIATE", "FAST", "COMMIT", "N", "N", nil},
			}}, nil
		case strings.Contains(query, "FROM all_procedures p"):
			return dbtest.QueryResult{Columns: []string{"name", "kind", "authid", "deterministic"}, Rows: [][]driver.Value{
				{"PIPE_FN", "FUNCTION", "DEFINER", "NO"},
			}}, nil
		case strings.Contains(query, "FROM all_source s"):
			return dbtest.QueryResult{Columns: []string{"name", "type", "text"}, Rows: [][]driver.Value{
				{"PIPE_FN", "FUNCTION", "FUNCTION pipe_fn RETURN nums PIPELINED IS BEGIN RETURN; END;"},
			}}, nil
		default:
			return dbtest.QueryResult{}, nil
		}
	}
}

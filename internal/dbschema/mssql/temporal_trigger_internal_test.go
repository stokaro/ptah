package mssql

// White-box testing required: the table and trigger reader query methods are package-local.

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
)

func TestSQLServerReadRefusesASelectedTemporalTable(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, temporalCatalog(c))
	reader := NewSQLServerReader(db.SQL, "dbo")
	_, err := reader.readTables(t.Context())
	c.Assert(err, qt.ErrorMatches, ".*events.*system-versioned temporal table.*--exclude")
	excluded := readscope.Selecting(t.Context(), func(readscope.Read) []bool { return []bool{false, false} })
	_, err = reader.readTables(excluded)
	c.Assert(err, qt.IsNil)
}

func TestSQLServerReaderRefusesUnsupportedTriggerOptionsByName(t *testing.T) {
	for _, option := range []string{"WITH EXECUTE AS", "NOT FOR REPLICATION", "WITH ENCRYPTION", "disabled"} {
		t.Run(option, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
				c.Check(query, qt.Contains, "tr.is_disabled")
				c.Check(query, qt.Contains, "tr.is_not_for_replication")
				c.Check(query, qt.Contains, "m.execute_as_principal_id")
				return dbtest.QueryResult{Columns: []string{"schema", "name", "table", "definition", "timing", "event", "option"},
					Rows: [][]driver.Value{{"dbo", "audit", "events", nil, "AFTER", "INSERT", option}}}, nil
			})
			reader := NewSQLServerReader(db.SQL, "dbo")
			_, err := reader.readTriggers(t.Context())
			c.Assert(err, qt.ErrorMatches, ".*audit.*"+option+".*--exclude")
			excluded := readscope.Selecting(t.Context(), func(readscope.Read) []bool { return []bool{false} })
			triggers, err := reader.readTriggers(excluded)
			c.Assert(err, qt.IsNil)
			c.Assert(triggers, qt.HasLen, 0)
		})
	}
}

func TestSQLServerCleanupDisablesVersioningBeforeDroppingTables(t *testing.T) {
	c := qt.New(t)
	var statements []string
	db := dbtest.OpenWithExec(t, temporalCleanupCatalog, func(query string, _ []driver.NamedValue) (driver.Result, error) {
		statements = append(statements, query)
		return driver.RowsAffected(0), nil
	})

	err := NewSQLServerWriter(db.SQL, "dbo").DropAllTables(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{
		"ALTER TABLE [dbo].[live] SET (SYSTEM_VERSIONING = OFF)",
		"DROP TABLE IF EXISTS [dbo].[history]",
		"DROP TABLE IF EXISTS [dbo].[live]",
	})
}

func temporalCatalog(c *qt.C) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if !strings.Contains(query, "SELECT s.name, t.name, COALESCE(ep.value") {
			return dbtest.QueryResult{}, nil
		}
		c.Check(query, qt.Contains, "t.temporal_type")
		return dbtest.QueryResult{Columns: []string{"schema", "name", "comment", "temporal_type"}, Rows: [][]driver.Value{
			{"dbo", "events", "", int64(2)}, {"dbo", "events_history", "", int64(1)}, {"dbo", "plain", "", int64(0)},
		}}, nil
	}
}

func temporalCleanupCatalog(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if !strings.Contains(query, "t.temporal_type") {
		return dbtest.QueryResult{}, nil
	}
	return dbtest.QueryResult{Columns: []string{"schema", "name", "temporal_type"},
		Rows: [][]driver.Value{{"dbo", "history", int64(1)}, {"dbo", "live", int64(2)}}}, nil
}

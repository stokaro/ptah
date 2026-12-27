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
	db := dbtest.Open(t, temporalCatalog)
	reader := NewSQLServerReader(db.SQL, "dbo")
	_, err := reader.ReadSchemaContext(readscope.LeaveOutWithFlag(t.Context()))
	c.Assert(err, qt.ErrorMatches, ".*events.*system-versioned.*--exclude.*events_history.*")
}

func TestSQLServerReadExcludesBothTemporalTables(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, temporalCatalog)
	reader := NewSQLServerReader(db.SQL, "dbo")
	excluded := readscope.Selecting(t.Context(), func(read readscope.Read) []bool {
		keep := make([]bool, len(read.Objects))
		for i, object := range read.Objects {
			keep[i] = object.Name == "plain"
		}
		return keep
	})
	_, err := reader.ReadSchemaContext(excluded)
	c.Assert(err, qt.IsNil)
}

func TestSQLServerReaderRefusesUnsupportedTriggerOptionsByName(t *testing.T) {
	tests := []struct {
		option string
		values []driver.Value
	}{
		{"WITH EXECUTE AS", []driver.Value{false, false, int64(0), int64(0), int64(-2), nil}},
		{"NOT FOR REPLICATION", []driver.Value{false, true, int64(0), int64(0), nil, nil}},
		{"WITH ENCRYPTION", []driver.Value{false, false, int64(1), int64(1), nil, nil}},
		{"disabled", []driver.Value{true, false, int64(0), int64(0), nil, nil}},
	}
	for _, test := range tests {
		t.Run(test.option, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, triggerOptionsCatalog(c, test.values))
			reader := NewSQLServerReader(db.SQL, "dbo")
			_, err := reader.ReadSchemaContext(readscope.LeaveOutWithFlag(t.Context()))
			c.Assert(err, qt.ErrorMatches, ".*audit.*"+test.option+".*--exclude.*events.audit.*")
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

func triggerOptionsCatalog(c *qt.C, values []driver.Value) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if !strings.Contains(query, "sys.sql_modules AS m") || !strings.Contains(query, "sys.triggers AS tr") {
			return dbtest.QueryResult{}, nil
		}
		c.Check(query, qt.Contains, "tr.is_disabled")
		c.Check(query, qt.Contains, "tr.is_not_for_replication")
		c.Check(query, qt.Contains, "m.execute_as_principal_id")
		c.Check(query, qt.Contains, "IsEncrypted")
		return dbtest.QueryResult{Columns: []string{"schema", "table", "trigger", "disabled", "replication", "encrypted", "hidden", "principal_id", "principal"},
			Rows: [][]driver.Value{append([]driver.Value{"dbo", "events", "audit"}, values...)}}, nil
	}
}

func temporalCatalog(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "SELECT s.name, t.name, COALESCE(ep.value"):
		return dbtest.QueryResult{Columns: []string{"schema", "name", "comment"}, Rows: [][]driver.Value{
			{"dbo", "events", ""}, {"dbo", "events_history", ""}, {"dbo", "plain", ""},
		}}, nil
	case strings.Contains(query, "t.temporal_type"):
		return dbtest.QueryResult{Columns: []string{"schema", "name", "temporal_type", "partner_schema", "partner_name"}, Rows: [][]driver.Value{
			{"dbo", "events", int64(2), "dbo", "events_history"}, {"dbo", "events_history", int64(1), "dbo", "events"},
		}}, nil
	}
	return dbtest.QueryResult{}, nil
}

func temporalCleanupCatalog(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if !strings.Contains(query, "t.temporal_type") {
		return dbtest.QueryResult{}, nil
	}
	return dbtest.QueryResult{Columns: []string{"schema", "name", "temporal_type"},
		Rows: [][]driver.Value{{"dbo", "history", int64(1)}, {"dbo", "live", int64(2)}}}, nil
}

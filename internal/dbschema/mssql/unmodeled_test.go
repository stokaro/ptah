package mssql_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mssql"
	"ptah.run/internal/readscope"
)

// answeringMarked scripts the catalog read whose query holds mark, and answers
// every other one with no rows.
func answeringMarked(mark string, columns []string, rows ...[]driver.Value) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if !strings.Contains(query, mark) {
			return dbtest.QueryResult{}, nil
		}
		return dbtest.QueryResult{Columns: columns, Rows: rows}, nil
	}
}

// TestReader_NamesAnIndexOfAnotherKind reads the indexes no declaration can
// state. Each is named with its kind and leaves with its table. Among the
// indexes, a columnstore index has no key column, and a plan drops it.
func TestReader_NamesAnIndexOfAnotherKind(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringMarked("i.name, i.type_desc", []string{"schema_name", "table_name", "name", "type_desc"},
		[]driver.Value{"dbo", "t", "ix_cs", "NONCLUSTERED COLUMNSTORE"},
		[]driver.Value{"sales", "t", "ix_g", "SPATIAL"}))
	const reason = "Ptah does not model an index of this kind, so SQL written from this read leaves it out, and only a drop of its table removes it"

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

	c.Assert(err, qt.IsNil)
	c.Assert(live.Indexes, qt.HasLen, 0)
	c.Assert(live.UnmodeledObjects, qt.DeepEquals, []catalog.UnmodeledObject{
		{Kind: "nonclustered columnstore index", Name: "t.ix_cs", Table: "t", Reason: reason},
		{Kind: "spatial index", Schema: "sales", Name: "t.ix_g", Table: "t", Reason: reason},
	})
}

var temporalColumns = []string{"schema_name", "table_name", "temporal_type", "owner_schema", "owner_name"}

// TestReader_RefusesIncompleteSystemPeriod_FailurePath refuses the table and its
// history table, each by name, so an exclusion of the first alone does not leave
// the second to a plan that drops it.
func TestReader_RefusesIncompleteSystemPeriod_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		row     []driver.Value
		wantErr string
	}{
		{name: "the table", row: []driver.Value{"dbo", "price", int64(2), "dbo", "price_history"},
			wantErr: `.*table "dbo\.price" is system-versioned \(SYSTEM_VERSIONING = ON\), but its period or history metadata is incomplete; ` +
				`leave it out of the run with --exclude 'dbo\.price' --exclude 'dbo\.price_history'`},
		{name: "its history", row: []driver.Value{"hist", "price_log", int64(1), "dbo", "price"},
			wantErr: `.*table "hist\.price_log" holds the history of the system-versioned table "dbo\.price", whose period metadata is incomplete; ` +
				`leave it out of the run with --exclude 'hist\.price_log' --exclude 'dbo\.price'`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, answeringMarked("t.temporal_type", temporalColumns, test.row))

			live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(readscope.LeaveOutWithFlag(t.Context()))

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(live, qt.IsNil)
		})
	}
}

// TestReader_ReadsBesideASystemVersionedTable_HappyPath reads a database whose
// selection leaves both tables out, and one of which nothing is written or
// compared.
func TestReader_ReadsBesideASystemVersionedTable_HappyPath(t *testing.T) {
	leftOut := func(ctx context.Context) context.Context {
		return readscope.Selecting(ctx, func(read readscope.Read) []bool { return make([]bool, len(read.Objects)) })
	}
	tests := []struct {
		name string
		mark func(context.Context) context.Context
	}{
		{name: "both tables left out", mark: leftOut},
		{name: "both tables left out of a dev database", mark: func(ctx context.Context) context.Context { return readscope.Authored(leftOut(ctx)) }},
		{name: "a report", mark: readscope.Report},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, answeringMarked("t.temporal_type", temporalColumns,
				[]driver.Value{"dbo", "price", int64(2), nil, nil}, []driver.Value{"dbo", "price_history", int64(1), "dbo", "price"}))

			_, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(test.mark(t.Context()))

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestReader_NamesATableWithAPeriod names a table that has a period and no
// versioning, whose columns a description creates as ordinary ones.
func TestReader_NamesATableWithAPeriod(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringMarked("t.temporal_type", temporalColumns, []driver.Value{"dbo", "per", int64(0), nil, nil}))

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

	c.Assert(err, qt.IsNil)
	c.Assert(live.UnmodeledObjects, qt.HasLen, 1)
	c.Assert(live.UnmodeledObjects[0].Kind, qt.Equals, "system-time period")
	c.Assert(live.UnmodeledObjects[0].Table, qt.Equals, "per")
}

// TestWriter_TurnsVersioningOffBeforeItDropsTheTables empties a schema that holds
// a system-versioned table. The history table sorts first here, and SQL Server
// refuses to drop either while versioning is on.
func TestWriter_TurnsVersioningOffBeforeItDropsTheTables(t *testing.T) {
	c := qt.New(t)
	var ran []string
	db := dbtest.OpenWithExec(t, answeringMarked("FROM sys.tables AS t", []string{"schema_name", "table_name", "type"},
		[]driver.Value{"dbo", "a_history", int64(1)}, []driver.Value{"dbo", "price", int64(2)}),
		func(query string, _ []driver.NamedValue) (driver.Result, error) {
			ran = append(ran, query)
			return driver.RowsAffected(0), nil
		})

	err := mssql.NewSQLServerWriter(db.SQL, "dbo").DropAllTables(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(ran, qt.DeepEquals, []string{
		"ALTER TABLE [dbo].[price] SET (SYSTEM_VERSIONING = OFF)",
		"DROP TABLE IF EXISTS [dbo].[a_history]",
		"DROP TABLE IF EXISTS [dbo].[price]",
	})
}

// qualifiedLedgerType matches a ledger_type that names its table. SQL Server
// resolves such a name in that table alone.
var qualifiedLedgerType = regexp.MustCompile(`(?i)\b\w+\.ledger_type`)

// outerLedgerType matches the constant a query gives the name, which the server
// resolves an unqualified ledger_type to where the table has no such column.
var outerLedgerType = regexp.MustCompile(`(?i)\bSELECT 0 AS ledger_type\b`)

// answeringSQLServer2019 is a server whose sys.tables has no ledger_type: it
// refuses a query that asks a table for the column, and one that gives the name
// no other meaning. It holds nothing.
func answeringSQLServer2019(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if qualifiedLedgerType.MatchString(query) || strings.Contains(query, "ledger_type") && !outerLedgerType.MatchString(query) {
		return dbtest.QueryResult{}, errors.New("mssql: Invalid column name 'ledger_type'. (207)")
	}
	return dbtest.QueryResult{}, nil
}

// TestWriter_ListsObjectsWhereTablesHaveNoLedgerType lists what a reset of a dev
// database drops, which the check that the database is clean does first.
func TestWriter_ListsObjectsWhereTablesHaveNoLedgerType(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringSQLServer2019)

	objects, err := mssql.NewSQLServerWriter(db.SQL, "dbo").ResetObjects(t.Context(), dbreset.Scope{})

	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.HasLen, 0)
}

// TestReader_RefusesASnapshotWithoutAnIndex_FailurePath refuses the snapshot a
// checkpoint is made of where a table has a columnstore index. The checkpoint
// replaces the migration that creates the index, and nothing would create it. An
// XML index is named and stops nothing.
func TestReader_RefusesASnapshotWithoutAnIndex_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringMarked("i.name, i.type_desc", []string{"schema_name", "table_name", "name", "type_desc"},
		[]driver.Value{"dbo", "t", "ix_x", "XML"}, []driver.Value{"dbo", "t", "ix_cs", "NONCLUSTERED COLUMNSTORE"}))
	ctx := readscope.LeaveOutWithFlag(readscope.Snapshot(t.Context()))

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(ctx)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*nonclustered columnstore index "dbo\.t\.ix_cs" cannot be written, `+
		`and what is written from this read would lack it; leave it out of the run with --exclude 'dbo\.t'`)
	c.Assert(live, qt.IsNil)
}

// TestReader_SnapshotsBesideAnXMLIndex_HappyPath goes on beside an index whose
// loss the reader names in a warning.
func TestReader_SnapshotsBesideAnXMLIndex_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringMarked("i.name, i.type_desc", []string{"schema_name", "table_name", "name", "type_desc"},
		[]driver.Value{"dbo", "t", "ix_x", "XML"}))

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(readscope.Snapshot(t.Context()))

	c.Assert(err, qt.IsNil)
	c.Assert(live.UnmodeledObjects, qt.HasLen, 1)
}

// answeringThreeTables scripts a server that holds the pair of a system-versioned
// table and a table beside it.
func answeringThreeTables(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(query, "COALESCE(ep.value, '')") && strings.Contains(query, "FROM sys.tables AS t") && !strings.Contains(query, "sys.columns") {
		return dbtest.QueryResult{Columns: []string{"schema_name", "name", "comment"},
			Rows: [][]driver.Value{{"dbo", "other", ""}, {"dbo", "price", ""}, {"dbo", "price_history", ""}}}, nil
	}
	return answeringMarked("t.temporal_type", temporalColumns, []driver.Value{"dbo", "price", int64(2), "dbo", "price_history"},
		[]driver.Value{"dbo", "price_history", int64(1), "dbo", "price"})(query, args)
}

// TestReader_LeavesASystemVersionedTableOutBesideAKeptOne reads under an include
// selector that keeps another table, which leaves the pair out.
func TestReader_LeavesASystemVersionedTableOutBesideAKeptOne(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringThreeTables)
	ctx := atlasfilter.ReadScope(t.Context(), must.Must(builtin.New()).Selections(), nil, []string{"other"})

	_, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(ctx)

	c.Assert(err, qt.IsNil)
}

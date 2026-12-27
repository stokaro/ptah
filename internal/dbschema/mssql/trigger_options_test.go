package mssql_test

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mssql"
	"ptah.run/internal/readscope"
)

// answeringTrigger scripts a server that holds the trigger dbo.tr on dbo.t, with
// the options row the server answers for it.
func answeringTrigger(options ...driver.Value) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "tr.is_not_for_replication"):
			return dbtest.QueryResult{Columns: []string{"schema_name", "table_name", "name", "is_disabled", "is_not_for_replication",
				"encrypted", "hidden", "execute_as_principal_id", "principal"},
				Rows: [][]driver.Value{append([]driver.Value{"dbo", "t", "tr"}, options...)}}, nil
		case strings.Contains(query, "sys.trigger_events"):
			return dbtest.QueryResult{Columns: []string{"schema_name", "name", "table_name", "definition", "timing", "event"},
				Rows: [][]driver.Value{{"dbo", "tr", "t", "CREATE TRIGGER dbo.tr ON dbo.t AFTER INSERT AS SELECT 1", "AFTER", "INSERT"}}}, nil
		}
		return dbtest.QueryResult{}, nil
	}
}

// TestReader_RefusesATriggerItCannotWriteBack_FailurePath refuses each option a
// schema file is refused for, and a disabled trigger, naming the trigger and
// what it states.
func TestReader_RefusesATriggerItCannotWriteBack_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		options []driver.Value
		want    string
	}{
		{name: "its owner", options: []driver.Value{false, false, int64(0), int64(0), int64(-2), nil}, want: "is created WITH EXECUTE AS OWNER, .*"},
		{name: "a principal", options: []driver.Value{false, false, int64(0), int64(0), int64(5), "runner"}, want: "is created WITH EXECUTE AS 'runner', .*"},
		{name: "replication", options: []driver.Value{false, true, int64(0), int64(0), nil, nil}, want: "is created NOT FOR REPLICATION, .*"},
		{name: "a disabled trigger", options: []driver.Value{true, false, int64(0), int64(0), nil, nil}, want: "is disabled, .*"},
		{name: "encryption", options: []driver.Value{false, false, int64(1), int64(1), nil, nil}, want: "is created WITH ENCRYPTION, .*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, answeringTrigger(test.options...))

			live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*trigger "dbo\.tr" on table "dbo\.t" `+test.want)
			c.Assert(live, qt.IsNil)
		})
	}
}

// TestReader_ReadsBesideATriggerItCannotWriteBack_HappyPath reads the database
// where the run leaves the trigger out, and where nothing is written or
// compared.
func TestReader_ReadsBesideATriggerItCannotWriteBack_HappyPath(t *testing.T) {
	leftOut := func(ctx context.Context) context.Context {
		return readscope.Selecting(ctx, func(read readscope.Read) []bool { return make([]bool, len(read.Objects)) })
	}
	for _, test := range []struct {
		name string
		mark func(context.Context) context.Context
	}{
		{name: "left out", mark: leftOut},
		{name: "left out of a dev database", mark: func(ctx context.Context) context.Context { return readscope.Authored(leftOut(ctx)) }},
		{name: "a report", mark: readscope.Report},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, answeringTrigger(false, false, int64(0), int64(0), int64(-2), nil))

			_, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(test.mark(t.Context()))

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestReader_NamesATriggerWhoseBodyItMayNotRead goes on where the connection
// lacks VIEW DEFINITION on a trigger, as a read-only login does, and says that
// the trigger is read without its body.
func TestReader_NamesATriggerWhoseBodyItMayNotRead(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringTrigger(false, false, int64(0), int64(1), nil, nil))

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

	c.Assert(err, qt.IsNil)
	c.Assert(live.Triggers, qt.HasLen, 1)
	c.Assert(live.UnmodeledObjects, qt.HasLen, 1)
	c.Assert(live.UnmodeledObjects[0].Kind, qt.Equals, "trigger body")
	c.Assert(live.UnmodeledObjects[0].Name, qt.Equals, "t.tr")
}

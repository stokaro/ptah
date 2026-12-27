package mssql_test

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasfilter"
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
		{name: "disabled with a hidden body", options: []driver.Value{true, false, int64(0), int64(1), nil, nil}, want: "is disabled, .*"},
		{name: "replication with a hidden body", options: []driver.Value{false, true, int64(0), int64(1), nil, nil}, want: "is created NOT FOR REPLICATION, .*"},
		{name: "owner with a hidden body", options: []driver.Value{false, false, int64(0), int64(1), int64(-2), nil}, want: "is created WITH EXECUTE AS OWNER, .*"},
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

// answeringATriggerBesideTables is [answeringTrigger] on a server that lists the
// tables t and other, with a disabled trigger tr on t.
func answeringATriggerBesideTables(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(query, "COALESCE(ep.value, '')") && strings.Contains(query, "FROM sys.tables AS t") && !strings.Contains(query, "sys.columns") {
		return dbtest.QueryResult{Columns: []string{"schema_name", "name", "comment"},
			Rows: [][]driver.Value{{"dbo", "other", ""}, {"dbo", "t", ""}}}, nil
	}
	return answeringTrigger(true, false, int64(0), int64(0), nil, nil)(query, args)
}

// TestReader_LeavesATriggerOutWithItsTable reads under the selectors of a run.
// One that leaves the table out leaves the trigger out with it, and so does one
// that keeps another table alone.
func TestReader_LeavesATriggerOutWithItsTable(t *testing.T) {
	selections := must.Must(builtin.New()).Selections()
	for _, test := range []struct {
		name             string
		exclude, include []string
	}{
		{name: "the table", exclude: []string{"t"}},
		{name: "the table with its schema", exclude: []string{"dbo.t"}},
		{name: "the trigger", exclude: []string{"t.tr"}},
		{name: "another table kept", include: []string{"other"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, answeringATriggerBesideTables)

			_, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(atlasfilter.ReadScope(t.Context(), selections, test.exclude, test.include))

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestReader_KeepsATriggerASelectorDoesNotName_FailurePath still refuses the
// trigger where the selectors leave out something else.
func TestReader_KeepsATriggerASelectorDoesNotName_FailurePath(t *testing.T) {
	for _, exclude := range []string{"other", "t.another"} {
		t.Run(exclude, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, answeringATriggerBesideTables)
			ctx := atlasfilter.ReadScope(t.Context(), must.Must(builtin.New()).Selections(), []string{exclude}, nil)

			_, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(ctx)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
		})
	}
}

// TestReader_SaysHowToLeaveATriggerOut ends the refusal with what the run's
// command offers: its flag, the project file it reads, or nothing.
func TestReader_SaysHowToLeaveATriggerOut(t *testing.T) {
	const refusal = `.*trigger "dbo\.tr" on table "dbo\.t" is disabled, and Ptah does not write the status of a trigger on SQL Server`
	for _, test := range []struct {
		name, advice string
		mark         func(context.Context) context.Context
	}{
		{name: "a flag", advice: `; leave it out of the run with --exclude 't\.tr'`, mark: readscope.LeaveOutWithFlag},
		{name: "a project file", advice: `; leave it out of the run: add "t\.tr" to exclude in atlas\.hcl`,
			mark: func(ctx context.Context) context.Context { return readscope.LeaveOutWithSetting(ctx, "atlas.hcl") }},
		{name: "no way", mark: func(ctx context.Context) context.Context { return ctx }},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, answeringTrigger(true, false, int64(0), int64(0), nil, nil))

			_, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(test.mark(t.Context()))

			c.Assert(err, qt.ErrorMatches, refusal+test.advice)
		})
	}
}

// TestReader_NamesATriggerInAReport goes on in a read that only reports, and
// names what the trigger states, so that a verification says what it did not
// compare.
func TestReader_NamesATriggerInAReport(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringTrigger(true, false, int64(0), int64(0), nil, nil))
	ctx, noted := readscope.Noting(t.Context())

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchemaContext(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(live.UnmodeledObjects, qt.DeepEquals, []catalog.UnmodeledObject{{
		Kind: "trigger option", Name: "t.tr", Table: "t",
		Reason: "the trigger is disabled, and Ptah does not write the status of a trigger on SQL Server",
	}})
	c.Assert(noted.Partials(), qt.HasLen, 1)
	c.Assert(noted.Partials()[0].Object, qt.Equals, readscope.Object{Kind: readscope.Triggers, Schema: "dbo", Table: "t", Name: "tr"})
}

package clickhouse_test

import (
	"bytes"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/readscope"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/serverdiag"
)

// viewsOver answers the reader's queries as clickHouseViewReaderQuery does, with
// one plain and one materialized view that read from relation.
func viewsOver(relation string) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		result, err := clickHouseViewReaderQuery(query, args)
		for _, row := range result.Rows {
			for i, value := range row {
				if text, isText := value.(string); isText {
					row[i] = strings.NewReplacer("analytics.users", relation).Replace(text)
				}
			}
		}
		return result, err
	}
}

// TestReaderReadSchema_ReadsAViewWithoutItsCredential reads views whose query
// holds a credential. ClickHouse 26.12 prints [HIDDEN] in its place, and 24.10
// prints the login of an address, which the read hides. A warning names both
// views, and neither it nor the read holds the credential.
func TestReaderReadSchema_ReadsAViewWithoutItsCredential(t *testing.T) {
	tests := []struct{ name, stored, want, part string }{
		{
			name:   "hidden by the server",
			stored: "postgresql('h:5432', 'db', 't', 'u', '[HIDDEN]')",
			want:   "postgresql('h:5432', 'db', 't', 'u', '[HIDDEN]')",
			part:   "the credential in postgresql(...)",
		},
		{
			name:   "printed by the server",
			stored: "url('http://u:" + "S3cret@h/x.csv', 'CSV', 'id UInt64, name String, active Bool')",
			want:   "url('http://[HIDDEN]@h/x.csv', 'CSV', 'id UInt64, name String, active Bool')",
			part:   "the credential in url(...), which Ptah compares and does not show",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, viewsOver(test.stored))
			var logged bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })

			schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(schema.Views[0].Body, qt.Equals, "SELECT id, name FROM "+test.want+" WHERE active = true")
			c.Assert(schema.MatViews[0].Body, qt.Equals, "SELECT count() AS c FROM "+test.want)
			c.Assert(logged.String(), qt.Contains, "level=WARN")
			c.Assert(logged.String(), qt.Contains, `objects="[view active_users (`+test.part+`) materialized view user_counts (`+test.part+`)]"`)
			c.Assert(logged.String(), qt.Not(qt.Contains), "S3cret")
		})
	}
}

// A snapshot creates the database again somewhere else, and a view with [HIDDEN]
// for a password is not the view.
func TestSnapshotReadRefusesAViewWithACredential_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, viewsOver("url('http://u:"+"S3cret@h/x.csv', 'CSV', 'id UInt64')"))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(readscope.Snapshot(t.Context()))

	c.Assert(schema, qt.IsNil)
	c.Assert(err, qt.ErrorMatches, `clickhouse: a snapshot of the database would leave out what the read could not establish: `+
		`view active_users: the credential in url\(\.\.\.\), which Ptah compares and does not show \(the server hides it; keep the credentials in a ClickHouse named collection .*\) and `+
		`materialized view user_counts: the credential in url\(\.\.\.\), which Ptah compares and does not show \(the server hides it; .*\)`)
}

// TestWriterExecuteSQL_HidesACredentialInAFailure_FailurePath runs a statement
// the server refuses. 24.10 quotes the statement in its answer, so the message
// and the server's own field both lose the credential, and the chain keeps the
// server's error. The command the statement belongs to hides it as well, in a text
// of its own.
func TestWriterExecuteSQL_HidesACredentialInAFailure_FailurePath(t *testing.T) {
	c := qt.New(t)
	const statement = "CREATE VIEW v AS SELECT nosuch FROM s3('http://h/x.csv', 'K', 'S3cretKey', 'CSV', 'id UInt64')"
	const shown = "CREATE VIEW v AS SELECT nosuch FROM s3('http://h/x.csv', 'K', '[HIDDEN]', 'CSV', 'id UInt64')"
	refusal := errors.New("Unknown identifier nosuch in " + statement + ", key S3cretKey")
	db := dbtest.OpenWithExec(t, clickHouseViewReaderQuery, func(string, []driver.NamedValue) (driver.Result, error) { return nil, refusal })

	ctx := dburldisplay.WithErrorRedaction(t.Context())

	err := clickhouse.NewClickHouseWriter(db.SQL, "analytics").ExecuteSQL(ctx, statement)

	c.Assert(err, qt.ErrorIs, refusal)
	c.Assert(err.Error(), qt.Equals, "clickhouse: SQL execution failed: Unknown identifier nosuch in "+shown+", key [HIDDEN]\nSQL: "+shown)
	c.Assert(dburldisplay.RedactRecordedText(ctx, "the plan stopped at "+statement), qt.Equals, "the plan stopped at "+shown)
	var redactor serverdiag.Redactor
	c.Assert(err, qt.ErrorAs, &redactor)
	c.Assert(redactor.RedactServerText("the key S3cretKey"), qt.Equals, "the key [HIDDEN]")
	c.Assert(fmt.Sprintf("%#v", redactor), qt.Not(qt.Contains), "S3cretKey")
}

// namedCollectionServer records each statement it is sent and refuses it with a
// message that quotes the statement, cut inside the value.
func namedCollectionServer(sent *[]string) dbtest.ExecHandler {
	return func(query string, _ []driver.NamedValue) (driver.Result, error) {
		*sent = append(*sent, query)
		return nil, &clickhousedriver.Exception{Code: 62, Message: "Syntax error: failed at position 33: " + query[:len(query)-4] + "..."}
	}
}

// TestWriterExecuteSQL_WritesAValueOfANamedCollection sends the value in place
// of the variable the statement names, and shows it in no text about the
// statement: not in the error and not in the server's own fields.
func TestWriterExecuteSQL_WritesAValueOfANamedCollection(t *testing.T) {
	c := qt.New(t)
	const statement = "CREATE NAMED COLLECTION c AS pw = $PTAH_SECRET_PW"
	var sent []string
	db := dbtest.OpenWithExec(t, clickHouseViewReaderQuery, namedCollectionServer(&sent))
	writer := clickhouse.NewClickHouseWriter(db.SQL, "analytics")
	ctx := rolepassword.With(c.Context(), map[string]string{"PTAH_SECRET_PW": "S3cret'word"})

	err := writer.ExecuteSQL(ctx, statement)

	c.Assert(sent, qt.DeepEquals, []string{`CREATE NAMED COLLECTION c AS pw = 'S3cret\'word'`})
	c.Assert(err, qt.ErrorMatches, `(?s).*\nSQL: CREATE NAMED COLLECTION c AS pw = \$PTAH_SECRET_PW`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "S3cret")
	var redactor serverdiag.Redactor
	c.Assert(err, qt.ErrorAs, &redactor)
	c.Assert(redactor.RedactServerText("near 'S3cret\\'wo"), qt.Equals, "near ***")
	// A dump of its fields shows no value, and logging it shows its message, in the
	// text and in the JSON form.
	c.Assert(fmt.Sprintf("%#v", redactor), qt.Not(qt.Contains), "S3cret")
	var logged bytes.Buffer
	for _, handler := range []slog.Handler{slog.NewTextHandler(&logged, nil), slog.NewJSONHandler(&logged, nil)} {
		slog.New(handler).Warn("the statement failed", "error", err)
		slog.New(handler).Warn("the statement failed", slog.Group("run", "error", fmt.Errorf("wrapped: %w", err)))
	}
	c.Assert(strings.Count(logged.String(), "SQL: CREATE NAMED COLLECTION c AS pw = $PTAH_SECRET_PW"), qt.Equals, 4)
	c.Assert(logged.String(), qt.Not(qt.Contains), "S3cret")
	c.Assert(logged.String(), qt.Not(qt.Contains), "word")
}

func TestWriterCheckStatement_NamedCollection(t *testing.T) {
	c := qt.New(t)
	writer := clickhouse.NewClickHouseWriter(dbtest.OpenOneConnection(t, clickHouseViewReaderQuery).SQL, "analytics")
	const statement = "CREATE NAMED COLLECTION c AS pw = $PTAH_SECRET_PW"

	c.Assert(writer.CheckStatement(c.Context(), statement), qt.ErrorMatches, "a value of a named collection comes from the environment variable PTAH_SECRET_PW, which is not set")
	c.Assert(writer.CheckStatement(rolepassword.With(c.Context(), map[string]string{"PTAH_SECRET_PW": "x"}), statement), qt.IsNil)
	writer.SetDryRun(true)
	c.Assert(writer.CheckStatement(c.Context(), statement), qt.IsNil)
}

package sqlserverexec_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverexec"
)

func TestResolvedTableComment_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		comment sqlserverexec.ResolvedTableComment
	}{
		{name: "add a table comment", comment: sqlserverexec.ResolvedTableComment{Table: "t", Value: "table's description"}},
		{name: "update a column comment", comment: sqlserverexec.ResolvedTableComment{
			Table: "t]wide", Column: "date", Value: "column description", Replace: true,
		}},
		{name: "drop a column comment", comment: sqlserverexec.ResolvedTableComment{Table: "t", Column: "label"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			call, ok := sqlserverexec.ReadResolvedSchemaCall(test.comment.Statement())
			c.Assert(ok, qt.IsTrue)

			decoded, ok := sqlserverexec.ReadResolvedTableComment(call)

			c.Assert(ok, qt.IsTrue)
			c.Assert(decoded, qt.Equals, test.comment)
		})
	}
}

func TestReadResolvedTableComment_FailurePath(t *testing.T) {
	c := qt.New(t)
	call, ok := sqlserverexec.ReadResolvedSchemaCall(sqlserverexec.ResolvedTableComment{Table: "items", Value: "description"}.Statement())
	c.Assert(ok, qt.IsTrue)
	tests := []struct {
		name string
		call sqlserverexec.ResolvedSchemaCall
	}{
		{name: "another table", call: sqlserverexec.ResolvedSchemaCall{Table: "notes", Call: call.Call}},
		{name: "an explicit schema", call: sqlserverexec.ResolvedSchemaCall{
			Table: "items", Call: strings.Replace(call.Call, sqlserverexec.SchemaVariable, "N'dbo'", 1),
		}},
		{name: "two statements", call: sqlserverexec.ResolvedSchemaCall{Table: "items", Call: call.Call + " PRINT N'finished';"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			decoded, ok := sqlserverexec.ReadResolvedTableComment(test.call)
			c.Assert(ok, qt.IsFalse)
			c.Assert(decoded, qt.Equals, sqlserverexec.ResolvedTableComment{})
		})
	}
}

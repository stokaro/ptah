package dbmatesql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbmatesql"
)

// The lines below are the ones dbmate's own parser reads as a directive and as
// a comment.
func TestDirectiveOf(t *testing.T) {
	tests := []struct {
		line          string
		wantDirection dbmatesql.Direction
		wantOptions   string
		wantOK        bool
	}{
		{line: "-- migrate:up", wantDirection: dbmatesql.Up, wantOK: true},
		{line: "--migrate:down", wantDirection: dbmatesql.Down, wantOK: true},
		{line: "-- \t migrate:down \r", wantDirection: dbmatesql.Down, wantOK: true},
		{line: "-- migrate:up transaction:false", wantDirection: dbmatesql.Up, wantOptions: "transaction:false", wantOK: true},
		{line: "-- migrate:up  a:b  transaction:false\r", wantDirection: dbmatesql.Up, wantOptions: "a:b  transaction:false", wantOK: true},
		{line: "-- migrate:upgrade"},
		{line: "-- migrate: copy the rows"},
		{line: "-- MIGRATE:UP"},
		{line: " -- migrate:up"},
		{line: "SELECT 1; -- migrate:down"},
	}
	for _, test := range tests {
		t.Run(test.line, func(t *testing.T) {
			c := qt.New(t)
			direction, options, ok := dbmatesql.DirectiveOf(test.line)
			c.Assert(ok, qt.Equals, test.wantOK)
			c.Assert(direction, qt.Equals, test.wantDirection)
			c.Assert(options, qt.Equals, test.wantOptions)
		})
	}
}

func TestSplit_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    []dbmatesql.Section
	}{
		{name: "no directive", content: "CREATE TABLE t (id int);\n"},
		{
			name:    "both directions",
			content: "-- migrate:up transaction:false\nA;\n\n-- migrate:down\nB;\n",
			want: []dbmatesql.Section{
				{Direction: dbmatesql.Up, SQL: "A;\n", NoTransaction: true},
				{Direction: dbmatesql.Down, SQL: "B;\n"},
			},
		},
		{
			name:    "the last of two values of an option",
			content: "-- migrate:up transaction:false transaction:true\nA;",
			want:    []dbmatesql.Section{{Direction: dbmatesql.Up, SQL: "A;"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := dbmatesql.Split(test.content)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestSplit_FailurePath(t *testing.T) {
	c := qt.New(t)
	got, err := dbmatesql.Split("SELECT 1;\n-- migrate:up\n")
	c.Assert(err, qt.ErrorMatches, `line 2: SQL stands above the first "-- migrate:up", .*`)
	c.Assert(got, qt.IsNil)
}

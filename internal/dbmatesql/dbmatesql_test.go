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
			name:    "an up section alone",
			content: "\ufeff-- migrate:up\n-- migrate: by hand\nA;\n",
			want:    []dbmatesql.Section{{Direction: dbmatesql.Up, SQL: "-- migrate: by hand\nA;\n"}},
		},
		{
			name:    "prose that names the word down in an up section alone",
			content: "-- migrate:up\n-- migrate: downtime tables first\n-- migrate: the down part\nA;\n",
			want: []dbmatesql.Section{{
				Direction: dbmatesql.Up, SQL: "-- migrate: downtime tables first\n-- migrate: the down part\nA;\n",
			}},
		},
		{
			name:    "a comment in the form of a directive above an up section alone",
			content: "-- migrate:rows\n-- migrate:up\nA;\n",
			want:    []dbmatesql.Section{{Direction: dbmatesql.Up, SQL: "A;\n"}},
		},
		{
			// dbmate runs the lines under the comment with the up section too.
			name:    "a comment in the form of a directive above the down section",
			content: "-- migrate:up\n-- migrate:rows\nA;\n-- migrate:down\n-- migrate:rows back\nB;\n",
			want: []dbmatesql.Section{
				{Direction: dbmatesql.Up, SQL: "-- migrate:rows\nA;"},
				{Direction: dbmatesql.Down, SQL: "-- migrate:rows back\nB;\n"},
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
	const up = "-- migrate:up\nCREATE TABLE a (id int);\n"
	tests := []struct {
		name    string
		content string
		wantErr string
	}{
		{
			name:    "SQL above the first directive",
			content: "SELECT 1;\n-- migrate:up\n",
			wantErr: `line 2: SQL stands above the first "-- migrate:up", .*`,
		},
		{
			name:    "a semicolon after the down directive",
			content: up + "-- migrate:down;\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate:down;", and no "-- migrate:down" follows the up section, .*`,
		},
		{
			name:    "a misspelled down directive",
			content: up + "-- migrate:dwon\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate:dwon", .*`,
		},
		{
			name:    "a directive of another name",
			content: up + "--migrate:rollback\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "--migrate:rollback", .*`,
		},
		{
			name:    "a semicolon after a down directive with a blank",
			content: up + "-- migrate: down;\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate: down;", .*`,
		},
		{
			name:    "a semicolon that stands alone after a down directive with a blank",
			content: up + "-- migrate: down ;\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate: down ;", .*`,
		},
		{
			name:    "a comment after a down directive with a blank",
			content: up + "-- migrate: down -- drop a\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate: down -- drop a", .*`,
		},
		{
			name:    "words after a down directive with a blank",
			content: up + "-- migrate: down (drop a)\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate: down \(drop a\)", .*`,
		},
		{
			name:    "a misspelled down directive with a semicolon that stands alone",
			content: up + "-- migrate: dwon ;\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate: dwon ;", .*`,
		},
		{
			name:    "a misspelled down directive with a blank",
			content: up + "-- migrate: dwon\r\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate: dwon", .*`,
		},
		{
			name:    "a misspelled down directive with a blank and an option",
			content: up + "-- migrate: dwon transaction:false\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate: dwon transaction:false", .*`,
		},
		{
			name:    "a directive of another name with a blank",
			content: up + "-- migrate: rollback\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate: rollback", .*`,
		},
		{
			name:    "a blank in front of the colon",
			content: up + "-- migrate :down;\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate has no directive "-- migrate :down;", .*`,
		},
		{
			name:    "a misspelled down directive of the second pair",
			content: up + "-- migrate:down\nDROP TABLE a;\n-- migrate:up\nCREATE TABLE b (id int);\n-- migrate:dwon\nDROP TABLE b;\n",
			wantErr: `line 7: dbmate has no directive "-- migrate:dwon", .*`,
		},
		{
			name:    "an indented directive",
			content: up + "  -- migrate:down\r\nDROP TABLE a;\n",
			wantErr: `line 3: dbmate reads "  -- migrate:down" as a comment, .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := dbmatesql.Split(test.content)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.IsNil)
		})
	}
}

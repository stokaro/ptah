package atlasmigrateimport_test

import (
	"cmp"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasmigrateimport"
)

const (
	gooseWithRollback     = "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Down\nDROP TABLE a;\n"
	dbmateWithRollback    = "-- migrate:up\nCREATE TABLE a (id int);\n-- migrate:down\nDROP TABLE a;\n"
	liquibaseWithRollback = "--liquibase formatted sql\n--changeset ann:1\nCREATE TABLE a (id int);\n" +
		"/* liquibase rollback\n/* undo */ DROP TABLE a;\n-- done */\n"
)

// TestCheckForeignRollbacks_FailurePath finds the rollback of a tool in a file
// that another layout runs whole.
func TestCheckForeignRollbacks_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		sql    string
		layout atlasmigrateimport.Format
		want   atlasmigrateimport.Format
	}{
		{name: "goose as atlas", sql: gooseWithRollback, layout: "atlas", want: "goose"},
		{name: "goose as dbmate", sql: gooseWithRollback, layout: "dbmate", want: "goose"},
		{
			name: "goose in the spelling Goose reads too", layout: "atlas", want: "goose",
			sql: "--+goose up\nCREATE TABLE a (id int);\n--+goose down\nDROP TABLE a;\n",
		},
		{
			name: "goose with a misspelled marker", layout: "atlas", want: "goose",
			sql: "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Dwon\nDROP TABLE a;\n",
		},
		{name: "dbmate as atlas", sql: dbmateWithRollback, layout: "atlas", want: "dbmate"},
		{name: "dbmate as goose", sql: dbmateWithRollback, layout: "goose", want: "dbmate"},
		{
			name: "dbmate with a misspelled marker", layout: "atlas", want: "dbmate",
			sql: "-- migrate:up\nCREATE TABLE a (id int);\n-- migrate:dwon\nDROP TABLE a;\n",
		},
		{name: "liquibase as atlas", sql: liquibaseWithRollback, layout: "atlas", want: "liquibase"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			migrations := fstest.MapFS{"1_a.sql": {Data: []byte(test.sql)}}

			err := atlasmigrateimport.CheckForeignRollbacks(migrations, map[string]string{"1_a.sql": "V1__a.sql"}, test.layout)

			var foreign *atlasmigrateimport.ForeignRollbackError
			c.Assert(err, qt.ErrorAs, &foreign)
			c.Assert(*foreign, qt.Equals, atlasmigrateimport.ForeignRollbackError{File: "V1__a.sql", Tool: test.want, Layout: test.layout})
		})
	}
}

// TestCheckForeignRollbacks_HappyPath accepts a file whose layout reads the
// markers in it, and a file with markers and nothing to undo. A project that
// moved to another layout can have left those.
func TestCheckForeignRollbacks_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		file   string
		sql    string
		layout atlasmigrateimport.Format
	}{
		{name: "goose as goose", sql: gooseWithRollback, layout: "goose"},
		{name: "dbmate as dbmate", sql: dbmateWithRollback, layout: "dbmate"},
		{name: "liquibase as liquibase", sql: liquibaseWithRollback, layout: "liquibase"},
		{name: "goose without a rollback", sql: "-- +goose Up\nCREATE TABLE a (id int);\n", layout: "atlas"},
		{name: "goose with an empty rollback", sql: "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Down\n-- none\n", layout: "atlas"},
		{name: "dbmate without a rollback", sql: "-- migrate:up\nCREATE TABLE a (id int);\n", layout: "atlas"},
		{name: "dbmate with an empty rollback", sql: "-- migrate:up\nCREATE TABLE a (id int);\n-- migrate:down\n\n", layout: "atlas"},
		{
			name: "a rollback block without the header of liquibase", layout: "atlas",
			sql: liquibaseWithRollback[len("--liquibase formatted sql\n"):],
		},
		{name: "plain SQL", sql: "-- moved here from goose\nCREATE TABLE a (id int); /* a */\n", layout: "atlas"},
		{name: "a file that is no migration", file: "notes.txt", sql: gooseWithRollback, layout: "atlas"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			migrations := fstest.MapFS{"1_a.sql": {Data: []byte("SELECT 1;\n")}}
			migrations[cmp.Or(test.file, "1_a.sql")] = &fstest.MapFile{Data: []byte(test.sql)}

			c.Assert(atlasmigrateimport.CheckForeignRollbacks(migrations, nil, test.layout), qt.IsNil)
		})
	}
}

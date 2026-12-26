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
		{
			name: "dbmate below other SQL", layout: "atlas", want: "dbmate",
			sql: "CREATE TABLE b (id int);\n" + dbmateWithRollback,
		},
		{
			name: "dbmate with a marker in capital letters", layout: "atlas", want: "dbmate",
			sql: "-- migrate:up\nCREATE TABLE a (id int);\n-- MIGRATE:DOWN\nDROP TABLE a;\n",
		},
		{
			name: "goose with the rollback first", layout: "atlas", want: "goose",
			sql: "-- +goose Down\nDROP TABLE a;\n-- +goose Up\nCREATE TABLE a (id int);\n",
		},
		{
			name: "goose with a block that nothing closes", layout: "atlas", want: "goose",
			sql: "-- +goose Up\n-- +goose StatementBegin\nCREATE TABLE a (id int);\n-- +goose Down\nDROP TABLE a;\n",
		},
		{
			name: "goose with a comment MySQL executes", layout: "atlas", want: "goose",
			sql: "-- +goose Up\nCREATE TABLE a (id int);\n/*!50000\n-- +goose Down\n*/ DROP TABLE a;\n",
		},
		{
			name: "goose behind a string that ends in a backslash", layout: "atlas", want: "goose",
			sql: "-- +goose Up\nINSERT INTO a VALUES ('C:\\');\n-- +goose Down\nDELETE FROM a WHERE p = 'x';\n",
		},
		{
			name: "goose behind an escaped quote", layout: "atlas", want: "goose",
			sql: "-- +goose Up\nINSERT INTO a VALUES ('it\\'s');\n-- +goose Down\nDELETE FROM a WHERE p = 'x';\n",
		},
		{name: "liquibase as atlas", sql: liquibaseWithRollback, layout: "atlas", want: "liquibase"},
		{
			name: "liquibase with a comment on the last line of the block", layout: "atlas", want: "liquibase",
			sql: "--liquibase formatted sql\n--changeset ann:1\nCREATE TABLE a (id int);\n/* liquibase rollback\n/* undo */ DROP TABLE a; */\n",
		},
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
		{name: "dbmate named below other SQL", sql: "CREATE TABLE b (id int);\n-- migrate:up is the marker of dbmate\nCREATE TABLE a (id int);\n", layout: "atlas"},
		{name: "dbmate with two migrations", sql: "-- migrate:up\nCREATE TABLE a (id int);\n-- MIGRATE:UP\nCREATE TABLE b (id int);\n", layout: "atlas"},
		{name: "goose with an empty rollback first", sql: "-- +goose Down\n-- +goose Up\nCREATE TABLE a (id int);\n", layout: "atlas"},
		{
			name: "dbmate with two pairs and empty rollbacks", layout: "atlas",
			sql: "-- migrate:up\nCREATE TABLE a (id int);\n-- migrate:down\n-- migrate:up\nCREATE TABLE b (id int);\n-- migrate:down\n",
		},
		{name: "goose with two migrations", sql: "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Up\nCREATE TABLE b (id int);\n", layout: "atlas"},
		{
			name: "goose with a comment in a block", layout: "atlas",
			sql: "-- +goose Up\n-- +goose StatementBegin\nCREATE TABLE a (\n-- +goose is what wrote this\nid int);\n-- +goose StatementEnd\n",
		},
		{name: "markers of goose in a block comment", sql: "/*\n" + gooseWithRollback + "*/\nCREATE TABLE a (id int);\n", layout: "atlas"},
		{name: "markers of goose in a string", sql: "INSERT INTO docs VALUES ('\n" + gooseWithRollback + "');\n", layout: "atlas"},
		{name: "markers of dbmate in a string", sql: "INSERT INTO docs VALUES ('it''s\n" + dbmateWithRollback + "');\n", layout: "atlas"},
		{name: "markers of dbmate in a block comment", sql: "/*\n" + dbmateWithRollback + "*/\nCREATE TABLE a (id int);\n", layout: "atlas"},
		{
			name: "liquibase with a comment in a rollback line", layout: "atlas",
			sql: "--liquibase formatted sql\n--changeset ann:1\nCREATE TABLE a (id int);\n--rollback /* undo */ DROP TABLE a;\n",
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

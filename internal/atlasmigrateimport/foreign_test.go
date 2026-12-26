package atlasmigrateimport_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasmigrateimport"
)

// TestForeignRollback finds the markers of a tool in a file that another layout
// reads, and none of its own.
func TestForeignRollback(t *testing.T) {
	const (
		goose     = "-- +goose Up\nCREATE TABLE a (id int);\n-- +goose Down\nDROP TABLE a;\n"
		dbmate    = "-- migrate:up\nCREATE TABLE a (id int);\n-- migrate:down\nDROP TABLE a;\n"
		liquibase = "--liquibase formatted sql\n--changeset ann:1\nCREATE TABLE a (id int);\n" +
			"/* liquibase rollback\n/* undo */ DROP TABLE a;\n-- done */\n"
	)
	tests := []struct {
		name       string
		sql        string
		layout     atlasmigrateimport.Format
		want       atlasmigrateimport.Format
		wantMarker string
	}{
		{name: "goose as atlas", sql: goose, layout: "atlas", want: "goose", wantMarker: "-- +goose Up"},
		{name: "goose as dbmate", sql: goose, layout: "dbmate", want: "goose", wantMarker: "-- +goose Up"},
		{name: "goose as goose", sql: goose, layout: "goose"},
		{
			name: "goose in the spelling Goose reads too", sql: "--+goose up\nCREATE TABLE a (id int);\n", layout: "atlas",
			want: "goose", wantMarker: "-- +goose Up",
		},
		{name: "dbmate as atlas", sql: dbmate, layout: "atlas", want: "dbmate", wantMarker: "-- migrate:up"},
		{name: "dbmate as goose", sql: dbmate, layout: "goose", want: "dbmate", wantMarker: "-- migrate:up"},
		{name: "dbmate as dbmate", sql: dbmate, layout: "dbmate"},
		{name: "liquibase as atlas", sql: liquibase, layout: "atlas", want: "liquibase", wantMarker: "/* liquibase rollback"},
		{name: "liquibase as liquibase", sql: liquibase, layout: "liquibase"},
		{name: "a rollback block without the header of liquibase", sql: liquibase[len("--liquibase formatted sql\n"):], layout: "atlas"},
		{name: "plain SQL", sql: "CREATE TABLE a (id int); /* a */\n", layout: "atlas"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, marker := atlasmigrateimport.ForeignRollback("1_a.sql", test.sql, test.layout)

			c.Assert(got, qt.Equals, test.want)
			c.Assert(marker, qt.Equals, test.wantMarker)
		})
	}
}

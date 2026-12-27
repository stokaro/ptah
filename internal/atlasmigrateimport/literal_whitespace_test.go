package atlasmigrateimport_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasmigrateimport"
)

func TestLoadFSPreservesLiteralBlankLines(t *testing.T) {
	const sql = "INSERT INTO notes VALUES (\"one\n\ntwo\");\n"
	tests := []struct {
		name   string
		layout atlasmigrateimport.Format
		path   string
		source string
		want   string
	}{
		{name: "golang-migrate", layout: atlasmigrateimport.FormatGolangMigrate,
			path: "1_notes.up.sql", source: sql, want: sql},
		{name: "Goose", layout: atlasmigrateimport.FormatGoose,
			path: "1_notes.sql", source: "-- +goose Up\n" + sql + "-- +goose Down\nDROP TABLE notes;\n", want: sql},
		{name: "dbmate", layout: atlasmigrateimport.FormatDBMate,
			path: "1_notes.sql", source: "-- migrate:up\n" + sql + "-- migrate:down\nDROP TABLE notes;\n", want: sql},
		{name: "Flyway", layout: atlasmigrateimport.FormatFlyway,
			path: "V1__notes.sql", source: sql, want: sql},
		{name: "Liquibase", layout: atlasmigrateimport.FormatLiquibase,
			path: "1_notes.sql", source: "--liquibase formatted sql\n--changeset app:1\n" + sql,
			want: "--changeset app:1\n" + sql},
		{name: "MySQL escaped quote before a multiline string", layout: atlasmigrateimport.FormatGolangMigrate,
			path: "1_notes.up.sql", source: "SELECT 'it\\'s';\nSELECT 'a\n\nb';\n",
			want: "SELECT 'it\\'s';\nSELECT 'a\n\nb';\n"},
		{name: "standard string ending in a backslash before a multiline string", layout: atlasmigrateimport.FormatGolangMigrate,
			path: "1_notes.up.sql", source: "SELECT 'backslash\\';\nSELECT 'a\n\nb';\n",
			want: "SELECT 'backslash\\';\nSELECT 'a\n\nb';\n"},
		{name: "PostgreSQL escape string before a multiline string", layout: atlasmigrateimport.FormatGoose,
			path: "1_notes.sql", source: "-- +goose Up\nSELECT E'don\\'t';\n\nSELECT 'a\n\nb';\n",
			want: "SELECT E'don\\'t';\nSELECT 'a\n\nb';\n"},
		{name: "double quotes and escaped double quotes", layout: atlasmigrateimport.FormatGolangMigrate,
			path: "1_notes.up.sql", source: "SELECT \"it\\\"s\n\nfine\";\n",
			want: "SELECT \"it\\\"s\n\nfine\";\n"},
		{name: "blank separator outside SQL tokens", layout: atlasmigrateimport.FormatGolangMigrate,
			path: "1_notes.up.sql", source: "SELECT 1;\n\nSELECT 2;\n",
			want: "SELECT 1;\nSELECT 2;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			loaded, err := atlasmigrateimport.LoadFS(fstest.MapFS{
				test.path: &fstest.MapFile{Data: []byte(test.source)},
			}, "migrations", test.layout)
			c.Assert(err, qt.IsNil)
			c.Assert(loaded.Entries, qt.HasLen, 1)
			c.Assert(string(loaded.Entries[0].Data), qt.Equals, test.want)
		})
	}
}

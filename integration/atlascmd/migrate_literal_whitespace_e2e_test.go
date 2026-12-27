//go:build integration

package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

func TestMigrateApplyForeignLayoutKeepsLiteralBlankLinesSQLite(t *testing.T) {
	tests := []struct {
		format string
		file   string
		header string
	}{
		{format: "golang-migrate", file: "1_notes.up.sql"},
		{format: "goose", file: "1_notes.sql", header: "-- +goose Up\n"},
		{format: "dbmate", file: "1_notes.sql", header: "-- migrate:up\n"},
		{format: "flyway", file: "V1__notes.sql"},
		{format: "liquibase", file: "1_notes.sql", header: "--liquibase formatted sql\n--changeset app:1\n"},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			ctx := t.Context()
			source := writeHashedLayoutDirectory(c, test.format, map[string]string{
				test.file: test.header + "CREATE TABLE notes (body text);\nINSERT INTO notes VALUES (\"one\n\ntwo\");\n",
			})
			sourceURL := "file://" + source + "?format=" + test.format
			target := "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "notes.db"))

			_, err := runCompat(c, "migrate", "apply", "--url", target, "--dir", sourceURL)

			c.Assert(err, qt.IsNil)
			conn, err := dbschema.ConnectToDatabase(ctx, target)
			c.Assert(err, qt.IsNil)
			t.Cleanup(func() { dbschema.CloseAndWarn(conn) })
			var body string
			c.Assert(conn.QueryRowContext(ctx, "SELECT body FROM notes").Scan(&body), qt.IsNil)
			c.Assert(body, qt.Equals, "one\n\ntwo")
		})
	}
}

func TestMigrateImportRetainsLiteralBlankLines(t *testing.T) {
	c := qt.New(t)
	const body = "CREATE TABLE notes (body text);\nINSERT INTO notes VALUES (\"one\n\ntwo\");\n"
	source := writeHashedLayoutDirectory(c, "golang-migrate", map[string]string{"1_notes.up.sql": body})
	target := c.TempDir()

	_, err := runCompat(c, "migrate", "import", "--from", "file://"+source+"?format=golang-migrate",
		"--to", "file://"+target)

	c.Assert(err, qt.IsNil)
	content, err := os.ReadFile(filepath.Join(target, "1_notes.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(string(content), qt.Equals, body)
}

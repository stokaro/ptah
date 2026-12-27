//go:build integration

package atlas_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

func TestMigrateApplyForeignLayoutKeepsLiteralBlankLinesMySQL(t *testing.T) {
	c := qt.New(t)
	target := createSkipMySQLDatabase(c, dbtarget.URL(t, dbtarget.MySQLAdmin), "ptah_literal_blank")
	const body = "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT);\n" +
		"INSERT INTO notes VALUES (1, 'it\\'s');\n" +
		"INSERT INTO notes VALUES (2, \"one\n\ntwo\");\n"
	assertLiteralAfterForeignApply(c, target, "golang-migrate", "1_notes.up.sql", body)
}

func TestMigrateApplyForeignLayoutKeepsLiteralBlankLinesPostgres(t *testing.T) {
	c := qt.New(t)
	target := newCleanGateDatabase(c, dbtarget.URL(t, dbtarget.PostgreSQL), nil)
	const body = "-- +goose Up\nCREATE TABLE notes (id INT PRIMARY KEY, body TEXT);\n" +
		"INSERT INTO notes VALUES (1, E'it\\'s');\n" +
		"INSERT INTO notes VALUES (2, 'one\n\ntwo');\n"
	assertLiteralAfterForeignApply(c, target, "goose", "1_notes.sql", body)
}

func assertLiteralAfterForeignApply(c *qt.C, target, layout, file, body string) {
	c.Helper()
	source := writeHashedLayoutDirectory(c, layout, map[string]string{file: body})
	_, err := runCompat(c, "migrate", "apply", "--url", target, "--dir", "file://"+source+"?format="+layout)
	c.Assert(err, qt.IsNil)

	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	var escaped, multiline string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT body FROM notes WHERE id = 1").Scan(&escaped), qt.IsNil)
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT body FROM notes WHERE id = 2").Scan(&multiline), qt.IsNil)
	c.Assert(escaped, qt.Equals, "it's")
	c.Assert(multiline, qt.Equals, "one\n\ntwo")
}

//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
)

func TestSQLiteCheckpointPreservesBlobStorageE2E(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"), []byte(`CREATE TABLE docs (id INTEGER PRIMARY KEY, body JSONB, value UUID);
INSERT INTO docs VALUES (1, jsonb('{"a":[1,2]}'), X'00FF01');
INSERT INTO docs VALUES (2, 'text', 'plain');`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.down.sql"), []byte("DROP TABLE docs;"), 0o600), qt.IsNil)
	shadow := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "shadow.db"))
	target := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "fresh.db"))

	checkpoint := runPtahIn(c, "migrations", "checkpoint", "--shadow-db", shadow, "--migrations-dir", dir, "--data-table", "docs")
	c.Assert(checkpoint.ExitCode, qt.Equals, 0, historyComment(checkpoint))
	up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))

	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var version, revisions int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT max(version), count(*) FROM schema_migrations WHERE state = 'applied'").
		Scan(&version, &revisions), qt.IsNil)
	c.Assert(version, qt.Equals, 2)
	c.Assert(revisions, qt.Equals, 1)
	var bodyType, body, valueType, value string
	err = conn.QueryRowContext(c.Context(), "SELECT typeof(body), json(body), typeof(value), hex(value) FROM docs WHERE id = 1").
		Scan(&bodyType, &body, &valueType, &value)
	c.Assert(err, qt.IsNil)
	c.Assert(bodyType, qt.Equals, "blob")
	c.Assert(body, qt.Equals, `{"a":[1,2]}`)
	c.Assert(valueType, qt.Equals, "blob")
	c.Assert(value, qt.Equals, "00FF01")
	err = conn.QueryRowContext(c.Context(), "SELECT typeof(body), body, typeof(value), value FROM docs WHERE id = 2").
		Scan(&bodyType, &body, &valueType, &value)
	c.Assert(err, qt.IsNil)
	c.Assert(bodyType, qt.Equals, "text")
	c.Assert(body, qt.Equals, "text")
	c.Assert(valueType, qt.Equals, "text")
	c.Assert(value, qt.Equals, "plain")
}

func TestSQLitePtahMigrationStoresLiteralTemplateBracesE2E(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	target := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "mail.db"))
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_mail.up.sql"), []byte(`
CREATE TABLE mail (subject TEXT NOT NULL DEFAULT 'Welcome to {{ .Env }}');
INSERT INTO mail DEFAULT VALUES;
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_mail.down.sql"), []byte("DROP TABLE mail;"), 0o600), qt.IsNil)

	up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--dir-format", "ptah")
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))

	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var subject string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT subject FROM mail").Scan(&subject), qt.IsNil)
	c.Assert(subject, qt.Equals, "Welcome to {{ .Env }}")
}

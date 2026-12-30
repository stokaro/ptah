//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // register pgx for database/sql

	"ptah.run/internal/dbtarget"
)

// A fresh database keeps this test independent of the schemas other suites
// create. Replaying a second time catches a baseline that survives release.
func TestPreparedPostgresDevE2E(t *testing.T) {
	raw := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	admin, err := sql.Open("pgx", raw)
	c.Assert(err, qt.IsNil)
	defer admin.Close()
	dbName := fmt.Sprintf("ptah_prepared_%d", time.Now().UnixNano())
	createE2EDatabase(c, t.Context(), admin, dbName)
	defer dropE2EDatabase(c, context.Background(), admin, dbName)
	scoped := replaceDatabaseName(c, raw, dbName)
	conn, err := sql.Open("pgx", scoped)
	c.Assert(err, qt.IsNil)
	defer conn.Close()
	t.Chdir(t.TempDir())
	t.Setenv("PREPARED_DEV_URL", scoped)
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("migrations/1.sql", []byte("CREATE TABLE public.item(id int REFERENCES lookup.items(id));"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`dev "postgres" "ci" {
 url=getenv("PREPARED_DEV_URL")
 baseline="CREATE SCHEMA lookup; CREATE TABLE lookup.items(id int PRIMARY KEY);"
 }
 env "ci" {
 dev=dev.postgres.ci.url
 migration { dir="file://migrations" }
 }`), 0o600), qt.IsNil)
	_, err = runCompatVerb("migrate", "hash", "--dir", "file://migrations")
	c.Assert(err, qt.IsNil)
	for range 2 {
		out, err := runCompatVerb("migrate", "lint", "--env", "ci", "--latest", "1")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		var clean bool
		c.Assert(conn.QueryRowContext(t.Context(), "SELECT to_regnamespace('lookup') IS NULL AND to_regclass('public.item') IS NULL").Scan(&clean), qt.IsNil)
		c.Assert(clean, qt.IsTrue)
	}
	_, err = conn.ExecContext(t.Context(), "CREATE TABLE existing(id int)")
	c.Assert(err, qt.IsNil)
	_, err = runCompatVerb("migrate", "lint", "--env", "ci", "--latest", "1")
	c.Assert(err, qt.IsNotNil)
	var kept bool
	c.Assert(conn.QueryRowContext(t.Context(), "SELECT to_regclass('existing') IS NOT NULL AND to_regnamespace('lookup') IS NULL").Scan(&kept), qt.IsNil)
	c.Assert(kept, qt.IsTrue)
}

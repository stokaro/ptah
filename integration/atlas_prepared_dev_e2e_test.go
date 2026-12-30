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

	"ptah.run/dbschema"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/dblock"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devlock"
	"ptah.run/internal/devreference"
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
	checkPreparedDevOwner(c, scoped)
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

// An invalid baseline makes the order observable even if cleanup succeeds.
// Neither a matching target nor a competing lock owner may reach the DDL.
func checkPreparedDevOwner(c *qt.C, raw string) {
	ctx := c.Context()
	reference := devreference.Declare(raw, "CREATE TABLE public.item(id bad_column_type);")
	_, err := atlasschema.OpenPlanBase(ctx, atlasschema.PlanBaseOptions{DevURL: reference, ProjectURL: raw})
	c.Assert(err, qt.ErrorMatches, ".*configured target database.*")
	owner, err := dbschema.ConnectToServer(ctx, raw)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(owner)
	lock, err := devlock.Acquire(ctx, owner, 0)
	c.Assert(err, qt.IsNil)
	defer lock.Release()
	resolved, release, err := devdocker.Resolve(ctx, reference, devdocker.Options{})
	c.Assert(err, qt.IsNil)
	defer release()
	other, err := dbschema.ConnectToServer(ctx, resolved)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(other)
	_, err = devlock.Acquire(ctx, other, dblock.NoWait)
	c.Assert(err, qt.ErrorMatches, ".*acquire dev database realm lock.*")
}

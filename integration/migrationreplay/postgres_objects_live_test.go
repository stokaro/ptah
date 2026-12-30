//go:build integration

package migrationreplay_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/planext"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/devclean"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/replaytrust"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

const pgObjectDDL = `CREATE EXTENSION file_fdw;
CREATE SERVER files FOREIGN DATA WRAPPER file_fdw;
CREATE USER MAPPING FOR PUBLIC SERVER files;
CREATE FOREIGN TABLE ft (a text) SERVER files OPTIONS (filename '/dev/null');
CREATE VIEW report AS SELECT a FROM ft;
CREATE COLLATION ci (provider=icu,locale='und-u-ks-level2',deterministic=false);
CREATE TABLE data (value text COLLATE ci);
CREATE TYPE color AS ENUM ('red','blue');
CREATE CAST (color AS text) WITH INOUT;
CREATE FUNCTION audit_ddl() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$;
CREATE EVENT TRIGGER audit ON ddl_command_start WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION audit_ddl();
`

func TestPostgresDatabaseObjectsLive(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	conn, err := dbschema.ConnectToDatabase(ctx, dbtarget.ScratchDSN(c, dbtarget.PostgreSQL))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(ctx, pgObjectDDL)
	c.Assert(err, qt.IsNil)
	db, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{"public"})
	c.Assert(err, qt.IsNil)
	checkPostgresDatabaseObjects(c, db)
}

func TestPostgresObjectReplayLive(t *testing.T) {
	c := qt.New(t)

	ctx := c.Context()
	conn, err := dbschema.ConnectToDatabase(ctx, dbtarget.ScratchDSN(c, dbtarget.PostgreSQL))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	restore := replaytrust.Record(conn.Info().URL)
	defer restore()
	directory := fstest.MapFS{"1_setup.sql": {Data: []byte(pgObjectDDL)}}
	err = migrationreplay.WithReplayedSnapshot(ctx, conn, directory, migrationfile.DirFormatAtlas, func(replayed *dbschema.DatabaseConnection, baseline devclean.Baseline) error {
		var count int
		err := replayed.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM pg_event_trigger)+(SELECT count(*) FROM pg_foreign_server)+(SELECT count(*) FROM report)`).Scan(&count)
		c.Assert(err, qt.IsNil)
		c.Assert(count, qt.Equals, 0)
		db, err := dbschema.ReadSchemaWithSchemasContext(ctx, replayed, []string{"public"})
		c.Assert(err, qt.IsNil)
		c.Assert(baseline.RestorePreview(db), qt.IsNil)
		checkPostgresDatabaseObjects(c, db)
		return nil
	})
	c.Assert(err, qt.IsNil)
	c.Assert(devclean.EnsureClean(ctx, conn), qt.IsNil)
}

func checkPostgresDatabaseObjects(c *qt.C, db *catalog.Database) {
	c.Helper()
	ctx := c.Context()
	objects, err := db.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	classes := make(map[string]bool)
	for _, o := range objects {
		if d, ok := o.Value.(*pgobjects.Definition); ok {
			classes[d.Class] = true
		}
	}
	c.Assert(classes, qt.DeepEquals, map[string]bool{"server": true, "foreign_table": true, "user_mapping": true, "cast": true, "collation": true, "event_trigger": true}, qt.Commentf("%#v", db.UnmodeledObjects))
	c.Assert(db.Tables, qt.HasLen, 1)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	sql := strings.Replace(pgObjectDDL, "text COLLATE ci", "text COLLATE ci, extra int", 1)
	desired, _, err := sqlschema.ReadWith(ctx, []byte(sql), "postgres", nil, sqlschema.Options{Owners: runtime.SQL()})
	c.Assert(err, qt.IsNil)
	opts := config.DefaultCompareOptions()
	opts.Dialect = "postgres"
	diff, err := schemadiff.CompareWithOptions(ctx, &desired, db, opts, runtime)
	c.Assert(err, qt.IsNil)
	next, err := planner.GenerateSchemaDiffSQLWithOptions(ctx, runtime, diff, "postgres", planext.Options{Statements: planext.StatementStyleExact})
	c.Assert(err, qt.IsNil)
	c.Assert(next, qt.Contains, "ADD COLUMN")
	for _, object := range []string{"COLLATION", "SERVER", "USER MAPPING", "FOREIGN TABLE", "CAST", "EVENT TRIGGER"} {
		c.Assert(next, qt.Not(qt.Contains), object)
	}
}

func TestPostgresObjectRehearsalLive(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	targetURL := dbtarget.ScratchDSN(c, dbtarget.PostgreSQL)
	devURL := dbtarget.ScratchDSN(c, dbtarget.PostgreSQL)
	target, err := dbschema.ConnectToDatabase(ctx, targetURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(target)
	before, _, _ := strings.Cut(pgObjectDDL, "CREATE TYPE")
	before = strings.Replace(before, "CREATE VIEW report AS SELECT a FROM ft;", "", 1)
	_, err = target.ExecContext(ctx, before)
	c.Assert(err, qt.IsNil)
	path := filepath.Join(t.TempDir(), "desired.sql")
	c.Assert(os.WriteFile(path, []byte(`CREATE EXTENSION file_fdw; CREATE VIEW report AS SELECT a FROM ft; CREATE TABLE data(value text COLLATE ci, extra int);`), 0o600), qt.IsNil)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	plan, err := atlasschema.PrepareApply(ctx, target, atlasschema.ApplyRuntimeOptions{
		ToURLs: []string{"file://" + filepath.ToSlash(path)}, TxMode: migrator.MigrationTxModeNone, Runtime: runtime})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsTrue)
	statements, err := plan.Statements()
	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "CREATE VIEW")
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "ADD COLUMN")
	err = plan.SimulateOnDev(ctx, atlasschema.SimulateOptions{DevURL: devURL, TargetURL: targetURL})
	c.Assert(err, qt.IsNil)
}

func TestPostgresTableSettingsLive(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	conn, err := dbschema.ConnectToDatabase(ctx, dbtarget.ScratchDSN(c, dbtarget.PostgreSQL))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	plan := func(sql string) string {
		c.Helper()
		db, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{"public"})
		c.Assert(err, qt.IsNil)
		desired, _, err := sqlschema.ReadWith(ctx, []byte(sql), "postgres", nil, sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil)
		opts := config.DefaultCompareOptions()
		opts.Dialect = "postgres"
		diff, err := schemadiff.CompareWithOptions(ctx, &desired, db, opts, runtime)
		c.Assert(err, qt.IsNil)
		ddl, err := planner.GenerateSchemaDiffSQLWithOptions(ctx, runtime, diff, "postgres", planext.Options{Statements: planext.StatementStyleExact})
		c.Assert(err, qt.IsNil)
		return strings.TrimSpace(ddl)
	}
	const declaration = "CREATE TABLE t(id integer) USING heap WITH (fillfactor=70,autovacuum_enabled=false); ALTER TABLE ONLY t REPLICA IDENTITY FULL;"
	create := plan(declaration)
	c.Assert(create, qt.Contains, "fillfactor=70")
	c.Assert(create, qt.Contains, "REPLICA IDENTITY FULL")
	_, err = conn.ExecContext(ctx, create)
	c.Assert(err, qt.IsNil)
	c.Assert(plan(declaration), qt.Equals, "")
	_, err = conn.ExecContext(ctx, "ALTER TABLE t SET (fillfactor=50,parallel_workers=2); ALTER TABLE t REPLICA IDENTITY NOTHING")
	c.Assert(err, qt.IsNil)
	c.Assert(plan("CREATE TABLE t(id integer);"), qt.Equals, "")
	alter := plan(declaration)
	c.Assert(alter, qt.Contains, "SET (fillfactor=70)")
	c.Assert(alter, qt.Contains, "RESET (parallel_workers)")
	c.Assert(alter, qt.Contains, "REPLICA IDENTITY FULL")
	_, err = conn.ExecContext(ctx, alter)
	c.Assert(err, qt.IsNil)
	c.Assert(plan(declaration), qt.Equals, "")
}

func TestPostgresCastsStayInScopeLive(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	conn, err := dbschema.ConnectToDatabase(ctx, dbtarget.ScratchDSN(c, dbtarget.PostgreSQL))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(ctx, `
 CREATE SCHEMA other;
 CREATE TYPE public.status AS ENUM ('open');
 CREATE TYPE other.stage AS ENUM ('draft');
 CREATE CAST (public.status AS text) WITH INOUT;
 CREATE CAST (text AS other.stage) WITH INOUT;
 CREATE TYPE public.window_range AS RANGE (subtype = int);
 `)
	c.Assert(err, qt.IsNil)
	for _, tc := range []struct {
		schema, expected string
	}{{"public", "status AS text"}, {"other", "stage"}} {
		db, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{tc.schema})
		c.Assert(err, qt.IsNil)
		casts := postgresCastNames(c, db)
		c.Assert(casts, qt.HasLen, 1, qt.Commentf("schema %s", tc.schema))
		c.Assert(casts[0], qt.Contains, tc.expected)
	}
}

func postgresCastNames(c *qt.C, db *catalog.Database) []string {
	c.Helper()
	objects, err := db.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	var casts []string
	for _, o := range objects {
		if d, ok := o.Value.(*pgobjects.Definition); ok && d.Class == pgobjects.Cast {
			casts = append(casts, d.Name+" AS "+d.Target)
		}
	}
	return casts
}

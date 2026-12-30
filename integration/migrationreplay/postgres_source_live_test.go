//go:build integration

package migrationreplay_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/config"
	"ptah.run/core/planext"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

const replayForeignDDL = `CREATE EXTENSION file_fdw;
CREATE SERVER files FOREIGN DATA WRAPPER file_fdw;
CREATE USER MAPPING FOR PUBLIC SERVER files;
CREATE FOREIGN TABLE ft(a int, b varchar(20)) SERVER files OPTIONS (filename '/dev/null');
CREATE TABLE local_data(id integer);
`

const otherForeignDDL = `CREATE SCHEMA other;
CREATE FOREIGN TABLE other.outside(a int) SERVER files OPTIONS (filename '/dev/null');
`

const outsideCastDDL = `CREATE TYPE other.stage AS ENUM ('draft');
CREATE CAST (text AS other.stage) WITH INOUT;
CREATE FUNCTION other.watch() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$;
CREATE EVENT TRIGGER outside_watch ON ddl_command_start EXECUTE FUNCTION other.watch();
`

const localCastDDL = `CREATE TYPE paint AS ENUM ('blue');
CREATE CAST (paint AS text) WITH INOUT;
CREATE FUNCTION watch() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$;
CREATE EVENT TRIGGER local_watch ON ddl_command_start EXECUTE FUNCTION watch();
`

func runReplayCommand(c *qt.C, cmd *cobra.Command, args ...string) string {
	c.Helper()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs(args)
	c.Assert(cmd.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%s", stderr.String()))
	c.Assert(stderr.String(), qt.Not(qt.Contains), "ignored")
	return stdout.String()
}

func TestPostgresObjectSourceLive(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	t.Setenv("PTAH_TRUST_REPLAY_SQL", "1")
	const directory = "migrations"
	c.Assert(os.Mkdir(directory, 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(directory, "20260101000000_init.sql"), []byte(replayForeignDDL), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(directory, "20260102000000_later.sql"), []byte("CREATE TABLE later(id int);"+otherForeignDDL+outsideCastDDL+localCastDDL), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat(directory, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
	dev := dbtarget.ScratchDSN(c, dbtarget.PostgreSQL)
	const source = "file://migrations?version=20260101000000"
	output := runReplayCommand(c, atlas.NewCompatCommand("atlas"), "schema", "inspect", "--url", source, "--dev-url", dev)
	for _, decl := range []string{`server "files"`, `foreign_table "ft"`, `user_mapping "`, `table "local_data"`} {
		c.Assert(output, qt.Contains, decl)
	}
	c.Assert(output, qt.Not(qt.Contains), `table "later"`)
	c.Assert(output, qt.Not(qt.Contains), "\ntable \"ft\"")
	const later = "file://migrations?version=20260102000000"
	output = runReplayCommand(c, atlas.NewCompatCommand("atlas"), "schema", "inspect", "--url", later, "--dev-url", dev)
	for _, decl := range []string{"outside", "other.stage", "outside_watch", "paint_as_text", "local_watch"} {
		c.Assert(output, qt.Contains, decl)
	}
	output = runReplayCommand(c, atlas.NewCompatCommand("atlas"), "schema", "inspect", "--url", later, "--dev-url", dev, "--schema", "public")
	for _, decl := range []string{"outside", "other.stage", "outside_watch"} {
		c.Assert(output, qt.Not(qt.Contains), decl)
	}
	for _, decl := range []string{"server \"files\"", "foreign_table \"ft\"", "user_mapping \"", "table \"later\"", "paint_as_text", "local_watch"} {
		c.Assert(output, qt.Contains, decl)
	}
	target := dbtarget.ScratchDSN(c, dbtarget.PostgreSQL)
	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), replayForeignDDL)
	c.Assert(err, qt.IsNil)
	output = runReplayCommand(c, atlas.NewCompatCommand("atlas"), "schema", "apply", "--url", target, "--to", source, "--dev-url", dev, "--dry-run")
	c.Assert(strings.ToLower(output), qt.Contains, "synced")
}

func TestPostgresObjectNativeReplayLive(t *testing.T) {
	const totals = "CREATE MATERIALIZED VIEW totals AS SELECT id FROM local_data;"
	for _, test := range []struct{ name, existing, desired, want string }{
		{"casts", replayForeignDDL + otherForeignDDL + outsideCastDDL + localCastDDL, replayForeignDDL + localCastDDL + "CREATE CAST (paint AS integer) WITH INOUT;", "CREATE CAST"},
		{"addition", replayForeignDDL + otherForeignDDL, strings.Replace(replayForeignDDL, "id integer", "id integer, extra integer", 1), "ADD COLUMN IF NOT EXISTS"},
		{"required", replayForeignDDL, strings.Replace(replayForeignDDL, "id integer", "id integer NOT NULL", 1), "VALIDATE CONSTRAINT"},
		{"materialized", replayForeignDDL + totals, replayForeignDDL + strings.Replace(totals, "SELECT id", "SELECT id + 1 AS id", 1), "DO $ptah$"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			t.Setenv("PTAH_TRUST_REPLAY_SQL", "1")
			const dir = "migrations"
			c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"), []byte(test.existing), 0o600), qt.IsNil)
			const rollback = `DROP EVENT TRIGGER IF EXISTS local_watch;
DROP EVENT TRIGGER IF EXISTS outside_watch;
DROP FUNCTION IF EXISTS watch();
DROP FUNCTION IF EXISTS other.watch();
DROP CAST IF EXISTS (paint AS text);
DROP CAST IF EXISTS (text AS other.stage);
DROP TYPE IF EXISTS paint;
DROP TYPE IF EXISTS other.stage;
DROP FOREIGN TABLE IF EXISTS other.outside;
DROP SCHEMA IF EXISTS other;
DROP MATERIALIZED VIEW IF EXISTS totals;
DROP TABLE local_data;
DROP FOREIGN TABLE ft;
DROP USER MAPPING FOR PUBLIC SERVER files;
DROP SERVER files;
DROP EXTENSION file_fdw;`
			c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.down.sql"), []byte(rollback), 0o600), qt.IsNil)
			c.Assert(os.WriteFile("schema.sql", []byte(test.desired), 0o600), qt.IsNil)
			const project = `env "local" {
  diff "postgres" {
    not_null { lock_safe = true }
    add_column { if_not_exists = true }
    materialized { lock_safe = true }
  }
}
`
			c.Assert(os.WriteFile("atlas.hcl", []byte(project), 0o600), qt.IsNil)
			dev := dbtarget.ScratchDSN(c, dbtarget.PostgreSQL)
			args := []string{"--config", "atlas.hcl", "--env", "local", "--replay", "--dev-url", dev, "--schema-file", "schema.sql", "--migrations-dir", dir, "--schemas", "public"}
			plan := runReplayCommand(c, root.NewRootCommand(), append([]string{"migrations", "plan"}, args...)...)
			runReplayCommand(c, root.NewRootCommand(), append([]string{"migrations", "generate", "--name", "next"}, args...)...)
			names, err := filepath.Glob(filepath.Join(dir, "*_next.up.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(names, qt.HasLen, 1)
			migration, err := os.ReadFile(names[0])
			c.Assert(err, qt.IsNil)
			for _, output := range []string{plan, string(migration)} {
				c.Assert(output, qt.Contains, test.want)
				for _, clause := range []string{"DROP TABLE", "CREATE SERVER", "CREATE FOREIGN TABLE", "CREATE USER MAPPING", "DROP FOREIGN TABLE", "outside", "DROP CAST", "DROP EVENT TRIGGER", "other.stage"} {
					c.Assert(output, qt.Not(qt.Contains), clause)
				}
			}
		})
	}
}

func TestPostgresServerOptionsLive(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	conn, err := dbschema.ConnectToDatabase(ctx, dbtarget.ScratchDSN(c, dbtarget.PostgreSQL))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	const existing = `CREATE EXTENSION postgres_fdw;
CREATE SERVER remote FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'first', port '5432');
CREATE USER MAPPING FOR PUBLIC SERVER remote;
CREATE FOREIGN TABLE ft (a int, b varchar(20)) SERVER remote;
CREATE TYPE paint AS ENUM ('red','blue');
CREATE CAST (paint AS int) WITH INOUT;`
	_, err = conn.ExecContext(ctx, existing)
	c.Assert(err, qt.IsNil)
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
	c.Assert(plan(existing), qt.Equals, "")
	next := strings.Replace(existing, "host 'first', port '5432'", "host 'second', dbname 'demo'", 1)
	ddl := plan(next)
	c.Assert(ddl, qt.Contains, `ALTER SERVER "remote" OPTIONS (SET "host" 'second', DROP "port", ADD "dbname" 'demo')`)
	c.Assert(ddl, qt.Not(qt.Contains), "DROP SERVER")
	_, err = conn.ExecContext(ctx, ddl)
	c.Assert(err, qt.IsNil)
	c.Assert(plan(next), qt.Equals, "")
}

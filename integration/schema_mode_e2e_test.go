//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// These tests run under an atlas.hcl env whose schema mode turns kinds of
// object off, against a database that holds an object of every kind the
// setting covers. The desired schema declares none of them, so a kind the
// setting misses is planned for a DROP. Each test reads the catalog and the
// row back.

const (
	// schemaModeRolesOnly is an env that manages roles and nothing else, as
	// the Atlas documentation of schema.mode shows it.
	schemaModeRolesOnly = "schemas = false\nobjects = false\nroles = true"
	// schemaModeNothing turns every kind off by its own setting.
	schemaModeNothing = "tables = false\nviews = false\nfuncs = false\ntriggers = false\ntypes = false\nobjects = false\nroles = false\npermissions = false"
	// schemaModeTables is an env that manages neither types nor the kinds
	// that `objects` covers.
	schemaModeTables = "types = false\nobjects = false"
	// schemaModeUndecided manages roles, turns `objects` off, and says nothing
	// about schemas or what they hold.
	schemaModeUndecided = "objects = false\nroles = true"
)

// schemaModeApplies are the two binaries and how each one applies the env of
// [schemaModeProject].
var schemaModeApplies = []struct {
	name    string
	program clirun.Target
	args    []string
}{
	{name: "ptah", program: clirun.Ptah, args: []string{"schema", "apply", "--config", "atlas.hcl", "--env", "e", "--schema-file", "desired.hcl", "--auto-approve"}},
	{name: "ptah-compat", program: clirun.Compat, args: []string{"schema", "apply", "--env", "e", "--auto-approve"}},
}

// schemaModeProject writes atlas.hcl with an env over the database at url and
// the body of its schema mode, and the desired schema beside it, and returns
// the directory. The env names no dev database.
func schemaModeProject(c *qt.C, url, mode, desired string) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "desired.hcl"), []byte(desired), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), fmt.Appendf(nil,
		"env \"e\" {\n  url = %q\n  schema {\n    src = \"file://desired.hcl\"\n    mode {\n%s\n    }\n  }\n}\n", url, mode), 0o600), qt.IsNil)
	return dir
}

// schemaModeKinds is one object of each kind a PostgreSQL schema or database
// holds, and a row.
const schemaModeKinds = `CREATE EXTENSION citext;
CREATE TYPE en AS ENUM ('a', 'b');
CREATE DOMAIN dm AS int CHECK (VALUE > 0);
CREATE TYPE cp AS (a int, b text);
CREATE TYPE rg AS RANGE (subtype = float8);
CREATE COLLATION co (locale = 'C');
CREATE SEQUENCE sq;
CREATE TABLE keep (id int PRIMARY KEY);
INSERT INTO keep VALUES (1);
CREATE INDEX keep_index ON keep (id);
CREATE VIEW vw AS SELECT id FROM keep;
CREATE MATERIALIZED VIEW mv AS SELECT id FROM keep;
CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE PROCEDURE pr() LANGUAGE sql AS 'SELECT 1';
CREATE TRIGGER tg BEFORE INSERT ON keep FOR EACH ROW EXECUTE FUNCTION tf();
ALTER TABLE keep ENABLE ROW LEVEL SECURITY;
CREATE POLICY pl ON keep USING (true);
CREATE PUBLICATION pb FOR TABLE keep;
CREATE SCHEMA app;
CREATE TABLE app.other (id int PRIMARY KEY);
GRANT SELECT ON keep TO pg_monitor;
ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT ON TABLES TO pg_monitor;`

// schemaModeReadBack names every object of [schemaModeKinds] the database
// still holds, and the rows of keep.
const schemaModeReadBack = `SELECT string_agg(name, ' ' ORDER BY name COLLATE "C") || ' rows=' || (SELECT count(*) FROM keep) FROM (
	SELECT relname AS name FROM pg_class WHERE relnamespace IN ('public'::regnamespace, 'app'::regnamespace) AND relkind IN ('r', 'v', 'm', 'S', 'i') AND relname NOT LIKE '%_pkey' AND relname NOT LIKE 'ptah\_%'
	UNION ALL SELECT typname FROM pg_type WHERE typnamespace = 'public'::regnamespace AND typname IN ('en', 'dm', 'cp', 'rg')
	UNION ALL SELECT proname FROM pg_proc WHERE pronamespace = 'public'::regnamespace AND proname IN ('tf', 'pr')
	UNION ALL SELECT tgname FROM pg_trigger WHERE NOT tgisinternal
	UNION ALL SELECT polname FROM pg_policy
	UNION ALL SELECT collname FROM pg_collation WHERE collnamespace = 'public'::regnamespace
	UNION ALL SELECT pubname FROM pg_publication
	UNION ALL SELECT extname FROM pg_extension WHERE extname = 'citext'
	UNION ALL SELECT 'grant' WHERE has_table_privilege('pg_monitor', 'keep', 'SELECT')
	UNION ALL SELECT 'default' FROM pg_default_acl
) held`

// schemaModeHeld is what [schemaModeReadBack] answers for the whole fixture.
const schemaModeHeld = "citext co cp default dm en grant keep keep_index mv other pb pl pr rg sq tf tg vw rows=1"

// schemaModeRole is a role no server holds, and the file that declares it.
func schemaModeRole() (role, desired string) {
	role = fmt.Sprintf("ptah_mode_%d", time.Now().UnixNano())
	return role, "role \"" + role + "\" {\n}\n"
}

// TestSchemaApplyUnderAnEnvThatTurnsKindsOffE2E applies a file that declares
// one role. Under the env that manages roles alone the role is created, under
// the env that manages nothing it is not, and everything else stays.
func TestSchemaApplyUnderAnEnvThatTurnsKindsOffE2E(t *testing.T) {
	envs := []struct{ name, mode, wantRoles string }{
		{name: "roles only", mode: schemaModeRolesOnly, wantRoles: "1"},
		{name: "nothing", mode: schemaModeNothing, wantRoles: "0"},
	}
	for _, env := range envs {
		for _, binary := range schemaModeApplies {
			t.Run(env.name+"/"+binary.name, func(t *testing.T) {
				c := qt.New(t)
				database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
				role, desired := schemaModeRole()
				c.Cleanup(func() { execPostgresFamilySQL(c, context.Background(), database, "DROP ROLE IF EXISTS "+role) })
				declaredSchemaExec(c, database, schemaModeKinds)
				dir := schemaModeProject(c, database, env.mode, desired)

				applied := clirun.Run(c, binary.program, clirun.Options{Dir: dir}, binary.args...)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(readScopeValue(c, database, "SELECT count(*)::text FROM pg_roles WHERE rolname = '"+role+"'"), qt.Equals, env.wantRoles)
				c.Assert(readScopeValue(c, database, schemaModeReadBack), qt.Equals, schemaModeHeld)
			})
		}
	}
}

// TestSchemaApplyRefusesTheDropsAModeLeavesUndecidedE2E applies the same file
// under an env that turns `objects` off and says nothing about schemas. The
// setting covers no table, no view and no type, the file declares none, and a
// plan would drop every one with its rows. The run is refused before it
// creates the role, and names the setting that leaves them out.
func TestSchemaApplyRefusesTheDropsAModeLeavesUndecidedE2E(t *testing.T) {
	for _, binary := range schemaModeApplies {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
			role, desired := schemaModeRole()
			c.Cleanup(func() { execPostgresFamilySQL(c, context.Background(), database, "DROP ROLE IF EXISTS "+role) })
			declaredSchemaExec(c, database, schemaModeKinds)
			dir := schemaModeProject(c, database, schemaModeUndecided, desired)

			applied := clirun.Run(c, binary.program, clirun.Options{Dir: dir}, binary.args...)

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Not(qt.Contains), "DROP")
			c.Assert(applied.Stderr, qt.Contains, "the schema mode leaves drops undecided")
			c.Assert(applied.Stderr, qt.Contains, "To leave them alone, set schemas = false in the block. To drop them, set ")
			c.Assert(applied.Stderr, qt.Contains, "tables = true")
			c.Assert(readScopeValue(c, database, "SELECT count(*)::text FROM pg_roles WHERE rolname = '"+role+"'"), qt.Equals, "0")
			c.Assert(readScopeValue(c, database, schemaModeReadBack), qt.Equals, schemaModeHeld)
		})
	}
}

// TestSchemaApplyDropsWhatAModeStatesE2E is the same env with the settings the
// refusal names: the drops are stated, and the run makes them.
func TestSchemaApplyDropsWhatAModeStatesE2E(t *testing.T) {
	for _, binary := range schemaModeApplies {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
			role, desired := schemaModeRole()
			c.Cleanup(func() { execPostgresFamilySQL(c, context.Background(), database, "DROP ROLE IF EXISTS "+role) })
			declaredSchemaExec(c, database, "CREATE TABLE keep (id int PRIMARY KEY); CREATE VIEW vw AS SELECT id FROM keep; CREATE SEQUENCE sq")
			dir := schemaModeProject(c, database, schemaModeUndecided+"\ntables = true\nviews = true", desired)

			applied := clirun.Run(c, binary.program, clirun.Options{Dir: dir}, binary.args...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(readScopeValue(c, database, "SELECT count(*)::text FROM pg_roles WHERE rolname = '"+role+"'"), qt.Equals, "1")
			c.Assert(readScopeValue(c, database, "SELECT string_agg(relname, ',') FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relname NOT LIKE 'ptah%'"), qt.Equals, "sq")
		})
	}
}

// TestPlannersRefuseTheDropsAModeLeavesUndecidedE2E runs every other command
// that writes a plan, or reports the difference one would settle, under the env
// of [TestSchemaApplyRefusesTheDropsAModeLeavesUndecidedE2E]. None writes a
// statement or a file.
func TestPlannersRefuseTheDropsAModeLeavesUndecidedE2E(t *testing.T) {
	native := []string{"--config", "atlas.hcl", "--env", "e"}
	planners := []struct {
		name    string
		program clirun.Target
		args    func(database, dev string) []string
	}{
		{name: "ptah schema diff", program: clirun.Ptah, args: func(database, _ string) []string {
			return append([]string{"schema", "diff", "--from", database, "--to", "file://desired.hcl"}, native...)
		}},
		{name: "ptah migrations plan", program: clirun.Ptah, args: func(database, _ string) []string {
			return append([]string{"migrations", "plan", "--db-url", database, "--schema-file", "desired.hcl"}, native...)
		}},
		{name: "ptah migrations generate", program: clirun.Ptah, args: func(database, _ string) []string {
			return append([]string{"migrations", "generate", "--db-url", database, "--schema-file", "desired.hcl", "--migrations-dir", "out", "--name", "n"}, native...)
		}},
		{name: "ptah schema compare", program: clirun.Ptah, args: func(database, _ string) []string {
			return append([]string{"schema", "compare", "--db-url", database, "--schema-file", "desired.hcl"}, native...)
		}},
		{name: "ptah schema drift", program: clirun.Ptah, args: func(database, _ string) []string {
			return append([]string{"schema", "drift", "--db-url", database, "--schema-file", "desired.hcl"}, native...)
		}},
		{name: "ptah-compat schema diff", program: clirun.Compat, args: func(database, dev string) []string {
			return []string{"schema", "diff", "--env", "e", "--from", database, "--to", "file://desired.hcl", "--dev-url", dev}
		}},
		{name: "ptah-compat migrate diff", program: clirun.Compat, args: func(_, dev string) []string {
			return []string{"migrate", "diff", "n", "--env", "e", "--dir", "file://out", "--dev-url", dev, "--to", "file://desired.hcl"}
		}},
	}
	for _, planner := range planners {
		t.Run(planner.name, func(t *testing.T) {
			c := qt.New(t)
			database, dev := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, database, schemaModeKinds)
			_, desired := schemaModeRole()
			dir := schemaModeProject(c, database, schemaModeUndecided, desired)
			out := filepath.Join(dir, "out")
			c.Assert(os.Mkdir(out, 0o700), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(out, "20260101000000_init.sql"), []byte("CREATE TABLE keep (id int PRIMARY KEY);\n"), 0o600), qt.IsNil)
			hashed := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "migrate", "hash", "--dir", "file://out")
			c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))

			planned := clirun.Run(c, planner.program, clirun.Options{Dir: dir}, planner.args(database, dev)...)

			c.Assert(planned.ExitCode, qt.Not(qt.Equals), 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Not(qt.Contains), "DROP")
			c.Assert(planned.Stderr, qt.Contains, "the schema mode leaves drops undecided", historyComment(planned))
			files, err := filepath.Glob(filepath.Join(out, "*.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.DeepEquals, []string{filepath.Join(out, "20260101000000_init.sql")})
		})
	}
}

// TestDriftChecksRefuseTheDropsAModeLeavesUndecidedE2E compares a database that
// holds a table and a view with an applied history that creates neither. Under
// the env that says nothing about them the check cannot decide: the report
// prints no DROP, and `migrations up` runs no pending migration. With `schemas
// = false` the two are not compared.
func TestDriftChecksRefuseTheDropsAModeLeavesUndecidedE2E(t *testing.T) {
	commands := []struct {
		name string
		args []string
	}{
		{name: "migrations drift", args: []string{"migrations", "drift"}},
		{name: "migrations up", args: []string{"migrations", "up", "--check-drift"}},
	}
	for _, command := range commands {
		t.Run(command.name, func(t *testing.T) {
			c := qt.New(t)
			database, shadow := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, database, "CREATE TABLE keep (id int PRIMARY KEY); INSERT INTO keep VALUES (1); CREATE VIEW vw AS SELECT id FROM keep;")
			run := func(mode string) clirun.Result {
				dir := schemaModeProject(c, database, mode, "")
				migrations := filepath.Join(dir, "migrations")
				c.Assert(os.Mkdir(migrations, 0o700), qt.IsNil)
				for _, direction := range []string{"up", "down"} {
					c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_first."+direction+".sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
				}
				return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, append(slices.Clone(command.args),
					"--config", "atlas.hcl", "--env", "e", "--shadow-db", shadow, "--migrations-dir", "migrations")...)
			}

			undecided := run(schemaModeUndecided)
			c.Assert(undecided.ExitCode, qt.Equals, 2, historyComment(undecided))
			c.Assert(undecided.Stdout+undecided.Stderr, qt.Contains, "the schema mode leaves drops undecided: the plan drops table keep, view vw")
			c.Assert(undecided.Stdout, qt.Not(qt.Contains), "DROP")
			c.Assert(readScopeValue(c, database, "SELECT count(*)::text FROM vw"), qt.Equals, "1")

			left := run(schemaModeRolesOnly)
			c.Assert(left.ExitCode, qt.Equals, 0, historyComment(left))
		})
	}
}

// TestReportsReadTheSkipPolicyOfAnUndecidedModeE2E adds a diff policy that skips
// drops of tables to the env that says nothing about them. No plan of the env
// drops the table then, as `schema apply` shows, so a comparison and a drift
// check report the difference instead of refusing it.
func TestReportsReadTheSkipPolicyOfAnUndecidedModeE2E(t *testing.T) {
	commands := []struct {
		name     string
		args     []string
		wantExit int
		want     string
	}{
		{name: "apply", args: []string{"schema", "apply", "--schema-file", "desired.hcl", "--dry-run"}, want: "CREATE ROLE"},
		{name: "compare", args: []string{"schema", "compare", "--schema-file", "desired.hcl"}, want: "tables_removed (1): public.keep"},
		{name: "drift", args: []string{"schema", "drift", "--schema-file", "desired.hcl"}, wantExit: 1, want: "tables_removed: 1"},
	}
	for _, command := range commands {
		t.Run(command.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, database, "CREATE TABLE keep (id int); INSERT INTO keep VALUES (1)")
			_, desired := schemaModeRole()
			dir := schemaModeProject(c, database, schemaModeUndecided+"\n    }\n  }\n  diff {\n    skip {\n      drop_table = true", desired)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, append(slices.Clone(command.args), "--config", "atlas.hcl", "--env", "e")...)

			c.Assert(run.ExitCode, qt.Equals, command.wantExit, historyComment(run))
			c.Assert(run.Stdout, qt.Contains, command.want, historyComment(run))
			c.Assert(readScopeValue(c, database, "SELECT count(*)::text FROM keep"), qt.Equals, "1")
		})
	}
}

// TestSchemaCleanRefusesTheDropsAModeLeavesUndecidedE2E cleans a database under
// the same env. The refusal comes before the first drop, on a dry run too, and
// the settings it names make the cleanup.
func TestSchemaCleanRefusesTheDropsAModeLeavesUndecidedE2E(t *testing.T) {
	c := qt.New(t)
	database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
	declaredSchemaExec(c, database, "CREATE TABLE keep (id int PRIMARY KEY); CREATE VIEW vw AS SELECT id FROM keep; CREATE SEQUENCE sq;")
	const readBack = "SELECT string_agg(relname, ',' ORDER BY relname) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'v', 'S')"
	clean := func(mode, run string) clirun.Result {
		return clirun.Run(c, clirun.Compat, clirun.Options{Dir: schemaModeProject(c, database, mode, "")}, "schema", "clean", "--env", "e", run)
	}

	for _, run := range []string{"--dry-run", "--auto-approve"} {
		refused := clean(schemaModeUndecided, run)
		c.Assert(refused.ExitCode, qt.Equals, 1, historyComment(refused))
		c.Assert(refused.Stdout, qt.Equals, "")
		c.Assert(refused.Stderr, qt.Contains, "the schema mode leaves drops undecided: the cleanup drops table keep, view vw. ")
		c.Assert(refused.Stderr, qt.Contains, "To leave them alone, set schemas = false in the block. To drop them, set tables = true, views = true")
		c.Assert(readScopeValue(c, database, readBack), qt.Equals, "keep,sq,vw")
	}

	cleaned := clean(schemaModeUndecided+"\ntables = true\nviews = true", "--auto-approve")
	c.Assert(cleaned.ExitCode, qt.Equals, 0, historyComment(cleaned))
	c.Assert(readScopeValue(c, database, readBack), qt.Equals, "sq")
}

// TestDerivedRollbackRefusesTheDropsAModeLeavesUndecidedE2E derives a rollback
// from the comparison of the target with the shadow database, which holds what
// the earlier migrations make: nothing. The target holds a table and a view no
// migration made. With `schemas = false` the rollback leaves them alone.
func TestDerivedRollbackRefusesTheDropsAModeLeavesUndecidedE2E(t *testing.T) {
	runs := []struct {
		name, mode string
		wantExit   int
		wantStderr string
	}{
		{name: "undecided", mode: schemaModeUndecided, wantExit: 2, wantStderr: "the schema mode leaves drops undecided"},
		{name: "roles only", mode: schemaModeRolesOnly},
	}
	for _, run := range runs {
		t.Run(run.name, func(t *testing.T) {
			c := qt.New(t)
			database, shadow := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, database, "CREATE TABLE keep (id int PRIMARY KEY); INSERT INTO keep VALUES (1); CREATE VIEW vw AS SELECT id FROM keep;")
			dir := schemaModeProject(c, database, run.mode, "")
			c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o700), qt.IsNil)
			for _, direction := range []string{"up", "down"} {
				c.Assert(os.WriteFile(filepath.Join(dir, "migrations", "0000000001_first."+direction+".sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
			}
			migrated := runPtahIn(c, "migrations", "up", "--db-url", database, "--migrations-dir", filepath.Join(dir, "migrations"))
			c.Assert(migrated.ExitCode, qt.Equals, 0, historyComment(migrated))

			rolled := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "migrations", "down", "--config", "atlas.hcl", "--env", "e",
				"--shadow-db", shadow, "--migrations-dir", "migrations", "--target", "0", "--plan", "--confirm")

			c.Assert(rolled.ExitCode, qt.Equals, run.wantExit, historyComment(rolled))
			c.Assert(rolled.Stderr, qt.Contains, run.wantStderr)
			c.Assert(readScopeValue(c, database, "SELECT count(*)::text FROM vw"), qt.Equals, "1")
		})
	}
}

// TestSchemaCleanTakesOwnedSequencesAModeLeavesOutE2E cleans tables with a
// serial column, an identity column and an OWNED BY sequence under `objects =
// false`, which leaves every sequence out. PostgreSQL drops an owned sequence
// with its table, so the tables go with theirs, and the sequence no table owns
// stays. An exclusion of the sequences the env writes is refused.
func TestSchemaCleanTakesOwnedSequencesAModeLeavesOutE2E(t *testing.T) {
	const owned = `CREATE TABLE a (id serial PRIMARY KEY); CREATE TABLE b (id int GENERATED ALWAYS AS IDENTITY);
CREATE SEQUENCE os; CREATE TABLE c (id int DEFAULT nextval('os')); ALTER SEQUENCE os OWNED BY c.id; CREATE SEQUENCE free;`
	const readBack = "SELECT string_agg(relname, ',' ORDER BY relname) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'S')"
	t.Run("by the mode", func(t *testing.T) {
		c := qt.New(t)
		database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
		declaredSchemaExec(c, database, owned)
		dir := schemaModeProject(c, database, "objects = false", "")

		cleaned := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "clean", "--env", "e", "--auto-approve")

		c.Assert(cleaned.ExitCode, qt.Equals, 0, historyComment(cleaned))
		c.Assert(readScopeValue(c, database, readBack), qt.Equals, "free")
	})
	t.Run("by a written exclusion", func(t *testing.T) {
		c := qt.New(t)
		database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
		declaredSchemaExec(c, database, owned)
		dir := schemaModeProject(c, database, "objects = false", "")

		cleaned := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "clean", "--env", "e", "--exclude", "*[type=sequence]", "--auto-approve")

		c.Assert(cleaned.ExitCode, qt.Not(qt.Equals), 0, historyComment(cleaned))
		c.Assert(cleaned.Stderr, qt.Contains, "cannot be excluded while its owning table")
		c.Assert(readScopeValue(c, database, readBack), qt.Equals, "a,a_id_seq,b,b_id_seq,c,free,os")
	})
}

// TestSchemaCleanUnderAnEnvThatTurnsKindsOffE2E cleans the same database: a
// cleanup drops every object its selection keeps, and an env that turns the
// kinds off keeps none, the ones no schema declares among them.
func TestSchemaCleanUnderAnEnvThatTurnsKindsOffE2E(t *testing.T) {
	for _, env := range []struct{ name, mode string }{
		{name: "roles only", mode: schemaModeRolesOnly},
		{name: "nothing", mode: schemaModeNothing},
	} {
		t.Run(env.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, database, schemaModeKinds+`
CREATE CAST (varchar AS en) WITH INOUT AS IMPLICIT;
CREATE TEXT SEARCH CONFIGURATION cfg (COPY=pg_catalog.english);`)
			dir := schemaModeProject(c, database, env.mode, "")

			cleaned := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "clean", "--env", "e", "--auto-approve")

			c.Assert(cleaned.ExitCode, qt.Equals, 0, historyComment(cleaned))
			c.Assert(readScopeValue(c, database, schemaModeReadBack), qt.Equals, schemaModeHeld)
			c.Assert(readScopeValue(c, database, `SELECT count(*) FROM pg_catalog.pg_cast
WHERE castsource = 'varchar'::regtype AND casttarget = 'en'::regtype`), qt.Equals, "1")
			c.Assert(readScopeValue(c, database, `SELECT count(*) FROM pg_catalog.pg_ts_config WHERE cfgname = 'cfg'`), qt.Equals, "1")
		})
	}
}

// TestSchemaApplyWithoutTypesAndObjectsE2E applies a file that declares a
// column more on the one table, under an env that manages neither types nor the
// kinds `objects` covers. The table gets the column, and the enum, the domain,
// the composite type, the range type, the sequence, the extension and the
// publication the file does not declare stay.
func TestSchemaApplyWithoutTypesAndObjectsE2E(t *testing.T) {
	const kinds = `CREATE EXTENSION citext; CREATE TYPE en AS ENUM ('a'); CREATE DOMAIN dm AS int; CREATE TYPE cp AS (a int);
CREATE TYPE rg AS RANGE (subtype = float8); CREATE SEQUENCE sq; CREATE TABLE keep (id int PRIMARY KEY); INSERT INTO keep VALUES (1);
CREATE PUBLICATION pb FOR TABLE keep; CREATE SCHEMA app;`
	const desired = `schema "public" {
}
schema "app" {
}
table "keep" {
  schema = schema.public
  column "id" {
    null = false
    type = integer
  }
  column "note" {
    null = true
    type = text
  }
  primary_key {
    columns = [column.id]
  }
}
`
	for _, binary := range schemaModeApplies {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, database, kinds)
			dir := schemaModeProject(c, database, schemaModeTables, desired)

			applied := clirun.Run(c, binary.program, clirun.Options{Dir: dir}, binary.args...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Not(qt.Contains), "DROP")
			c.Assert(readScopeValue(c, database, schemaModeReadBack), qt.Equals, "citext cp dm en keep pb rg sq rows=1")
			c.Assert(readScopeValue(c, database, "SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_name = 'keep'"), qt.Equals, "id,note")
		})
	}
}

// TestSchemaApplyOfOneTableWithoutItsTypesE2E adds a column to a table whose
// other columns are of a domain, a composite type and an enum, under an env
// that does not manage types and with that table selected, by the flag and by
// the env. The table is changed, its types stay, and the table the selection
// leaves out is neither created nor dropped. An exclusion the run writes takes
// a type away from the selected table, and is refused.
func TestSchemaApplyOfOneTableWithoutItsTypesE2E(t *testing.T) {
	const types = "CREATE DOMAIN dm AS int; CREATE TYPE cp AS (a int); CREATE TYPE en AS ENUM ('a');\n"
	const held = types + "CREATE TABLE td (id int, d dm, c cp, e en); CREATE TABLE other (id int);"
	const desired = types + "CREATE TABLE td (id int, d dm, c cp, e en, n text);\nCREATE TABLE more (id int);\n"
	const readBack = `SELECT (SELECT string_agg(relname, ',' ORDER BY relname) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind = 'r' AND relname NOT LIKE 'ptah%')
|| ' ' || (SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_name = 'td')
|| ' ' || (SELECT string_agg(typname, ',' ORDER BY typname) FROM pg_type WHERE typname IN ('dm', 'cp', 'en'))`
	runs := []struct {
		name    string
		program clirun.Target
		include string
		args    []string
		want    int
		held    string
	}{
		{name: "ptah", program: clirun.Ptah, args: []string{"--config", "atlas.hcl", "--schema-file", "desired.sql", "--include", "td"}, held: "other,td id,d,c,e,n cp,dm,en"},
		{name: "ptah-compat", program: clirun.Compat, args: []string{"--include", "td"}, held: "other,td id,d,c,e,n cp,dm,en"},
		{name: "ptah-compat with the include of the env", program: clirun.Compat, include: `include = ["td"]`, held: "other,td id,d,c,e,n cp,dm,en"},
		{
			name: "ptah with an exclusion of its own", program: clirun.Ptah, want: 2, held: "other,td id,d,c,e cp,dm,en",
			args: []string{"--config", "atlas.hcl", "--schema-file", "desired.sql", "--include", "td", "--exclude", "*[type=domain]"},
		},
	}
	for _, run := range runs {
		t.Run(run.name, func(t *testing.T) {
			c := qt.New(t)
			database, dev := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, database, held)
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "desired.sql"), []byte(desired), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), fmt.Appendf(nil,
				"env \"e\" {\n  url = %q\n  dev = %q\n  %s\n  schema {\n    src = \"file://desired.sql\"\n    mode {\n      types = false\n    }\n  }\n}\n",
				database, dev, run.include), 0o600), qt.IsNil)

			applied := clirun.Run(c, run.program, clirun.Options{Dir: dir},
				append([]string{"schema", "apply", "--env", "e", "--auto-approve"}, run.args...)...)

			c.Assert(applied.ExitCode, qt.Equals, run.want, historyComment(applied))
			c.Assert(readScopeValue(c, database, readBack), qt.Equals, run.held)
		})
	}
}

// TestSchemaApplyOfARolesOnlyEnvOnMySQLFamilyE2E is the env that manages roles
// alone on a server whose read of one database names no schema.
func TestSchemaApplyOfARolesOnlyEnvOnMySQLFamilyE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		for _, binary := range schemaModeApplies {
			t.Run(engine.name+"/"+binary.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.admin)
				name, url := scratch.builtAs(c, "mode", `CREATE TABLE t (id INT NOT NULL PRIMARY KEY); INSERT INTO t VALUES (1);
CREATE VIEW v AS SELECT id FROM t; CREATE PROCEDURE p() SELECT 1; CREATE TRIGGER tg BEFORE INSERT ON t FOR EACH ROW SET NEW.id = NEW.id + 1;`)
				role, desired := schemaModeRole()
				c.Cleanup(func() {
					_, err := scratch.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
					c.Check(err, qt.IsNil)
				})
				dir := schemaModeProject(c, url, schemaModeRolesOnly, desired)

				applied := clirun.Run(c, binary.program, clirun.Options{Dir: dir}, binary.args...)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(scratch.databaseObjects(c, name), qt.Equals, "PROCEDURE p,TRIGGER tg,VIEW v")
				var rows, roles int
				c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT (SELECT COUNT(*) FROM "+name+".t), (SELECT COUNT(*) FROM mysql.user WHERE User = ?)", role).Scan(&rows, &roles), qt.IsNil)
				c.Assert(rows, qt.Equals, 1)
				c.Assert(roles, qt.Equals, 1)
			})
		}
	}
}

// TestSchemaApplyOfARolesOnlyEnvOnSQLServerE2E is the same env on the engine
// with the most kinds that belong to a database and to no schema.
func TestSchemaApplyOfARolesOnlyEnvOnSQLServerE2E(t *testing.T) {
	for _, binary := range schemaModeApplies {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			url, db := declaredSQLServerDatabase(c)
			declaredSQLServerExec(c, db, "CREATE SCHEMA app", "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY)", "INSERT INTO dbo.t VALUES (1)",
				"CREATE TABLE app.u (id int NOT NULL PRIMARY KEY)", "CREATE SEQUENCE dbo.sq START WITH 1", "CREATE SYNONYM dbo.sy FOR dbo.t",
				"CREATE TYPE dbo.al FROM int", "CREATE PARTITION FUNCTION pf (int) AS RANGE LEFT FOR VALUES (1)",
				"CREATE PARTITION SCHEME ps AS PARTITION pf ALL TO ([PRIMARY])", "CREATE VIEW dbo.v AS SELECT id FROM dbo.t",
				"CREATE PROCEDURE dbo.p AS SELECT 1", "EXEC sp_addextendedproperty 'note', 'kept'")
			_, desired := schemaModeRole()
			dir := schemaModeProject(c, url, schemaModeRolesOnly, desired)

			applied := clirun.Run(c, binary.program, clirun.Options{Dir: dir}, binary.args...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(heldOnSQLServer(c, db), qt.Equals, "al app note p pf ps sq sy t u v rows=1 roles=1")
		})
	}
}

// heldOnSQLServer names what the database of
// [TestSchemaApplyOfARolesOnlyEnvOnSQLServerE2E] still holds.
func heldOnSQLServer(c *qt.C, db *sql.DB) string {
	c.Helper()
	var held string
	c.Assert(db.QueryRowContext(c.Context(), `SELECT STRING_AGG(name, ' ') WITHIN GROUP (ORDER BY name)
		+ ' rows=' + (SELECT CAST(COUNT(*) AS varchar) FROM dbo.t) + ' roles=' + (SELECT CAST(COUNT(*) AS varchar) FROM sys.database_principals WHERE name LIKE 'ptah[_]mode[_]%')
		FROM (SELECT name COLLATE DATABASE_DEFAULT AS name FROM sys.objects WHERE type IN ('U', 'V', 'P', 'SO', 'SN') AND name NOT LIKE 'ptah[_]%'
			UNION ALL SELECT name COLLATE DATABASE_DEFAULT FROM sys.types WHERE is_user_defined = 1
			UNION ALL SELECT name COLLATE DATABASE_DEFAULT FROM sys.schemas WHERE name = 'app'
			UNION ALL SELECT name COLLATE DATABASE_DEFAULT FROM sys.partition_functions
			UNION ALL SELECT name COLLATE DATABASE_DEFAULT FROM sys.partition_schemes
			UNION ALL SELECT name COLLATE DATABASE_DEFAULT FROM sys.extended_properties WHERE class = 0) held`).Scan(&held), qt.IsNil)
	return held
}

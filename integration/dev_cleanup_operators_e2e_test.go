//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// devCleanupOperatorEngines are the engines whose dev database cleanup drops
// operators. CockroachDB has none to drop.
var devCleanupOperatorEngines = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "PostgreSQL", engine: dbtarget.PostgreSQL},
	{name: "YugabyteDB", engine: dbtarget.YugabyteDB},
}

// devCleanupOperatorHistories create, in a schema of their own, the objects
// the cleanup has to drop before the schema: operators, an operator class and
// family that group them, and an aggregate whose sort operator is one of them.
// Each operator holds up the function it calls, and the class holds up its
// operators and support function, so a cleanup that drops none of them fails
// at the first function, or at the schema: `cannot drop function
// ops.cmp3(integer,integer) because other objects depend on it` (SQLSTATE
// 2BP01). A history that defines a routine runs with --trust-replay-sql; an
// operator over a built-in function needs no trust.
var devCleanupOperatorHistories = []struct {
	name string
	// flags are the run's flags beyond the dev database and the directory.
	flags []string
	up    string
}{
	{
		name:  "operators over functions of the history",
		flags: []string{"--trust-replay-sql"},
		up: `CREATE SCHEMA ops;
CREATE FUNCTION ops.eq3(integer, integer) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT $1 = $2';
CREATE FUNCTION ops.lt3(integer, integer) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT $1 < $2';
CREATE FUNCTION ops.cmp3(integer, integer) RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT CASE WHEN $1 < $2 THEN -1 WHEN $1 > $2 THEN 1 ELSE 0 END';
CREATE FUNCTION ops.add3(integer, integer) RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT $1 + $2';
CREATE OPERATOR ops.=== (LEFTARG = integer, RIGHTARG = integer, FUNCTION = ops.eq3);
CREATE OPERATOR ops.<<< (LEFTARG = integer, RIGHTARG = integer, FUNCTION = ops.lt3);
CREATE OPERATOR FAMILY ops.int3_fam USING btree;
CREATE OPERATOR CLASS ops.int3_ops FOR TYPE integer USING btree FAMILY ops.int3_fam AS
  OPERATOR 1 ops.<<<, OPERATOR 3 ops.===, FUNCTION 1 ops.cmp3(integer, integer);
CREATE AGGREGATE ops.sum3(integer) (SFUNC = ops.add3, STYPE = integer, INITCOND = '0', SORTOP = OPERATOR(ops.<<<));
`,
	},
	{
		name: "an operator over a built-in function",
		up: `CREATE SCHEMA ops;
CREATE OPERATOR ops.=== (LEFTARG = integer, RIGHTARG = integer, FUNCTION = int4eq);
`,
	},
}

// TestDevCleanupDropsOperatorsE2E replays each history on a dev database under
// `migrations validate` and reads the dev database back: the run succeeds,
// and the schema, the operators, the operator class and family, and the
// routines are gone.
func TestDevCleanupDropsOperatorsE2E(t *testing.T) {
	for _, engine := range devCleanupOperatorEngines {
		for _, history := range devCleanupOperatorHistories {
			t.Run(engine.name+"/"+history.name, func(t *testing.T) {
				c := qt.New(t)
				ctx, cancel := context.WithTimeout(c.Context(), 5*time.Minute)
				defer cancel()
				adminURL := dbtarget.URL(c, engine.engine)
				admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
				c.Assert(err, qt.IsNil)
				c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
				name := fmt.Sprintf("ptah_dev_cleanup_operators_%d", time.Now().UnixNano())
				createE2EDatabase(c, ctx, admin, name)
				c.Cleanup(func() { dropPostgresFamilyE2EDatabase(c, admin, name) })
				devURL := replaceDatabaseName(c, adminURL, name)
				dir := c.TempDir()
				migrations := filepath.Join(dir, "migrations")
				c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)
				writeReplayCleanupMigration(c, migrations, "0000000001_operators", history.up, "SELECT 1;\n")
				hash := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "migrations", "hash", "--migrations-dir", migrations)
				c.Assert(hash.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hash.Stdout, hash.Stderr))
				args := append([]string{"migrations", "validate", "--dev-url", devURL, "--migrations-dir", migrations}, history.flags...)

				got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, args...)

				c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
				c.Assert(got.Stdout, qt.Contains, "OK: migration SQL validated on dev database")
				dev, err := sql.Open("pgx", postgresFamilyDriverURL(c, devURL))
				c.Assert(err, qt.IsNil)
				c.Cleanup(func() { c.Check(dev.Close(), qt.IsNil) })
				var left int
				c.Assert(dev.QueryRowContext(ctx, `
					SELECT (SELECT count(*) FROM pg_namespace WHERE nspname = 'ops')
						+ (SELECT count(*) FROM pg_operator o JOIN pg_namespace n ON n.oid = o.oprnamespace
						   WHERE n.nspname NOT IN ('pg_catalog', 'information_schema'))
						+ (SELECT count(*) FROM pg_opclass c JOIN pg_namespace n ON n.oid = c.opcnamespace
						   WHERE n.nspname NOT IN ('pg_catalog', 'information_schema'))
						+ (SELECT count(*) FROM pg_opfamily f JOIN pg_namespace n ON n.oid = f.opfnamespace
						   WHERE n.nspname NOT IN ('pg_catalog', 'information_schema'))
						+ (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
						   WHERE n.nspname = 'ops')`,
				).Scan(&left), qt.IsNil)
				c.Assert(left, qt.Equals, 0)
			})
		}
	}
}

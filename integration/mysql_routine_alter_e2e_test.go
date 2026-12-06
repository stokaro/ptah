//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// alteredRoutineSchema declares procedure p with the body it holds and
// MODIFIES SQL DATA, where it holds READS SQL DATA.
const alteredRoutineSchema = "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
	"CREATE PROCEDURE p() MODIFIES SQL DATA SQL SECURITY DEFINER BEGIN UPDATE t SET n = 1; END;\n"

// heldForeignProcedure creates a database whose procedure p the account
// owner, not the one Ptah connects as, defines with SQL SECURITY DEFINER and
// READS SQL DATA under a loose mode, with EXECUTE on it granted to owner, and
// returns the database's name and address. The account is named for prefix,
// so two tests on one server do not share it, and is dropped after the
// database.
func heldForeignProcedure(c *qt.C, scratch mysqlScratch, prefix string) (name, url, owner string) {
	c.Helper()
	owner = "ptah_" + prefix
	_, err := scratch.admin.ExecContext(c.Context(), "CREATE USER IF NOT EXISTS '"+owner+"'@'%'")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := scratch.admin.ExecContext(context.Background(), "DROP USER IF EXISTS '"+owner+"'@'%'")
		c.Check(err, qt.IsNil)
	})
	name, url = scratch.builtOnOneSession(c, prefix,
		"CREATE TABLE t (id int PRIMARY KEY, n int)",
		"SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION'",
		"CREATE DEFINER = '"+owner+"'@'%' PROCEDURE p() READS SQL DATA SQL SECURITY DEFINER "+
			"BEGIN UPDATE t SET n = 1; END",
		"GRANT EXECUTE ON PROCEDURE p TO '"+owner+"'@'%'",
	)
	return name, url, owner
}

// heldProcedureState answers what the server holds for procedure p of
// database: its data access, definer and sql_mode, and the accounts EXECUTE
// on it is granted to.
func (s mysqlScratch) heldProcedureState(c *qt.C, database string) []string {
	c.Helper()
	var access, definer, mode string
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT SQL_DATA_ACCESS, DEFINER, SQL_MODE FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ? AND ROUTINE_NAME = 'p'",
		database,
	).Scan(&access, &definer, &mode), qt.IsNil)
	var grantees string
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT COALESCE(GROUP_CONCAT(CONCAT(User, '@', Host) ORDER BY User), '') FROM mysql.procs_priv "+
			"WHERE Db = ? AND Routine_name = 'p' AND FIND_IN_SET('Execute', Proc_priv) > 0",
		database,
	).Scan(&grantees), qt.IsNil)
	return []string{access, definer, mode, grantees}
}

// TestSchemaApplyAltersAForeignDefinerRoutineE2E declares a changed data
// access for a DEFINER procedure another account defined. The plan alters the
// procedure in place rather than refusing to replace it: the procedure holds
// the declared data access, keeps its definer, its grant and its sql_mode, and
// the next plan is empty. Dropped and created again, it would take the
// connected account as its definer, so the definer guard refuses that plan.
func TestSchemaApplyAltersAForeignDefinerRoutineE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			targetName, target, owner := heldForeignProcedure(c, scratch, "alterdef")
			schema := quotedTextSchemaFile(c, alteredRoutineSchema)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, "ALTER PROCEDURE `p` MODIFIES SQL DATA SQL SECURITY DEFINER", historyComment(applied))
			c.Assert(applied.Stdout, qt.Not(qt.Contains), "DROP PROCEDURE", historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(scratch.heldProcedureState(c, targetName), qt.DeepEquals, []string{
				"MODIFIES SQL DATA", owner + "@%", "NO_ENGINE_SUBSTITUTION", owner + "@%",
			})
		})
	}
}

// TestMigrationsAlterAForeignDefinerRoutineE2E generates the same change as
// a migration, runs it up and rolls it back. The up file alters the procedure
// to the declared data access and the down file alters it back, and neither
// replaces it, so its definer, grant and sql_mode stay through both.
func TestMigrationsAlterAForeignDefinerRoutineE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			targetName, target, owner := heldForeignProcedure(c, scratch, "altermig")
			migrations := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)

			generated := runPtahIn(c, "migrations", "generate", "--db-url", target, "--migrations-dir", migrations,
				"--schema-file", quotedTextSchemaFile(c, alteredRoutineSchema), "--name", "access")
			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", migrations)
			afterUp := scratch.heldProcedureState(c, targetName)
			down := runPtahIn(c, "migrations", "down", "--db-url", target, "--migrations-dir", migrations,
				"--confirm", "--limit", "1")

			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			c.Assert(routineMigrationNamed(c, migrations, "_access.up.sql"), qt.Contains,
				"ALTER PROCEDURE `p` MODIFIES SQL DATA SQL SECURITY DEFINER COMMENT '';")
			c.Assert(routineMigrationNamed(c, migrations, "_access.down.sql"), qt.Contains,
				"ALTER PROCEDURE `p` READS SQL DATA SQL SECURITY DEFINER COMMENT '';")
			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			c.Assert(afterUp, qt.DeepEquals, []string{
				"MODIFIES SQL DATA", owner + "@%", "NO_ENGINE_SUBSTITUTION", owner + "@%",
			})
			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			c.Assert(scratch.heldProcedureState(c, targetName), qt.DeepEquals, []string{
				"READS SQL DATA", owner + "@%", "NO_ENGINE_SUBSTITUTION", owner + "@%",
			})
		})
	}
}

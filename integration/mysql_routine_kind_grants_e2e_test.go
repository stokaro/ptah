//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// These tests name a function and a procedure x of one name, which MySQL and
// MariaDB keep in two namespaces, so a grant on one is not a grant on the
// other. Folded into one, the schema loses the grant on the procedure: a
// render prints the function's alone, an apply leaves the procedure's out,
// and against a role holding both it plans a REVOKE of the declared grant.

// routineKindRoutines declares the table t1 and the function and the procedure
// x the grants below name.
const routineKindRoutines = "CREATE TABLE t1 (id INT PRIMARY KEY);\n" +
	"CREATE FUNCTION x() RETURNS INT DETERMINISTIC RETURN 1;\n" +
	"CREATE PROCEDURE x() BEGIN SELECT 1; END;\n"

// routineKindGrants gives the role %[1]s EXECUTE on the function x and on the
// procedure x.
const routineKindGrants = routineKindRoutines + "CREATE ROLE %[1]s;\n" +
	"GRANT EXECUTE ON FUNCTION x TO %[1]s;\n" +
	"GRANT EXECUTE ON PROCEDURE x TO %[1]s;\n"

// routineKindHeld is the pair of grants routineKindGrants declares, as a
// statement on the database %[1]s for the role %[2]s.
var routineKindHeld = []string{
	"GRANT EXECUTE ON FUNCTION `%[1]s`.x TO %[2]s",
	"GRANT EXECUTE ON PROCEDURE `%[1]s`.x TO %[2]s",
}

// The render of a schema granting EXECUTE on both prints both grants.
func TestSchemaRenderMySQLFunctionAndProcedureOfOneNameE2E(t *testing.T) {
	c := qt.New(t)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(routineKindRoutines+"CREATE ROLE rvk;\n"+
		"GRANT EXECUTE ON FUNCTION x TO rvk;\nGRANT EXECUTE ON PROCEDURE x TO rvk;\n"), 0o600), qt.IsNil)

	rendered := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
		"schema", "render", "--dialect", "mysql", "--schema-file", schema)

	c.Assert(rendered.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", rendered.Stdout, rendered.Stderr))
	c.Assert(rendered.Stdout, qt.Contains, "GRANT EXECUTE ON FUNCTION `x` TO `rvk`;")
	c.Assert(rendered.Stdout, qt.Contains, "GRANT EXECUTE ON PROCEDURE `x` TO `rvk`;")
}

// An apply of a schema granting EXECUTE on both leaves the role holding both,
// whatever it held before: nothing, or both already. The next plan finds
// nothing to change.
func TestSchemaApplyMySQLFamilyFunctionAndProcedureOfOneNameE2E(t *testing.T) {
	tests := []struct {
		name string
		held []string
	}{
		{name: "nothing held"},
		{name: "both held", held: routineKindHeld},
	}
	for _, engine := range mysqlServerEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				run := newColumnGrantRunIn(c, engine.admin, "rk_apply", routineKindRoutines, test.held)

				applied := run.apply(c, routineKindGrants, "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
				c.Assert(roleGrantLines(c, run.scratch.admin, run.role), qt.DeepEquals, []string{
					"GRANT EXECUTE ON FUNCTION `" + run.database + "`.`x` TO `" + run.role + "`",
					"GRANT EXECUTE ON PROCEDURE `" + run.database + "`.`x` TO `" + run.role + "`",
					"GRANT USAGE ON *.* TO `" + run.role + "`",
				})

				again := run.apply(c, routineKindGrants, "--dry-run")

				c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
				c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
			})
		}
	}
}

// A REVOKE on the procedure after the two grants takes the procedure's grant
// alone: the role holding both keeps EXECUTE on the function, and the next
// plan finds nothing to change.
func TestSchemaApplyMySQLFamilyRevokeOnAProcedureKeepsTheFunctionE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			run := newColumnGrantRunIn(c, engine.admin, "rk_revoke", routineKindRoutines, routineKindHeld)
			declared := routineKindGrants + "REVOKE EXECUTE ON PROCEDURE x FROM %[1]s;\n"

			applied := run.apply(c, declared, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(roleGrantLines(c, run.scratch.admin, run.role), qt.DeepEquals, []string{
				"GRANT EXECUTE ON FUNCTION `" + run.database + "`.`x` TO `" + run.role + "`",
				"GRANT USAGE ON *.* TO `" + run.role + "`",
			})

			again := run.apply(c, declared, "--dry-run")

			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// A checkpoint of a history that grants EXECUTE on both carries both grants,
// and a replay into a database of another server gives the role both there.
// The shadow is on the other server because the role is the server's, and a
// DROP DATABASE keeps the grants the history's replay gave it on the shadow.
func TestMigrationsCheckpointCarriesAFunctionAndAProcedureOfOneNameE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			shadowScratch := newMySQLFamilyScratch(c, engine.dev)
			_, shadow := shadowScratch.database(c, "ckp_rk")
			replayName, replay := scratch.database(c, "ckp_rkr")
			role := routineGrantRole(c, "ptah_ckk", scratch.admin, shadowScratch.admin)
			dir := c.TempDir()
			for name, body := range map[string]string{
				"0000000001_base.up.sql": "-- +ptah no_transaction\n" + routineKindRoutines + "CREATE ROLE " + role + ";\n" +
					"GRANT EXECUTE ON FUNCTION x TO " + role + ";\nGRANT EXECUTE ON PROCEDURE x TO " + role + ";\n",
				"0000000001_base.down.sql": "DROP ROLE " + role + ";\nDROP PROCEDURE x;\nDROP FUNCTION x;\nDROP TABLE t1;\n",
			} {
				c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
			}
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			checkpoint := clirun.Run(c, clirun.Ptah, options, "migrations", "checkpoint", "--migrations-dir", dir,
				"--shadow-db", shadow, "--trust-replay-sql")
			c.Assert(checkpoint.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", checkpoint.Stdout, checkpoint.Stderr))
			up, err := os.ReadFile(filepath.Join(dir, "0000000002_checkpoint.checkpoint.up.sql"))
			c.Assert(err, qt.IsNil)
			replayed := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--migrations-dir", dir, "--db-url", replay)

			c.Assert(string(up), qt.Contains, "GRANT EXECUTE ON FUNCTION `x` TO `"+role+"`;")
			c.Assert(string(up), qt.Contains, "GRANT EXECUTE ON PROCEDURE `x` TO `"+role+"`;")
			c.Assert(replayed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", replayed.Stdout, replayed.Stderr))
			c.Assert(roleGrantLines(c, scratch.admin, role), qt.DeepEquals, []string{
				"GRANT EXECUTE ON FUNCTION `" + replayName + "`.`x` TO `" + role + "`",
				"GRANT EXECUTE ON PROCEDURE `" + replayName + "`.`x` TO `" + role + "`",
				"GRANT USAGE ON *.* TO `" + role + "`",
			})
		})
	}
}

// An apply into a database that holds none of the routines creates them, and
// a REVOKE on a routine the plan creates has nothing to take there: MySQL and
// MariaDB answer it with Error 1403. The plan leaves it out, the apply
// succeeds, and the next plan finds nothing to change. In want, %[1]s is the
// database and %[2]s the role.
func TestSchemaApplyMySQLFamilyRevokeOnARoutineThePlanCreatesE2E(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		want     []string
	}{
		{
			name:     "a procedure beside a granted function of its name",
			declared: routineKindGrants + "REVOKE EXECUTE ON PROCEDURE x FROM %[1]s;\n",
			want:     []string{"GRANT EXECUTE ON FUNCTION `%[1]s`.`x` TO `%[2]s`", "GRANT USAGE ON *.* TO `%[2]s`"},
		},
		{
			name: "a function",
			declared: routineKindRoutines + "CREATE ROLE %[1]s;\nGRANT SELECT ON t1 TO %[1]s;\n" +
				"REVOKE EXECUTE ON FUNCTION x FROM %[1]s;\n",
			want: []string{"GRANT SELECT ON `%[1]s`.`t1` TO `%[2]s`", "GRANT USAGE ON *.* TO `%[2]s`"},
		},
	}
	for _, engine := range mysqlServerEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				run := newColumnGrantRunIn(c, engine.admin, "rk_new", "DO 0", nil)
				want := make([]string, 0, len(test.want))
				for _, line := range test.want {
					want = append(want, fmt.Sprintf(line, run.database, run.role))
				}

				applied := run.apply(c, test.declared, "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
				c.Assert(applied.Stdout, qt.Not(qt.Contains), "REVOKE")
				c.Assert(roleGrantLines(c, run.scratch.admin, run.role), qt.DeepEquals, want)

				again := run.apply(c, test.declared, "--dry-run")

				c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
				c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
			})
		}
	}
}

// A REVOKE on a function cannot take EXECUTE that a grant on the database
// gives: MySQL and MariaDB keep the grant on the database whatever a revoke on
// the routine says. The apply refuses before it changes anything, rather than
// grant on the database, report the schema synced, and leave the role
// executing the function.
func TestSchemaApplyMySQLFamilyRefusesARoutineRevokeADatabaseGrantKeepsE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			run := newColumnGrantRunIn(c, engine.admin, "rk_cover", routineKindRoutines, nil)

			applied := run.apply(c, routineKindRoutines+"CREATE ROLE %[1]s;\nGRANT EXECUTE ON * TO %[1]s;\n"+
				"REVOKE EXECUTE ON FUNCTION x FROM %[1]s;\n", "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, "the schema grants EXECUTE ON "+run.database+".* to role \""+run.role+
				"\", which covers function x, so a revoke on the function cannot take it")
			c.Assert(roleGrantLines(c, run.scratch.admin, run.role), qt.DeepEquals, []string{"GRANT USAGE ON *.* TO `" + run.role + "`"})
		})
	}
}

// Nor can it take EXECUTE that a grant on every database or on a database
// name pattern gives: MySQL and MariaDB answer the revoke with Error 1403, and
// the role keeps executing the function. The apply refuses before it changes
// anything, whether the plan creates the function or it exists, as it refuses
// a revoke on a table under SELECT ON *.*. In held and want, %[1]s is the
// database and %[2]s the role.
func TestSchemaApplyMySQLFamilyRefusesARoutineRevokeAWideGrantKeepsE2E(t *testing.T) {
	const (
		everywhere = "EXECUTE ON *.*"
		pattern    = "EXECUTE ON `%[1]s%%`.*"
	)
	tests := []struct {
		name  string
		built string
		held  string
		want  []string
	}{
		{
			name: "a grant on every database and a function the plan creates", built: "DO 0", held: everywhere,
			want: []string{"GRANT EXECUTE ON *.* TO `%[2]s`"},
		},
		{
			name: "a grant on every database and a function that exists", built: routineKindRoutines, held: everywhere,
			want: []string{"GRANT EXECUTE ON *.* TO `%[2]s`"},
		},
		{
			name: "a grant on a database pattern and a function the plan creates", built: "DO 0", held: pattern,
			want: []string{"GRANT EXECUTE ON `%[1]s%%`.* TO `%[2]s`", "GRANT USAGE ON *.* TO `%[2]s`"},
		},
		{
			name: "a grant on a database pattern and a function that exists", built: routineKindRoutines, held: pattern,
			want: []string{"GRANT EXECUTE ON `%[1]s%%`.* TO `%[2]s`", "GRANT USAGE ON *.* TO `%[2]s`"},
		},
	}
	for _, engine := range mysqlServerEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				run := newColumnGrantRunIn(c, engine.admin, "rk_wide", test.built, []string{"GRANT " + test.held + " TO %[2]s"})
				want := make([]string, 0, len(test.want))
				for _, line := range test.want {
					want = append(want, fmt.Sprintf(line, run.database, run.role))
				}
				cover := fmt.Sprintf("role \"%[2]s\" holds "+test.held+", which covers function x, so a revoke on the function cannot take it",
					run.database, run.role)

				applied := run.apply(c, routineKindRoutines+"CREATE ROLE %[1]s;\nREVOKE EXECUTE ON FUNCTION x FROM %[1]s;\n", "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
				c.Assert(applied.Stderr, qt.Contains, cover)
				c.Assert(roleGrantLines(c, run.scratch.admin, run.role), qt.DeepEquals, want)
			})
		}
	}
}

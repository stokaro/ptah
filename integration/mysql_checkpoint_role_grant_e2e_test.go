//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestMigrationsCheckpointReplaysARoleGrantIntoAnotherDatabaseE2E checkpoints
// a history that grants a role SELECT on t1 and UPDATE on its column name,
// then replays the directory into another database of the same server. The
// read of the shadow database names each grant's table with the shadow's
// name, and a checkpoint that writes it so fails on the replay with Error
// 1146, Table 'shadow.t1' doesn't exist, measured on MySQL 26.10 and MariaDB
// 12.3. The checkpoint names the table alone, the replay applies it, and the
// role holds both privileges on the replay database's t1.
func TestMigrationsCheckpointReplaysARoleGrantIntoAnotherDatabaseE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.dev)
			shadowName, shadow := scratch.database(c, "ckp_role")
			replayName, replay := scratch.database(c, "ckp_replay")
			// A MySQL role name holds at most 32 characters.
			role := fmt.Sprintf("ptah_ckr_%d", time.Now().UnixNano()%1_000_000_000)
			c.Cleanup(func() {
				_, err := scratch.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
				c.Check(err, qt.IsNil)
			})
			dir := c.TempDir()
			for name, body := range map[string]string{
				"0000000001_base.up.sql": "CREATE TABLE t1 (id int PRIMARY KEY, name varchar(20));\nCREATE ROLE " + role + ";\n" +
					"GRANT SELECT ON t1 TO " + role + ";\nGRANT UPDATE (name) ON t1 TO " + role + ";\n",
				"0000000001_base.down.sql": "DROP ROLE " + role + ";\nDROP TABLE t1;\n",
			} {
				c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
			}
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			checkpoint := clirun.Run(c, clirun.Ptah, options, "migrations", "checkpoint", "--migrations-dir", dir,
				"--shadow-db", shadow, "--trust-replay-sql")
			up, err := os.ReadFile(filepath.Join(dir, "0000000002_checkpoint.checkpoint.up.sql"))
			c.Assert(err, qt.IsNil)
			replayed := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--migrations-dir", dir, "--db-url", replay)

			c.Assert(checkpoint.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", checkpoint.Stdout, checkpoint.Stderr))
			c.Assert(string(up), qt.Contains, "GRANT SELECT ON `t1` TO `"+role+"`;")
			c.Assert(string(up), qt.Not(qt.Contains), shadowName)
			c.Assert(replayed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", replayed.Stdout, replayed.Stderr))
			// MySQL names the role with its host, `role`@`%`; MariaDB does not.
			c.Assert(grantRows(c, scratch.admin, "SHOW GRANTS FOR "+role), qt.Any(qt.Matches),
				regexp.QuoteMeta("GRANT SELECT, UPDATE (`name`) ON `"+replayName+"`.`t1` TO `"+role+"`")+"(@`%`)?")
		})
	}
}

// TestMigrationsCheckpointLeavesOutTheRolesTheServerHeldE2E checkpoints one
// history twice on one shadow database, on a server that already holds a role
// the history does not name. The history creates a table and, with IF NOT
// EXISTS, a role it grants SELECT on the table, a bare role, and a role it
// grants to the first; on MySQL it drops and creates a fourth. MariaDB grants
// a role to the account that creates it, and the replay guard refuses a DROP
// ROLE that reaches the account the run connects as, so there the fourth role
// is created with IF NOT EXISTS too. A MariaDB checkpoint writes no
// membership of one role in another, on the first run as on the second, so
// only the MySQL row asks for the GRANT of the membership. The "Generated on"
// line is the only one the runs differ in. A role belongs to the
// server, so the second run finds the history's roles and their membership
// before its replay, and the grant too, which the server keeps after the
// reset's DROP TABLE. Both runs write the same file: the history's four roles,
// the grant and the membership, and not the other role, which each run names
// in a note. Without the rule both files create the other role; with a rule
// read off the catalog alone, the second file drops the history's roles.
func TestMigrationsCheckpointLeavesOutTheRolesTheServerHeldE2E(t *testing.T) {
	tests := []struct {
		name        string
		dev         dbtarget.Engine
		fourth      string
		memberships int
	}{
		{name: "MySQL", dev: dbtarget.MySQLDevServer, fourth: "DROP ROLE IF EXISTS %[1]s;\nCREATE ROLE %[1]s;\n", memberships: 1},
		{name: "MariaDB", dev: dbtarget.MariaDBDevServer, fourth: "CREATE ROLE IF NOT EXISTS %[1]s;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.dev)
			_, shadow := scratch.database(c, "ckp_held")
			// A MySQL role name holds at most 32 characters.
			suffix := time.Now().UnixNano() % 1_000_000_000
			name := func(prefix string) string { return fmt.Sprintf("%s_%d", prefix, suffix) }
			other, granted, bare, member, recreated := name("ptah_cko"), name("ptah_ckr"), name("ptah_ckb"), name("ptah_ckm"), name("ptah_ckd")
			for _, role := range []string{other, granted, bare, member, recreated} {
				c.Cleanup(func() {
					_, err := scratch.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
					c.Check(err, qt.IsNil)
				})
			}
			_, err := scratch.admin.ExecContext(c.Context(), "CREATE ROLE "+other)
			c.Assert(err, qt.IsNil)
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.up.sql"), []byte("CREATE TABLE t1 (id int PRIMARY KEY);\n"+
				"CREATE ROLE IF NOT EXISTS "+granted+";\nGRANT SELECT ON t1 TO "+granted+";\n"+
				"CREATE ROLE IF NOT EXISTS "+bare+";\n"+
				"CREATE ROLE IF NOT EXISTS "+member+";\nGRANT "+member+" TO "+granted+";\n"+
				fmt.Sprintf(test.fourth, recreated)), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.down.sql"), []byte("DROP TABLE t1;\n"), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
			arguments := []string{"migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadow, "--trust-replay-sql", "--dry-run"}

			first := clirun.Run(c, clirun.Ptah, options, arguments...)
			second := clirun.Run(c, clirun.Ptah, options, arguments...)

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
			c.Assert(generatedOn.ReplaceAllString(second.Stdout, ""), qt.Equals, generatedOn.ReplaceAllString(first.Stdout, ""))
			for _, role := range []string{granted, bare, member, recreated} {
				c.Assert(first.Stdout, qt.Contains, "CREATE ROLE IF NOT EXISTS `"+role+"`;")
			}
			c.Assert(first.Stdout, qt.Contains, "GRANT SELECT ON `t1` TO `"+granted+"`;")
			c.Assert(strings.Count(first.Stdout, "GRANT `"+member+"` TO `"+granted+"`;"), qt.Equals, test.memberships)
			c.Assert(first.Stdout, qt.Not(qt.Contains), other)
			for _, run := range []clirun.Result{first, second} {
				c.Assert(run.Stderr, qt.Matches, `(?s).*note: the checkpoint leaves out \d+ objects? the server held before the replay: [^\n]*`+
					regexp.QuoteMeta("role "+other)+`.*`)
				c.Assert(run.Stderr, qt.Not(qt.Matches), `(?s).*note: the checkpoint leaves out[^\n]*ptah_ck[rbmd]_.*`)
			}
		})
	}
}

// generatedOn matches the line a migration file carries with the time it was
// generated, the one line two checkpoints of one history differ in.
var generatedOn = regexp.MustCompile(`(?m)^-- Generated on: .*$`)

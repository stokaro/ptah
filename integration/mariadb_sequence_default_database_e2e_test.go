//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/sqlident"
)

// sequenceDefaultMigrations are, one version each, a sequence and a table
// whose key defaults to it, then the table's removal. MariaDB stores the
// default as nextval(`<database>`.`s`), with the database that ran the
// statement.
var sequenceDefaultMigrations = []map[string]string{
	{
		"0000000001_base.up.sql":   "CREATE SEQUENCE s;\nCREATE TABLE t2 (id int PRIMARY KEY DEFAULT NEXTVAL(s), n int);\n",
		"0000000001_base.down.sql": "DROP TABLE t2;\nDROP SEQUENCE s;\n",
	},
	{
		"0000000002_drop.up.sql":   "DROP TABLE t2;\n",
		"0000000002_drop.down.sql": "SELECT 1;\n",
	},
}

// writeSequenceDefaultMigrations writes the first versions of
// sequenceDefaultMigrations.
func writeSequenceDefaultMigrations(c *qt.C, versions int) string {
	c.Helper()
	dir := c.TempDir()
	for _, version := range sequenceDefaultMigrations[:versions] {
		for name, body := range version {
			c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
		}
	}
	return dir
}

// drawnKey inserts a row into t2 of database without its key and answers the
// key the default drew.
func (s mysqlScratch) drawnKey(c *qt.C, database string) int {
	c.Helper()
	conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, s.adminDSN, database))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	_, err = conn.ExecContext(c.Context(), "INSERT INTO t2 (n) VALUES (1)")
	c.Assert(err, qt.IsNil)
	var id int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT MAX(id) FROM t2").Scan(&id), qt.IsNil)
	return id
}

// TestMigrationsDownPlanNamesNoShadowDatabaseInASequenceDefaultE2E rolls the
// target back to the version that holds t2, with a rollback derived on a
// shadow database of another server. The target's server holds a database of
// the shadow's name with a sequence s that starts at 1000. The rollback creates
// t2 drawing from the target's own s, so the first row's key is 1. Written
// with the shadow's name, the rollback creates t2 drawing from the namesake's
// sequence, and the key is 1000; without the namesake it fails with error
// 1146 (stokaro/ptah#6710).
func TestMigrationsDownPlanNamesNoShadowDatabaseInASequenceDefaultE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
	targetName, target := scratch.database(c, "seq_target")
	shadowName, shadow := newMySQLFamilyScratch(c, dbtarget.MariaDBDevServer).database(c, "seq_shadow")
	scratch.namesake(c, shadowName)
	_, err := scratch.admin.ExecContext(c.Context(), "CREATE SEQUENCE `"+shadowName+"`.s START WITH 1000")
	c.Assert(err, qt.IsNil)
	dir := writeSequenceDefaultMigrations(c, 2)
	options := clirun.Options{
		Dir: c.TempDir(), Timeout: 2 * time.Minute,
		Env: append(clirun.WithoutPtahVariables(os.Environ()), "PTAH_TRUST_REPLAY_SQL=1"),
	}
	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", target, "--migrations-dir", dir,
		"--allow-destructive")
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))

	got := clirun.Run(c, clirun.Ptah, options, "migrations", "down", "--db-url", target, "--migrations-dir", dir,
		"--shadow-db", shadow, "--target", "1", "--plan", "--confirm")

	c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
	c.Assert(got.Stdout, qt.Contains, "DEFAULT (nextval(`s`))")
	c.Assert(got.Stdout, qt.Not(qt.Contains), shadowName)
	c.Assert(scratch.drawnKey(c, targetName), qt.Equals, 1)
}

// TestMigrationsCheckpointNamesNoShadowDatabaseInASequenceDefaultE2E squashes
// the sequence and t2 into a checkpoint replayed on a shadow database. The
// checkpoint creates the sequence and the default that reads it without the
// shadow's name, so the directory applied anywhere creates both in the
// database it runs in (stokaro/ptah#6710).
func TestMigrationsCheckpointNamesNoShadowDatabaseInASequenceDefaultE2E(t *testing.T) {
	c := qt.New(t)
	shadowName, shadow := newMySQLFamilyScratch(c, dbtarget.MariaDBDevServer).database(c, "seq_ckp")
	dir := writeSequenceDefaultMigrations(c, 1)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	got := clirun.Run(c, clirun.Ptah, options, "migrations", "checkpoint", "--migrations-dir", dir,
		"--shadow-db", shadow, "--trust-replay-sql", "--dry-run")

	c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
	c.Assert(got.Stdout, qt.Contains, "CREATE SEQUENCE `s`")
	c.Assert(got.Stdout, qt.Contains, "DEFAULT (nextval(`s`))")
	c.Assert(got.Stdout, qt.Not(qt.Contains), shadowName)
}

// TestSchemaApplySequenceDefaultConvergesE2E applies a sequence and a table
// whose key defaults to it, then applies the same file again. The read takes
// the database off the stored nextval(`<database>`.`s`), so the second apply
// plans nothing; compared with the stored text, it plans the default again on
// every run.
func TestSchemaApplySequenceDefaultConvergesE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
	targetName, target := scratch.database(c, "seq_apply")
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE SEQUENCE s;\nCREATE TABLE t2 (id int PRIMARY KEY DEFAULT NEXTVAL(s), n int);\n"),
		0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	apply := []string{"schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve"}
	first := clirun.Run(c, clirun.Ptah, options, apply...)
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))

	again := clirun.Run(c, clirun.Ptah, options, apply...)

	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	c.Assert(scratch.drawnKey(c, targetName), qt.Equals, 1)
}

// qualifiedSequenceDefaultsHCL declares, in the database {app}, the sequence
// s and the table t3 whose column a reads s qualified with {app} and whose
// column b reads the sequence s2 of the database {crm}.
const qualifiedSequenceDefaultsHCL = `schema "{app}" {}
sequence "s" {
  schema = schema.{app}
}
table "t3" {
  schema = schema.{app}
  column "id" {
    type = int
  }
  column "a" {
    type    = bigint
    null    = true
    default = sql("NEXTVAL({app}.s)")
  }
  column "b" {
    type    = bigint
    null    = true
    default = sql("NEXTVAL({crm}.s2)")
  }
  primary_key {
    columns = [column.id]
  }
}
`

// TestSchemaApplyQualifiedSequenceDefaultConvergesE2E applies a table whose
// defaults read one sequence qualified with the table's own database and one
// of another database, then plans it again, over a URL naming the database
// and over one naming the whole server. MariaDB stores both qualified and
// quoted, nextval(`app`.`s`), and a read of one database takes its own name
// off; each spelling is the declared reference, so the second plan is empty
// and each default draws from the sequence it names. Compared as written, the
// plan modified both columns again on every apply.
func TestSchemaApplyQualifiedSequenceDefaultConvergesE2E(t *testing.T) {
	for _, test := range []struct {
		name        string
		wholeServer bool
	}{
		{name: "one database"},
		{name: "a whole server", wholeServer: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
			crm, _ := scratch.builtAs(c, "seq_crm", "CREATE SEQUENCE s2 START WITH 500;")
			app, url := scratch.database(c, "seq_app")
			server, err := atlasurl.WithDatabaseName(scratch.adminURL, "")
			c.Assert(err, qt.IsNil)
			target := map[bool]string{false: url, true: server}[test.wholeServer]
			file := writeDeclaredSchemaFile(c, "schema.hcl", strings.NewReplacer("{app}", app, "{crm}", crm).Replace(qualifiedSequenceDefaultsHCL))
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
			apply := []string{"schema", "apply", "-u", target, "-s", app, "--to", "file://" + filepath.ToSlash(file)}

			applied := clirun.Run(c, clirun.Compat, options, append(apply, "--auto-approve")...)
			planned := clirun.Run(c, clirun.Compat, options, append(apply, "--dry-run")...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made", historyComment(planned))
			var drawn string
			c.Assert(scratch.admin.QueryRowContext(c.Context(),
				"SELECT (SELECT GROUP_CONCAT(COLUMN_DEFAULT ORDER BY COLUMN_NAME SEPARATOR ' ') FROM information_schema.COLUMNS "+
					"WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 't3' AND COLUMN_NAME IN ('a', 'b'))", app,
			).Scan(&drawn), qt.IsNil)
			c.Assert(drawn, qt.Equals, "nextval(`"+app+"`.`s`) nextval(`"+crm+"`.`s2`)")
			_, err = scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.t3 (id) VALUES (1)", sqlident.Quote("mariadb", app)))
			c.Assert(err, qt.IsNil)
			c.Assert(scratch.admin.QueryRowContext(c.Context(),
				"SELECT CONCAT(a, ' ', b) FROM `"+app+"`.t3 WHERE id = 1").Scan(&drawn), qt.IsNil)
			c.Assert(drawn, qt.Equals, "1 500")
		})
	}
}

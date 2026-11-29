//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A MariaDB server whose lower_case_table_names was raised from 0 to 1 holds
// the database PTAH_REFOLD beside the ptah_refold these tests create, and the
// table T of ptah_refold_t beside their t. It reaches ptah_refold and t by
// either spelling, so a plan that drops PTAH_REFOLD drops ptah_refold with
// every table in it. Every run whose selection covers both names is refused
// before anything is planned: --schemas, --include and --exclude, and a run
// with no selector, which covers every name the server holds. Each test reads
// the rows back after the run.

// refoldedDatabase is the database the tests create beside PTAH_REFOLD, which
// the CI step created before the server was started again with
// lower_case_table_names=1.
const refoldedDatabase = "ptah_refold"

// refoldedTables is the database whose table T the CI step created, beside
// the t the tests create.
const refoldedTables = "ptah_refold_t"

// refoldedSchema declares ptah_refold with the table keep.
const refoldedSchema = "CREATE DATABASE `ptah_refold`;\n" +
	"CREATE TABLE `ptah_refold`.`keep` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"

// refoldedHCL declares ptah_refold with the table keep in Atlas HCL, which
// ptah-compat reads without a dev database.
const refoldedHCL = `schema "ptah_refold" {}
table "keep" {
  schema = schema.ptah_refold
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
`

// refoldedRun is the server and the rows a test reads back.
type refoldedRun struct {
	admin *sql.DB
	url   string
}

// newRefoldedRun asserts the server's setting and the names it holds, and
// creates ptah_refold.keep and ptah_refold_t.t with one row each, removed when
// the test ends.
func newRefoldedRun(c *qt.C) refoldedRun {
	c.Helper()
	scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBRefoldedServer)
	var setting int
	c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT @@lower_case_table_names").Scan(&setting), qt.IsNil)
	c.Assert(setting, qt.Equals, 1)
	var held int
	c.Assert(scratch.admin.QueryRowContext(c.Context(), `SELECT COUNT(*) FROM information_schema.SCHEMATA
		WHERE CAST(SCHEMA_NAME AS BINARY) IN (CAST('PTAH_REFOLD' AS BINARY), CAST('ptah_refold_t' AS BINARY))`).Scan(&held), qt.IsNil)
	c.Assert(held, qt.Equals, 2, qt.Commentf("the server must hold PTAH_REFOLD and ptah_refold_t.T from the CI step"))
	for _, statement := range []string{
		"CREATE DATABASE `ptah_refold`",
		"CREATE TABLE `ptah_refold`.`keep` (`id` int NOT NULL, PRIMARY KEY (`id`))",
		"INSERT INTO `ptah_refold`.`keep` (`id`) VALUES (1)",
		"CREATE TABLE `ptah_refold_t`.`t` (`id` int NOT NULL, PRIMARY KEY (`id`))",
		"INSERT INTO `ptah_refold_t`.`t` (`id`) VALUES (1)",
	} {
		_, err := scratch.admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	c.Cleanup(func() {
		ctx := context.Background()
		dropMySQLDatabase(c, ctx, scratch.admin, refoldedDatabase)
		_, err := scratch.admin.ExecContext(ctx, "DROP TABLE IF EXISTS `ptah_refold_t`.`t`")
		c.Check(err, qt.IsNil)
	})
	return refoldedRun{admin: scratch.admin, url: scratch.adminURL}
}

// rows is the number of rows table holds in database, read by the lowered
// names the server reaches.
func (r refoldedRun) rows(c *qt.C, database, table string) int {
	c.Helper()
	var count int
	// #nosec G202 -- the database and the table are names this test created.
	c.Assert(r.admin.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM `"+database+"`.`"+table+"`").Scan(&count), qt.IsNil)
	return count
}

// args is args with each placeholder [TestRefoldedNamesakesMariaDBE2E_FailurePath]
// names replaced by its value.
func (r refoldedRun) args(c *qt.C, args []string) []string {
	c.Helper()
	replacer := strings.NewReplacer(
		"<server>", r.url,
		"<tables>", asMySQLURL(replaceMySQLDatabaseName(c, r.url, refoldedTables)),
		"<sql>", refoldedFile(c, "schema.sql", refoldedSchema),
		"<tablesql>", refoldedFile(c, "tables.sql", "CREATE TABLE `t` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"),
		"<hcl>", refoldedFile(c, "schema.hcl", refoldedHCL),
	)
	replaced := make([]string, len(args))
	for i, arg := range args {
		replaced[i] = replacer.Replace(arg)
	}
	return replaced
}

// file writes body to a new file and returns its path.
func refoldedFile(c *qt.C, name, body string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), name)
	c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	return path
}

// Each run whose selection covers PTAH_REFOLD and ptah_refold, or T and t, is
// refused naming both, and ptah_refold.keep and ptah_refold_t.t keep their
// rows. Without the refusal the whole-server apply drops ptah_refold through
// `DROP DATABASE PTAH_REFOLD`, the run on ptah_refold_t drops t through `DROP
// TABLE T`, and `--schemas PTAH_REFOLD` drops ptah_refold the same way.
//
// In args, <server> is the server's URL, <tables> the URL of ptah_refold_t,
// <sql> a file that declares ptah_refold.keep, <tablesql> one that declares t,
// and <hcl> the HCL file that declares ptah_refold.keep.
func TestRefoldedNamesakesMariaDBE2E_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		target clirun.Target
		args   []string
		stderr string
	}{
		{
			name: "apply with no selector", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<sql>", "--auto-approve"},
			stderr: `the comparison holds "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "apply with --schemas in upper case", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<sql>", "--auto-approve", "--schemas", "PTAH_REFOLD"},
			stderr: `selector "PTAH_REFOLD" meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "apply with --schemas in lower case", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<sql>", "--auto-approve", "--schemas", "ptah_refold"},
			stderr: `selector "ptah_refold" meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "apply with --include", target: clirun.Ptah,
			args: []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<sql>", "--auto-approve", "--include", "ptah_refold.keep"},
			stderr: `selector "ptah_refold.keep" meets "PTAH_REFOLD.keep" and "ptah_refold.keep", ` +
				`which the server holds as separate names`,
		},
		{
			name: "apply on the database that holds T and t", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<tables>", "--schema-file", "<tablesql>", "--auto-approve"},
			stderr: `the comparison holds "ptah_refold_t.T" and "ptah_refold_t.t", which the server holds as separate names`,
		},
		{
			name: "diff with no selector", target: clirun.Ptah,
			args:   []string{"schema", "diff", "--from", "<server>", "--to", "<sql>"},
			stderr: `the comparison holds "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "compat apply with no selector", target: clirun.Compat,
			args:   []string{"schema", "apply", "--url", "<server>", "--to", "file://<hcl>", "--auto-approve"},
			stderr: `the comparison holds "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "compat apply with --schema", target: clirun.Compat,
			args:   []string{"schema", "apply", "--url", "<server>", "--to", "file://<hcl>", "--auto-approve", "--schema", "PTAH_REFOLD"},
			stderr: `selector "PTAH_REFOLD" meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newRefoldedRun(c)

			ran := clirun.Run(c, test.target, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute}, run.args(c, test.args)...)

			c.Assert(ran.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", ran.Stdout, ran.Stderr))
			c.Assert(ran.Stderr, qt.Contains, test.stderr)
			c.Assert(ran.Stdout, qt.Not(qt.Contains), "DROP")
			c.Assert(run.rows(c, refoldedDatabase, "keep"), qt.Equals, 1)
			c.Assert(run.rows(c, refoldedTables, "t"), qt.Equals, 1)
		})
	}
}

// A selection that covers neither name of a pair runs: `--schemas` of another
// database applies the file's table there, and ptah_refold.keep keeps its row.
func TestRefoldedNamesakesMariaDBE2E_HappyPath(t *testing.T) {
	c := qt.New(t)
	run := newRefoldedRun(c)
	c.Cleanup(func() { dropMySQLDatabase(c, context.Background(), run.admin, "ptah_refold_other") })
	document := refoldedFile(c, "other.sql", "CREATE DATABASE `ptah_refold_other`;\n"+
		"CREATE TABLE `ptah_refold_other`.`t` (`id` int NOT NULL, PRIMARY KEY (`id`));\n")

	ran := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
		"schema", "apply", "--db-url", run.url, "--schema-file", document, "--auto-approve", "--schemas", "ptah_refold_other")

	c.Assert(ran.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", ran.Stdout, ran.Stderr))
	c.Assert(run.rows(c, "ptah_refold_other", "t"), qt.Equals, 0)
	c.Assert(run.rows(c, refoldedDatabase, "keep"), qt.Equals, 1)
}

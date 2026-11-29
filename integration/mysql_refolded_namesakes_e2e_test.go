//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A MariaDB server whose lower_case_table_names was raised from 0 to 1 holds
// the database PTAH_REFOLD beside the ptah_refold these tests create, the
// table T of ptah_refold_t beside their t, and the view V of ptah_refold_v
// beside their v. It reaches ptah_refold, t and v by either spelling, so a
// plan that drops PTAH_REFOLD drops ptah_refold with every table in it. Every
// run that keeps both names of a pair after its selection is refused before
// anything is planned: a --schemas name or an --include pattern that meets
// both, a run with no selector, which covers every name the server holds, a
// URL naming either database, and a read of either pair. A run that leaves
// both out runs. Each test reads the rows back after the run.

// refoldedDatabase is the database the tests create beside PTAH_REFOLD, which
// the CI step created before the server was started again with
// lower_case_table_names=1.
const refoldedDatabase = "ptah_refold"

// refoldedTables is the database whose table T the CI step created, beside
// the t the tests create.
const refoldedTables = "ptah_refold_t"

// refoldedViews is the database whose view V the CI step created, beside the
// v the tests create.
const refoldedViews = "ptah_refold_v"

// refoldedOther is a database the tests create that no name of a pair is in.
const refoldedOther = "ptah_refold_other"

// refoldedSchema declares ptah_refold with the table keep.
const refoldedSchema = "CREATE DATABASE `ptah_refold`;\n" +
	"CREATE TABLE `ptah_refold`.`keep` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"

// refoldedKeep declares keep alone, for a URL naming the database.
const refoldedKeep = "CREATE TABLE `keep` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"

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

// refoldedOtherSchema declares ptah_refold_other with the table t, as the
// tests create it.
const refoldedOtherSchema = "CREATE DATABASE `ptah_refold_other`;\n" +
	"CREATE TABLE `ptah_refold_other`.`t` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"

// refoldedOtherHCL is [refoldedOtherSchema] in Atlas HCL.
const refoldedOtherHCL = `schema "ptah_refold_other" {}
table "t" {
  schema = schema.ptah_refold_other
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
// creates ptah_refold.keep, ptah_refold.other, ptah_refold_t.t and
// ptah_refold_other.t with one row each, and the view ptah_refold_v.v, removed
// when the test ends.
func newRefoldedRun(c *qt.C) refoldedRun {
	c.Helper()
	scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBRefoldedServer)
	var setting int
	c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT @@lower_case_table_names").Scan(&setting), qt.IsNil)
	c.Assert(setting, qt.Equals, 1)
	var held int
	c.Assert(scratch.admin.QueryRowContext(c.Context(), `SELECT COUNT(*) FROM information_schema.SCHEMATA
		WHERE CAST(SCHEMA_NAME AS BINARY) IN (CAST('PTAH_REFOLD' AS BINARY), CAST('ptah_refold_t' AS BINARY), CAST('ptah_refold_v' AS BINARY))`).Scan(&held), qt.IsNil)
	c.Assert(held, qt.Equals, 3, qt.Commentf("the server must hold PTAH_REFOLD, ptah_refold_t.T and ptah_refold_v.V from the CI step"))
	for _, statement := range []string{
		"CREATE DATABASE `ptah_refold`",
		"CREATE TABLE `ptah_refold`.`keep` (`id` int NOT NULL, PRIMARY KEY (`id`))",
		"INSERT INTO `ptah_refold`.`keep` (`id`) VALUES (1)",
		"CREATE TABLE `ptah_refold`.`other` (`id` int NOT NULL, PRIMARY KEY (`id`))",
		"INSERT INTO `ptah_refold`.`other` (`id`) VALUES (1)",
		"CREATE TABLE `ptah_refold_t`.`t` (`id` int NOT NULL, PRIMARY KEY (`id`))",
		"INSERT INTO `ptah_refold_t`.`t` (`id`) VALUES (1)",
		"CREATE VIEW `ptah_refold_v`.`v` AS SELECT `id` FROM `ptah_refold_v`.`base`",
		"CREATE DATABASE `ptah_refold_other`",
		"CREATE TABLE `ptah_refold_other`.`t` (`id` int NOT NULL, PRIMARY KEY (`id`))",
		"INSERT INTO `ptah_refold_other`.`t` (`id`) VALUES (1)",
	} {
		_, err := scratch.admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	c.Cleanup(func() {
		ctx := context.Background()
		dropMySQLDatabase(c, ctx, scratch.admin, refoldedDatabase)
		dropMySQLDatabase(c, ctx, scratch.admin, refoldedOther)
		_, err := scratch.admin.ExecContext(ctx, "DROP TABLE IF EXISTS `ptah_refold_t`.`t`")
		c.Check(err, qt.IsNil)
		_, err = scratch.admin.ExecContext(ctx, "DROP VIEW IF EXISTS `ptah_refold_v`.`v`")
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
		"<upper>", asMySQLURL(replaceMySQLDatabaseName(c, r.url, "PTAH_REFOLD")),
		"<lower>", asMySQLURL(replaceMySQLDatabaseName(c, r.url, refoldedDatabase)),
		"<views>", asMySQLURL(replaceMySQLDatabaseName(c, r.url, refoldedViews)),
		"<otherurl>", asMySQLURL(replaceMySQLDatabaseName(c, r.url, refoldedOther)),
		"<other>", writeSchema(c, "other.sql", refoldedOtherSchema),
		"<otherhcl>", writeSchema(c, "other.hcl", refoldedOtherHCL),
		"<dir>", c.TempDir(),
		"<keep>", writeSchema(c, "keep.sql", refoldedKeep),
		"<sql>", writeSchema(c, "schema.sql", refoldedSchema),
		"<tablesql>", writeSchema(c, "tables.sql", "CREATE TABLE `t` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"),
		"<hcl>", writeSchema(c, "schema.hcl", refoldedHCL),
	)
	replaced := make([]string, len(args))
	for i, arg := range args {
		replaced[i] = replacer.Replace(arg)
	}
	return replaced
}

// Each run that keeps PTAH_REFOLD and ptah_refold, T and t, or V and v, is
// refused naming both, and ptah_refold.keep, ptah_refold.other and
// ptah_refold_t.t keep their rows. Without the refusal the whole-server apply drops
// ptah_refold through `DROP DATABASE PTAH_REFOLD`, the run on ptah_refold_t
// drops t through `DROP TABLE T`, `--schemas PTAH_REFOLD` drops ptah_refold the
// same way, and every verb on a URL naming PTAH_REFOLD reaches ptah_refold: the
// apply for a file declaring keep alone drops other, and so do the generated
// migration, drop-all and clean. A read of either pair describes the primary
// key of a table as (id, id). An exclusion that leaves one table out keeps
// both databases, and an include pattern that meets both keeps them.
//
// In args, <server> is the server's URL, <tables> and <views> the URLs of
// ptah_refold_t and ptah_refold_v, <upper> and <lower> the URLs naming
// PTAH_REFOLD and ptah_refold, <dir> an empty directory, <keep> a file that
// declares keep alone, <sql> a file that declares ptah_refold.keep,
// <tablesql> one that declares t, and <hcl> the HCL file that declares
// ptah_refold.keep.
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
			stderr: `the read covers "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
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
			args:   []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<sql>", "--auto-approve", "--include", "ptah_refold.keep"},
			stderr: `the read covers "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "apply with --include of a whole database", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<sql>", "--auto-approve", "--include", "ptah_refold.*"},
			stderr: `the read covers "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "apply with --exclude of one table", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<sql>", "--auto-approve", "--exclude", "ptah_refold.other"},
			stderr: `the read covers "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "apply on the database that holds T and t", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<tables>", "--schema-file", "<tablesql>", "--auto-approve"},
			stderr: `the read covers "ptah_refold_t.T" and "ptah_refold_t.t", which the server holds as separate names`,
		},
		{
			name: "diff with no selector", target: clirun.Ptah,
			args:   []string{"schema", "diff", "--from", "<server>", "--to", "<sql>"},
			stderr: `the read covers "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "compat apply with no selector", target: clirun.Compat,
			args:   []string{"schema", "apply", "--url", "<server>", "--to", "file://<hcl>", "--auto-approve"},
			stderr: `the read covers "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "compat apply with --schema", target: clirun.Compat,
			args:   []string{"schema", "apply", "--url", "<server>", "--to", "file://<hcl>", "--auto-approve", "--schema", "PTAH_REFOLD"},
			stderr: `selector "PTAH_REFOLD" meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "apply on a URL naming PTAH_REFOLD", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<upper>", "--schema-file", "<keep>", "--auto-approve"},
			stderr: `database "PTAH_REFOLD" in the URL meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "apply on a URL naming ptah_refold", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<lower>", "--schema-file", "<keep>", "--auto-approve"},
			stderr: `database "ptah_refold" in the URL meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "migrations generate on a URL naming PTAH_REFOLD", target: clirun.Ptah,
			args:   []string{"migrations", "generate", "--db-url", "<upper>", "--schema-file", "<keep>", "--migrations-dir", "<dir>"},
			stderr: `database "PTAH_REFOLD" in the URL meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "drop-all on a URL naming PTAH_REFOLD", target: clirun.Ptah,
			args:   []string{"db", "drop-all", "--db-url", "<upper>", "--auto-approve"},
			stderr: `database "PTAH_REFOLD" in the URL meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "compat apply on a URL naming PTAH_REFOLD", target: clirun.Compat,
			args:   []string{"schema", "apply", "--url", "<upper>", "--to", "file://<hcl>", "--auto-approve"},
			stderr: `database "PTAH_REFOLD" in the URL meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "compat clean on a URL naming PTAH_REFOLD", target: clirun.Compat,
			args:   []string{"schema", "clean", "--url", "<upper>", "--auto-approve"},
			stderr: `database "PTAH_REFOLD" in the URL meets "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "inspect of the whole server", target: clirun.Ptah,
			args:   []string{"schema", "inspect", "--db-url", "<server>"},
			stderr: `the read covers "PTAH_REFOLD" and "ptah_refold", which the server holds as separate names`,
		},
		{
			name: "inspect of the database that holds T and t", target: clirun.Ptah,
			args:   []string{"schema", "inspect", "--db-url", "<tables>"},
			stderr: `the read covers "ptah_refold_t.T" and "ptah_refold_t.t", which the server holds as separate names`,
		},
		{
			name: "inspect of the database that holds V and v", target: clirun.Ptah,
			args:   []string{"schema", "inspect", "--db-url", "<views>"},
			stderr: `the read covers "ptah_refold_v.V" and "ptah_refold_v.v", which the server holds as separate names`,
		},
		{
			name: "db read of the database that holds V and v", target: clirun.Ptah,
			args:   []string{"db", "read", "--db-url", "<views>"},
			stderr: `the read covers "ptah_refold_v.V" and "ptah_refold_v.v", which the server holds as separate names`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newRefoldedRun(c)

			ran := clirun.Run(c, test.target, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute}, run.args(c, test.args)...)

			c.Assert(ran.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", ran.Stdout, ran.Stderr))
			c.Assert(ran.Stderr, qt.Contains, test.stderr)
			c.Assert(ran.Stdout, qt.Not(qt.Contains), "DROP TABLE")
			c.Assert(ran.Stdout, qt.Not(qt.Contains), "DROP DATABASE")
			c.Assert(run.rows(c, refoldedDatabase, "keep"), qt.Equals, 1)
			c.Assert(run.rows(c, refoldedDatabase, "other"), qt.Equals, 1)
			c.Assert(run.rows(c, refoldedTables, "t"), qt.Equals, 1)
		})
	}
}

// A run that keeps no two names of a pair after its selection runs, and plans
// nothing for the database it keeps: --schemas or --include of another
// database, in either letter case, an exclusion of every database that holds
// a pair, and a URL naming another database, on both binaries; and a read-only
// inspect with the same selections. No plan rebuilds a primary key, which a
// read that merged a pair's keys into (id, id) would, and ptah_refold.keep and
// ptah_refold_other.t keep their rows.
//
// The placeholders in args are [TestRefoldedNamesakesMariaDBE2E_FailurePath]'s,
// and <otherurl> is the URL naming ptah_refold_other, <other> a file that
// declares ptah_refold_other.t and <otherhcl> the same in HCL.
func TestRefoldedNamesakesMariaDBE2E_HappyPath(t *testing.T) {
	excludePairs := []string{"--exclude", "PTAH_REFOLD", "--exclude", "ptah_refold", "--exclude", "ptah_refold_t", "--exclude", "ptah_refold_v"}
	tests := []struct {
		name   string
		target clirun.Target
		args   []string
		stdout string
	}{
		{
			name: "apply with --schemas", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<other>", "--dry-run", "--schemas", "ptah_refold_other"},
			stdout: "Schema is synced, no changes to be made.",
		},
		{
			name: "apply with --include", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<other>", "--dry-run", "--include", "ptah_refold_other.*"},
			stdout: "Schema is synced, no changes to be made.",
		},
		{
			name: "apply with --include in upper case", target: clirun.Ptah,
			args:   []string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<other>", "--dry-run", "--include", "PTAH_REFOLD_OTHER.*"},
			stdout: "Schema is synced, no changes to be made.",
		},
		{
			name: "apply that excludes every database holding a pair", target: clirun.Ptah,
			args:   append([]string{"schema", "apply", "--db-url", "<server>", "--schema-file", "<other>", "--dry-run"}, excludePairs...),
			stdout: "Schema is synced, no changes to be made.",
		},
		{
			name: "apply on a URL naming another database", target: clirun.Ptah,
			args: []string{
				"schema", "apply", "--db-url", "<otherurl>", "--schema-file", "<tablesql>", "--dry-run",
			},
			stdout: "Schema is synced, no changes to be made.",
		},
		{
			name: "compat apply with --include", target: clirun.Compat,
			args:   []string{"schema", "apply", "--url", "<server>", "--to", "file://<otherhcl>", "--dry-run", "--include", "ptah_refold_other.*"},
			stdout: "Schema is synced, no changes to be made",
		},
		{
			name: "compat apply that excludes every database holding a pair", target: clirun.Compat,
			args:   append([]string{"schema", "apply", "--url", "<server>", "--to", "file://<otherhcl>", "--dry-run"}, excludePairs...),
			stdout: "Schema is synced, no changes to be made",
		},
		{
			name: "inspect with --include", target: clirun.Ptah,
			args:   []string{"schema", "inspect", "--db-url", "<server>", "--include", "ptah_refold_other.*"},
			stdout: "ptah_refold_other",
		},
		{
			name: "inspect that excludes every database holding a pair", target: clirun.Ptah,
			args:   append([]string{"schema", "inspect", "--db-url", "<server>"}, excludePairs...),
			stdout: "ptah_refold_other",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newRefoldedRun(c)

			ran := clirun.Run(c, test.target, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute}, run.args(c, test.args)...)

			c.Assert(ran.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", ran.Stdout, ran.Stderr))
			c.Assert(ran.Stdout, qt.Contains, test.stdout)
			c.Assert(ran.Stdout, qt.Not(qt.Contains), "DROP PRIMARY KEY")
			c.Assert(run.rows(c, refoldedDatabase, "keep"), qt.Equals, 1)
			c.Assert(run.rows(c, refoldedOther, "t"), qt.Equals, 1)
		})
	}
}

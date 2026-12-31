//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// clickHouseViewTargetDatabase is an empty scratch database on ClickHouse, with
// its URL and a connection to it.
func clickHouseViewTargetDatabase(c *qt.C) (url, database string) {
	c.Helper()
	url = createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT currentDatabase()").Scan(&database), qt.IsNil)
	return url, database
}

// A database holding a view created with TO reads back as itself: `schema
// inspect --format sql` wrote the view as `ENGINE = MergeTree ORDER BY
// tuple()` with a comment that its storage was not captured, and a plan
// against that file reported "1 comparison limit remains unresolved"
// (stokaro/ptah#7131). Measured on 26.11: the server stores the view as
// `CREATE MATERIALIZED VIEW db.mv TO db.dst (`c` UInt64) AS SELECT ...`, with
// no inner table.
func TestClickHouseInspectedViewTargetReadsBackSyncedE2E(t *testing.T) {
	c := qt.New(t)
	url, database := clickHouseViewTargetDatabase(c)
	conn := connectDevDialect(c, url)
	for _, statement := range []string{
		"CREATE TABLE src (id UInt64, c UInt64) ENGINE = MergeTree ORDER BY id",
		"CREATE TABLE dst (c UInt64) ENGINE = MergeTree ORDER BY c",
		"CREATE MATERIALIZED VIEW routed TO " + database + ".dst AS SELECT c FROM " + database + ".src",
	} {
		rebuildExec(c, conn, statement)
	}

	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", url, "--format", "sql")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `routed` TO `dst` AS\nSELECT c FROM src\n;")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "view-storage")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "`routed` ENGINE")
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(inspected.Stdout), 0o600), qt.IsNil)

	drift := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "drift", "--db-url", url, "--schema-file", schema)
	c.Assert(drift.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", drift.Stdout, drift.Stderr))
	c.Assert(drift.Stdout, qt.Contains, "No schema drift detected.")
	plan := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", url, "--schema-file", schema, "--dry-run")
	c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", plan.Stdout, plan.Stderr))
	c.Assert(plan.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
	c.Assert(plan.Stderr, qt.Not(qt.Contains), "comparison limit")
}

// A schema file that declares a view with TO creates it with TO and no inner
// table, so the rows it reads go to the table it names, and a second plan has
// nothing to do (stokaro/ptah#7109). The view is declared before its tables,
// which the plan orders first.
func TestClickHouseViewTargetAppliesFromASchemaFileE2E(t *testing.T) {
	c := qt.New(t)
	url, _ := clickHouseViewTargetDatabase(c)
	conn := connectDevDialect(c, url)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(
		"CREATE MATERIALIZED VIEW routed TO dst AS SELECT c FROM src;\n"+
			"CREATE TABLE src (id UInt64, c UInt64) ENGINE = MergeTree ORDER BY id;\n"+
			"CREATE TABLE dst (c UInt64) ENGINE = MergeTree ORDER BY c;\n",
	), 0o600), qt.IsNil)

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	rebuildExec(c, conn, "INSERT INTO src VALUES (1, 17), (2, 23)")
	var routed, inner uint64
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT sum(c) FROM dst").Scan(&routed), qt.IsNil)
	c.Assert(routed, qt.Equals, uint64(40))
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%'",
	).Scan(&inner), qt.IsNil)
	c.Assert(inner, qt.Equals, uint64(0))
	plan := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", url, "--schema-file", schema, "--dry-run")
	c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", plan.Stdout, plan.Stderr))
	c.Assert(plan.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// A target with a backslash in its name, or in the name of its database, gets the
// rows of the view, and a schema read back from the server names the same table.
// ClickHouse reads a backslash inside a backquoted name as an escape: written
// once, `a\tb` names a table with a tab in its name, which the server does not
// hold.
func TestClickHouseViewTargetKeepsABackslashE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range clickHouseServers(c) {
		for _, name := range []string{"`a\\\\tb`", "`end\\\\`"} {
			t.Run(server.name+" "+name, func(t *testing.T) {
				c := qt.New(t)
				url, apply := clickHouseApplyTwice(c, server.url)
				conn := connectDevDialect(c, url)

				applied := apply("CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
					"CREATE TABLE " + name + " (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
					"CREATE MATERIALIZED VIEW routed TO " + name + " AS SELECT id FROM src;\n")

				c.Assert(applied[1], qt.Equals, "Schema is synced, no changes to be made.\n")
				assertRoutedRows(c, conn, name)
				inspected := writeSchemaSQL(c, string(runPtahStdout(c, "schema", "inspect", "--db-url", url, "--format", "sql")))
				drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", inspected)
				c.Assert(drift.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", drift.Stdout, drift.Stderr))
			})
		}
		t.Run(server.name+" another database", func(t *testing.T) {
			c := qt.New(t)
			url, apply := clickHouseApplyTwice(c, server.url)
			conn := connectDevDialect(c, url)
			archive := fmt.Sprintf("`ptah\\\\t_%d`", time.Now().UnixNano())
			rebuildExec(c, conn, "CREATE DATABASE "+archive)
			c.Cleanup(func() {
				_, err := conn.ExecContext(context.Background(), "DROP DATABASE "+archive+" SYNC")
				c.Check(err, qt.IsNil)
			})
			rebuildExec(c, conn, "CREATE TABLE "+archive+".dst (id UInt64) ENGINE = MergeTree ORDER BY id")

			applied := apply("CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
				"CREATE MATERIALIZED VIEW routed TO " + archive + ".dst AS SELECT id FROM src;\n")

			c.Assert(applied[1], qt.Equals, "Schema is synced, no changes to be made.\n")
			assertRoutedRows(c, conn, archive+".dst")
		})
	}
}

// assertRoutedRows inserts into src and reads what arrives in target.
func assertRoutedRows(c *qt.C, conn *dbschema.DatabaseConnection, target string) {
	c.Helper()
	rebuildExec(c, conn, "INSERT INTO src VALUES (17), (23)")
	var routed uint64
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT sum(id) FROM "+target).Scan(&routed), qt.IsNil)
	c.Assert(routed, qt.Equals, uint64(40))
}

// clickHouseRoutedViewFile writes a schema file declaring the view routed over
// src with the given storage clause and query, beside src, dst and other.
func clickHouseRoutedViewFile(c *qt.C, storage, query string) string {
	c.Helper()
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(
		"CREATE TABLE src (id UInt64, c UInt64) ENGINE = MergeTree ORDER BY id;\n"+
			"CREATE TABLE dst (c UInt64) ENGINE = MergeTree ORDER BY c;\n"+
			"CREATE TABLE other (c UInt64) ENGINE = MergeTree ORDER BY c;\n"+
			"CREATE MATERIALIZED VIEW routed "+storage+" AS "+query+";\n",
	), 0o600), qt.IsNil)
	return schema
}

// clickHouseRoutedView is a scratch database holding a view that sends its
// rows to dst.
func clickHouseRoutedView(c *qt.C) (url, database string) {
	c.Helper()
	url, database = clickHouseViewTargetDatabase(c)
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", url,
		"--schema-file", clickHouseRoutedViewFile(c, "TO dst", "SELECT c FROM src"), "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	return url, database
}

// A target the file states differently from the database is reported
// undecided, naming both tables, and nothing is planned for it: ClickHouse
// changes no view's target in place (26.11 answers ALTER TABLE routed MODIFY
// TO other with a syntax error), and replacing the view would stop the rows
// going where they went.
func TestClickHouseChangedViewTargetIsUndecidedE2E(t *testing.T) {
	c := qt.New(t)
	url, database := clickHouseRoutedView(c)
	schema := clickHouseRoutedViewFile(c, "TO other", "SELECT c FROM src")

	drift := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "drift", "--db-url", url, "--schema-file", schema)

	c.Assert(drift.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", drift.Stdout, drift.Stderr))
	c.Assert(drift.Stdout, qt.Contains, `- ptah.run/clickhouse/view-storage "`+database+`.routed"`)
	c.Assert(drift.Stderr, qt.Contains, "the database keeps the view's rows in "+database+".dst, and the desired source keeps them in "+database+".other")
	plan := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", url, "--schema-file", schema, "--dry-run")
	c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", plan.Stdout, plan.Stderr))
	c.Assert(plan.Stdout, qt.Not(qt.Contains), "routed")
}

// A file that writes the view with neither TO nor ENGINE makes no claim about
// its storage, so a changed query creates the view again with the target the
// database holds.
func TestClickHouseViewWithoutTargetKeepsTheHeldTargetE2E(t *testing.T) {
	c := qt.New(t)
	url, _ := clickHouseRoutedView(c)
	schema := clickHouseRoutedViewFile(c, "", "SELECT c + 1 AS c FROM src")

	plan := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", url, "--schema-file", schema, "--dry-run")

	c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", plan.Stdout, plan.Stderr))
	c.Assert(plan.Stdout, qt.Contains, "DROP VIEW `routed`;")
	c.Assert(plan.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `routed` TO `dst` AS\nSELECT c + 1 AS c FROM src;")
}

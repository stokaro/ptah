//go:build integration

package integration_test

import (
	"context"
	neturl "net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/dbschema"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// workloadEntityReads reads back every workload entity whose name starts with
// prefix, and the tables of the run's database, so one assertion covers the
// entities a plan changed and the ones it had to leave alone. The apply log
// table is Ptah's own and is left out.
func workloadEntityReads(prefix string) []string {
	return []string{
		"SELECT name || ': ' || create_query FROM system.resources WHERE startsWith(name, '" + prefix + "')",
		"SELECT name || ': ' || create_query FROM system.workloads WHERE startsWith(name, '" + prefix + "')",
		"SELECT name FROM system.tables WHERE database = currentDatabase() AND name != 'ptah_schema_apply_log'",
	}
}

// dropWorkloadEntitiesOnCleanup drops the entities the statements name when
// the test ends, failed halfway or not, and then checks that the server holds
// no entity whose name starts with prefix. Entities belong to the whole
// server, the shared CI server included, so a leftover would reach every
// later test that reads them. The tests of this file do not run in parallel,
// and testcontour runs one package at a time, so no other test reads the
// server's entities while they exist.
func dropWorkloadEntitiesOnCleanup(c *qt.C, conn *dbschema.DatabaseConnection, prefix string, statements ...string) {
	c.Helper()
	c.Cleanup(func() {
		// The test's context is canceled before cleanups run.
		ctx := context.Background()
		for _, statement := range statements {
			_, _ = conn.ExecContext(ctx, statement)
		}
		var left uint64
		err := conn.QueryRowContext(ctx, "SELECT (SELECT count() FROM system.workloads WHERE startsWith(name, ?)) + "+
			"(SELECT count() FROM system.resources WHERE startsWith(name, ?))", prefix, prefix).Scan(&left)
		c.Check(err, qt.IsNil)
		c.Check(left, qt.Equals, uint64(0))
	})
}

// unmanagedEntityLine is the line a plan prints for a workload entity of noun
// the server holds and the schema does not declare.
func unmanagedEntityLine(noun, name string) string {
	return "UNMANAGED: ClickHouse " + strings.ToLower(noun) + " " + name + ": the schema does not declare it, so nothing is planned for it; " +
		"DROP " + noun + " in a migration removes it"
}

// TestApplyClickHouseWorkloadEntitiesE2E declares a disk resource and a
// workload hierarchy, applies it, and reads the server back. An inspection
// writes the applied entities, the parent before the child. An administrator
// then adds a workload below the declared root and one below a declared
// child, and the next declaration changes a setting and leaves two declared
// workloads out. The hierarchy gives the declaration no authority over a
// workload it does not state: the apply drops nothing, prints an UNMANAGED
// line for each undeclared entity, and the server still holds each one; the
// next plan reports the schema synced beside the same lines, and so do schema
// diff and migrations generate. Each workload hangs below one root, so the
// test runs on 24.11 to 25.x, which hold one root, as on 26.x. Entities
// belong to the server, so every name carries a suffix of its own and the test
// drops exactly what it created. 25.8 refuses a byte rate written as a string
// such as '2Mi', so the rate is a number.
func TestApplyClickHouseWorkloadEntitiesE2E(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	p := "pw" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	dropWorkloadEntitiesOnCleanup(c, conn, p,
		"DROP WORKLOAD IF EXISTS "+p+"below_child", "DROP WORKLOAD IF EXISTS "+p+"below_root",
		"DROP WORKLOAD IF EXISTS "+p+"leaf", "DROP WORKLOAD IF EXISTS "+p+"grand", "DROP WORKLOAD IF EXISTS "+p+"child",
		"DROP WORKLOAD IF EXISTS "+p+"root", "DROP RESOURCE IF EXISTS "+p+"io", "DROP RESOURCE IF EXISTS "+p+"u_io",
	)
	rebuildExec(c, conn,
		"CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id",
		"CREATE RESOURCE "+p+"u_io (READ DISK default)",
	)
	unrelatedResource := p + "u_io: CREATE RESOURCE " + p + "u_io (READ DISK default)"
	write := func(c *qt.C, schema string) string {
		c.Helper()
		file := filepath.Join(c.TempDir(), "schema.sql")
		c.Assert(os.WriteFile(file, []byte(strings.ReplaceAll(schema, "P_", p)), 0o600), qt.IsNil)
		return file
	}
	apply := func(c *qt.C, schema string) string {
		c.Helper()
		applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", write(c, schema), "--auto-approve")
		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s", applied.Stderr))
		return applied.Stdout + applied.Stderr
	}
	first := "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
		"CREATE RESOURCE P_io (READ DISK default, WRITE DISK default);\n" +
		"CREATE WORKLOAD P_root SETTINGS weight = 2;\n" +
		"CREATE WORKLOAD P_child IN P_root SETTINGS weight = 3, max_io_requests = 10 FOR P_io;\n" +
		"CREATE WORKLOAD P_grand IN P_child;\n"

	apply(c, first)

	c.Assert(catalogReadBack(c, url, workloadEntityReads(p)), qt.DeepEquals, [][]string{
		{p + "io: CREATE RESOURCE " + p + "io (READ DISK default, WRITE DISK default)", unrelatedResource},
		{
			p + "child: CREATE WORKLOAD " + p + "child IN " + p + "root SETTINGS weight = 3, max_io_requests = 10 FOR " + p + "io",
			p + "grand: CREATE WORKLOAD " + p + "grand IN " + p + "child",
			p + "root: CREATE WORKLOAD " + p + "root SETTINGS weight = 2",
		},
		{"kept"},
	})
	c.Assert(apply(c, first), qt.Contains, "Schema is synced, no changes to be made.")
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Matches, "(?s).*CREATE RESOURCE "+p+"io \\(READ DISK default, WRITE DISK default\\);\n.*"+
		"CREATE WORKLOAD "+p+"root SETTINGS weight = 2;\n.*CREATE WORKLOAD "+p+"child IN "+p+"root .*")

	rebuildExec(c, conn,
		"CREATE WORKLOAD "+p+"below_root IN "+p+"root",
		"CREATE WORKLOAD "+p+"below_child IN "+p+"child SETTINGS weight = 7",
	)
	second := "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
		"CREATE RESOURCE P_io (READ DISK default);\n" +
		"CREATE WORKLOAD P_root SETTINGS weight = 5;\n" +
		"CREATE WORKLOAD P_leaf IN P_root SETTINGS max_bytes_per_second = 2000000 FOR P_io;\n"
	unmanaged := []string{
		unmanagedEntityLine("WORKLOAD", p+"below_child"), unmanagedEntityLine("WORKLOAD", p+"below_root"),
		unmanagedEntityLine("WORKLOAD", p+"child"), unmanagedEntityLine("WORKLOAD", p+"grand"),
		unmanagedEntityLine("RESOURCE", p+"u_io"),
	}

	output := apply(c, second)

	c.Assert(catalogReadBack(c, url, workloadEntityReads(p)), qt.DeepEquals, [][]string{
		{p + "io: CREATE RESOURCE " + p + "io (READ DISK default)", unrelatedResource},
		{
			p + "below_child: CREATE WORKLOAD " + p + "below_child IN " + p + "child SETTINGS weight = 7",
			p + "below_root: CREATE WORKLOAD " + p + "below_root IN " + p + "root",
			p + "child: CREATE WORKLOAD " + p + "child IN " + p + "root SETTINGS weight = 3, max_io_requests = 10 FOR " + p + "io",
			p + "grand: CREATE WORKLOAD " + p + "grand IN " + p + "child",
			p + "leaf: CREATE WORKLOAD " + p + "leaf IN " + p + "root SETTINGS max_bytes_per_second = 2000000 FOR " + p + "io",
			p + "root: CREATE WORKLOAD " + p + "root SETTINGS weight = 5",
		},
		{"kept"},
	})
	c.Assert(output, qt.Not(qt.Contains), "DROP WORKLOAD "+p)
	for _, line := range unmanaged {
		c.Assert(output, qt.Contains, line+"\n")
	}

	settled := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", write(c, second), "--dry-run")

	c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", qt.Commentf("stderr:\n%s", settled.Stderr))
	diffed := runPtahIn(c, "schema", "diff", "--from", url, "--to", write(c, second))
	c.Assert(diffed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", diffed.Stdout, diffed.Stderr))
	migrations := c.TempDir()
	generated := runPtahIn(c, "migrations", "generate", "--db-url", url, "--migrations-dir", migrations, "--schema-file", write(c, second), "--name", "same")
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	c.Assert(generated.Stdout, qt.Contains, "Schema is synced with ")
	for _, line := range unmanaged {
		c.Assert(settled.Stderr, qt.Contains, line+"\n")
		c.Assert(diffed.Stderr, qt.Contains, line+"\n")
		c.Assert(generated.Stderr, qt.Contains, line+"\n")
	}
}

// TestClickHouseWorkloadDropMigrationsE2E runs DROP WORKLOAD written in
// versioned migrations against a hierarchy an administrator created. A leaf
// is dropped, with no warning, since the account reads the server's entities.
// A parent whose child no migration drops is refused by Ptah before the first
// statement of the run, naming the parent and the child, so the table the
// same migration creates first is not created and the server still holds both
// workloads. So is the same drop written ON CLUSTER with a string literal
// after a CREATE that puts a second child below the parent: the refusal names
// the child the run creates beside the held one, and the CREATE does not run.
// The same migration dropping the child before the parent runs. The workloads
// hang below one root, so the test runs on 24.11 to 25.x as on 26.x.
func TestClickHouseWorkloadDropMigrationsE2E(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	p := "pm" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	dropWorkloadEntitiesOnCleanup(c, conn, p,
		"DROP WORKLOAD IF EXISTS "+p+"x", "DROP WORKLOAD IF EXISTS "+p+"member", "DROP WORKLOAD IF EXISTS "+p+"team",
		"DROP WORKLOAD IF EXISTS "+p+"leaf", "DROP WORKLOAD IF EXISTS "+p+"root",
	)
	rebuildExec(c, conn,
		"CREATE WORKLOAD "+p+"root",
		"CREATE WORKLOAD "+p+"team IN "+p+"root",
		"CREATE WORKLOAD "+p+"member IN "+p+"team",
		"CREATE WORKLOAD "+p+"leaf IN "+p+"root",
	)
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o755), qt.IsNil)
	migration := func(c *qt.C, name, body string) {
		c.Helper()
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(strings.ReplaceAll(body, "P_", p)), 0o600), qt.IsNil)
	}
	reads := []string{
		"SELECT name FROM system.workloads WHERE startsWith(name, '" + p + "') ORDER BY name",
		"SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'marker'",
	}
	migration(c, "20240101000001_leaf.up.sql", "DROP WORKLOAD P_leaf;\n")

	leaf := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

	c.Assert(leaf.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", leaf.Stdout, leaf.Stderr))
	c.Assert(leaf.Stderr, qt.Not(qt.Contains), uncheckedDrops)
	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{p + "member", p + "root", p + "team"}, {}})

	migration(c, "20240101000002_team.up.sql", "CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id;\nDROP WORKLOAD P_team;\n")

	refused := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{p + "member", p + "root", p + "team"}, {}})
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, "20240101000002_team.up.sql drops workload "+p+"team while workloads remain below it "+
		"at that point of the run: "+p+"member (held by the server); ")

	migration(c, "20240101000002_team.up.sql", "CREATE WORKLOAD P_x IN P_team;\nDROP WORKLOAD P_team ON CLUSTER 'default';\n")

	clustered := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{p + "member", p + "root", p + "team"}, {}})
	c.Assert(clustered.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(clustered.Stderr, qt.Contains, "20240101000002_team.up.sql drops workload "+p+"team while workloads remain below it "+
		"at that point of the run: "+p+"member (held by the server), "+p+"x (created by the run); ")

	migration(c, "20240101000002_team.up.sql",
		"CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id;\nDROP WORKLOAD P_member;\nDROP WORKLOAD P_team;\n")

	together := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

	c.Assert(together.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", together.Stdout, together.Stderr))
	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{p + "root"}, {"marker"}})
}

// TestClickHouseWorkloadDropMigrationsE2E_ReadsEverySpellingTheServerReads
// runs a migration that creates a table and drops a workload that still has a
// child, the drop written in a spelling the server reads as that workload.
// Measured on 26.11.9, the server reads a name in typographic double quotes
// and a backticked name's \x escape as the name, runs the statements a
// PARALLEL WITH group joins, nests block comments and reads a form feed and a
// vertical tab as white space. The check reads each the same way and refuses
// the run before its first statement, so the table is not created and the
// workloads stay as they are; read any other way, the table is created and the
// server refuses the drop part of the way through the run, or the check
// refuses a statement it calls unreadable.
func TestClickHouseWorkloadDropMigrationsE2E_ReadsEverySpellingTheServerReads(t *testing.T) {
	for _, test := range []struct{ name, body string }{
		{"typographic double quotes", "CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id;\nDROP WORKLOAD \u201cP_team\u201d;\n"},
		{"a hexadecimal escape in a backticked name", "CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id;\nDROP WORKLOAD `P_\\x74eam`;\n"},
		{"a PARALLEL WITH group", "CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id PARALLEL WITH DROP WORKLOAD P_team;\n"},
		{"a nested block comment", "CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id;\nDROP WORKLOAD /* a /* b */ c */ P_team;\n"},
		{"a form feed and a vertical tab", "CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id;\nDROP\fWORKLOAD\vP_team;\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			conn := connectDevDialect(c, url)
			p := "ps" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
			dropWorkloadEntitiesOnCleanup(c, conn, p, "DROP WORKLOAD IF EXISTS "+p+"member", "DROP WORKLOAD IF EXISTS "+p+"team")
			rebuildExec(c, conn, "CREATE WORKLOAD "+p+"team", "CREATE WORKLOAD "+p+"member IN "+p+"team")
			dir := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(dir, 0o755), qt.IsNil)
			body := strings.ReplaceAll(test.body, "P_", p)
			c.Assert(os.WriteFile(filepath.Join(dir, "20240101000001_team.up.sql"), []byte(body), 0o600), qt.IsNil)

			refused := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

			c.Assert(catalogReadBack(c, url, []string{
				"SELECT name FROM system.workloads WHERE startsWith(name, '" + p + "') ORDER BY name",
				"SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'marker'",
			}), qt.DeepEquals, [][]string{{p + "member", p + "team"}, {}})
			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(refused.Stderr, qt.Contains, "20240101000001_team.up.sql drops workload "+p+"team while workloads remain below it "+
				"at that point of the run: "+p+"member (held by the server); ")
		})
	}
}

// TestClickHouseWorkloadDropMigrationsE2E_ChecksAGroupInEitherOrder runs a
// migration whose PARALLEL WITH group moves a child to another parent and
// drops its old parent. The server runs the group's statements in no order it
// states: measured on 26.11.9, it refused the same group in 15 of 30 runs with
// code 36, after the statements before it had run. The check reads the drop
// against the entities before the group as well as after its creations, and
// refuses the run before its first statement, so the table is not created and
// the workloads stay as they are.
func TestClickHouseWorkloadDropMigrationsE2E_ChecksAGroupInEitherOrder(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	p := "pg" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	dropWorkloadEntitiesOnCleanup(c, conn, p,
		"DROP WORKLOAD IF EXISTS "+p+"c", "DROP WORKLOAD IF EXISTS "+p+"p", "DROP WORKLOAD IF EXISTS "+p+"q", "DROP WORKLOAD IF EXISTS "+p+"all")
	rebuildExec(c, conn,
		"CREATE WORKLOAD "+p+"all",
		"CREATE WORKLOAD "+p+"p IN "+p+"all",
		"CREATE WORKLOAD "+p+"q IN "+p+"all",
		"CREATE WORKLOAD "+p+"c IN "+p+"p",
	)
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o755), qt.IsNil)
	body := "CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
		"CREATE OR REPLACE WORKLOAD " + p + "c IN " + p + "q PARALLEL WITH DROP WORKLOAD " + p + "p;\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "20240101000001_move.up.sql"), []byte(body), 0o600), qt.IsNil)

	refused := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

	c.Assert(catalogReadBack(c, url, []string{
		"SELECT name FROM system.workloads WHERE startsWith(name, '" + p + "') ORDER BY name",
		"SELECT name FROM system.workloads WHERE name = '" + p + "c' AND position(create_query, ' IN " + p + "p') > 0",
		"SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'marker'",
	}), qt.DeepEquals, [][]string{{p + "all", p + "c", p + "p", p + "q"}, {p + "c"}, {}})
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, "20240101000001_move.up.sql drops workload "+p+"p while workloads remain below it "+
		"at that point of the run: "+p+"c (held by the server); ")
}

// uncheckedDrops is the start of the warning a run that drops a workload
// entity prints when the account may not read the server's entities.
const uncheckedDrops = "Could not read the server's ClickHouse workload entities, so the drops of this run are not checked against them"

// TestClickHouseWorkloadDropMigrationsE2E_WarnsWithoutTheCatalogs drops a
// leaf as an account that may drop workloads and may not read
// system.resources or system.workloads, as a database-scoped account cannot
// on 26.11. The drop runs, and the run warns that its drops went unchecked
// against the server's entities.
func TestClickHouseWorkloadDropMigrationsE2E_WarnsWithoutTheCatalogs(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	p := "pw" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	dropWorkloadEntitiesOnCleanup(c, conn, p, "DROP WORKLOAD IF EXISTS "+p+"leaf", "DROP WORKLOAD IF EXISTS "+p+"root")
	user := p + "user"
	rebuildExec(c, conn,
		"CREATE WORKLOAD "+p+"root",
		"CREATE WORKLOAD "+p+"leaf IN "+p+"root",
		"CREATE USER "+user+" IDENTIFIED BY 'unchecked'",
		"GRANT ALL ON "+conn.Info().Schema+".* TO "+user,
		"GRANT CREATE WORKLOAD, DROP WORKLOAD ON *.* TO "+user,
	)
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.WithoutCancel(c.Context()), "DROP USER IF EXISTS "+user)
		c.Check(err, qt.IsNil)
	})
	parsed, err := neturl.Parse(url)
	c.Assert(err, qt.IsNil)
	parsed.User = neturl.UserPassword(user, "unchecked")
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "20240101000001_leaf.up.sql"), []byte("DROP WORKLOAD "+p+"leaf;\n"), 0o600), qt.IsNil)

	dropped := runPtahIn(c, "migrations", "up", "--db-url", parsed.String(), "--migrations-dir", dir)

	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(dropped.Stderr, qt.Contains, uncheckedDrops)
	c.Assert(dropped.Stderr, qt.Contains, "SELECT ON system.resources")
	c.Assert(catalogReadBack(c, url, []string{
		"SELECT name FROM system.workloads WHERE startsWith(name, '" + p + "') ORDER BY name",
	}), qt.DeepEquals, [][]string{{p + "root"}})
}

// TestClickHouseWorkloadMigrationsRoundTripE2E generates versioned
// migrations for a declared workload under a declared parent, runs them up and
// rolls them back. The down file drops the child before the parent, and the
// down file of a later migration that replaces both restores each definition
// the server held. An administrator then adds a workload below the declared
// parent: Ptah refuses the rollback that drops the parent before its first
// statement, naming both, so the table beside them stays. With the
// administrator's workload gone the rollback runs and leaves only the root the
// administrator created. The declared parent hangs below that root, so the
// test runs on 24.11 to 25.x, which hold one root, as on 26.x.
func TestClickHouseWorkloadMigrationsRoundTripE2E(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	p := "pg" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	dropWorkloadEntitiesOnCleanup(c, conn, p,
		"DROP WORKLOAD IF EXISTS "+p+"member", "DROP WORKLOAD IF EXISTS "+p+"leaf", "DROP WORKLOAD IF EXISTS "+p+"team",
		"DROP WORKLOAD IF EXISTS "+p+"root",
	)
	rebuildExec(c, conn, "CREATE WORKLOAD "+p+"root")
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o755), qt.IsNil)
	schema := func(c *qt.C, body string) string {
		c.Helper()
		file := filepath.Join(c.TempDir(), "schema.sql")
		c.Assert(os.WriteFile(file, []byte(strings.ReplaceAll(body, "P_", p)), 0o600), qt.IsNil)
		return file
	}
	generate := func(c *qt.C, file, name string) (version, down string) {
		c.Helper()
		generated := runPtahIn(c, "migrations", "generate", "--db-url", url, "--migrations-dir", dir, "--schema-file", file, "--name", name)
		c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
		files, err := filepath.Glob(filepath.Join(dir, "*_"+name+".down.sql"))
		c.Assert(err, qt.IsNil)
		c.Assert(files, qt.HasLen, 1)
		body, err := os.ReadFile(files[0])
		c.Assert(err, qt.IsNil)
		version, _, _ = strings.Cut(filepath.Base(files[0]), "_")
		return version, string(body)
	}
	run := func(c *qt.C, args ...string) {
		c.Helper()
		ran := runPtahIn(c, append(args, "--db-url", url, "--migrations-dir", dir)...)
		c.Assert(ran.ExitCode, qt.Equals, 0, qt.Commentf("%v\nstdout:\n%s\nstderr:\n%s", args, ran.Stdout, ran.Stderr))
	}
	reads := []string{
		"SELECT name || ': ' || create_query FROM system.workloads WHERE startsWith(name, '" + p + "') ORDER BY name",
		"SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 't'",
	}
	declared := [][]string{{
		p + "leaf: CREATE WORKLOAD " + p + "leaf IN " + p + "team SETTINGS weight = 3",
		p + "root: CREATE WORKLOAD " + p + "root",
		p + "team: CREATE WORKLOAD " + p + "team IN " + p + "root",
	}, {"t"}}

	first, down := generate(c, schema(c, "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;\n"+
		"CREATE WORKLOAD P_team IN P_root;\nCREATE WORKLOAD P_leaf IN P_team SETTINGS weight = 3;\n"), "declare")
	run(c, "migrations", "up")

	c.Assert(down, qt.Contains, "DROP WORKLOAD "+p+"leaf;\nDROP WORKLOAD "+p+"team;\n")
	c.Assert(down, qt.Not(qt.Contains), p+"root")
	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, declared)

	_, down = generate(c, schema(c, "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;\n"+
		"CREATE WORKLOAD P_team IN P_root SETTINGS weight = 2;\nCREATE WORKLOAD P_leaf IN P_team SETTINGS weight = 5;\n"), "replace")
	run(c, "migrations", "up")

	c.Assert(down, qt.Contains, "CREATE OR REPLACE WORKLOAD "+p+"team IN "+p+"root;\n"+
		"CREATE OR REPLACE WORKLOAD "+p+"leaf IN "+p+"team SETTINGS weight = 3;")
	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{
		p + "leaf: CREATE WORKLOAD " + p + "leaf IN " + p + "team SETTINGS weight = 5",
		p + "root: CREATE WORKLOAD " + p + "root",
		p + "team: CREATE WORKLOAD " + p + "team IN " + p + "root SETTINGS weight = 2",
	}, {"t"}})

	run(c, "migrations", "down", "--target", first, "--confirm")

	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, declared)

	rebuildExec(c, conn, "CREATE WORKLOAD "+p+"member IN "+p+"team")
	refused := runPtahIn(c, "migrations", "down", "--target", "0", "--confirm", "--db-url", url, "--migrations-dir", dir)

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, first+"_declare.down.sql drops workload "+p+"team while workloads remain below it "+
		"at that point of the run: "+p+"member (held by the server); ")
	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{
		p + "leaf: CREATE WORKLOAD " + p + "leaf IN " + p + "team SETTINGS weight = 3",
		p + "member: CREATE WORKLOAD " + p + "member IN " + p + "team",
		p + "root: CREATE WORKLOAD " + p + "root",
		p + "team: CREATE WORKLOAD " + p + "team IN " + p + "root",
	}, {"t"}})

	rebuildExec(c, conn, "DROP WORKLOAD "+p+"member")
	run(c, "migrations", "down", "--target", "0", "--confirm")

	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{p + "root: CREATE WORKLOAD " + p + "root"}, {}})
}

// TestClickHouseWorkloadEntitiesE2E_LeavesOutWhatTheServerCreates reads a
// server that holds a root workload with an empty name and a workload named
// default, both of which it created by itself. An inspection writes neither,
// and an apply of a schema that states no entity is synced and prints no
// UNMANAGED line for them: nobody declared them, and the server refuses to run
// the statement its catalog describes the root with.
func TestClickHouseWorkloadEntitiesE2E_LeavesOutWhatTheServerCreates(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouseDropLimit), "DROP DATABASE IF EXISTS %s"+dropTail, renameInPath)
	c.Assert(catalogReadBack(c, url, []string{"SELECT name FROM system.workloads WHERE source = 'implicit' ORDER BY name"}),
		qt.DeepEquals, [][]string{{"", "default"}})
	rebuildExec(c, connectDevDialect(c, url), "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id")
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte("CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;\n"), 0o600), qt.IsNil)

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, "kept")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "WORKLOAD")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s", applied.Stderr))
	c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
	c.Assert(applied.Stdout+applied.Stderr, qt.Not(qt.Contains), "UNMANAGED")
}

// TestApplyClickHouseWorkloadEntitiesE2E_RefusesAnUnsupportedForm declares a
// CPU resource, a form Ptah does not model: the run refuses it by name and
// the server gains no entity.
func TestApplyClickHouseWorkloadEntitiesE2E_RefusesAnUnsupportedForm(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	p := "px" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	dropWorkloadEntitiesOnCleanup(c, connectDevDialect(c, url), p, "DROP RESOURCE IF EXISTS "+p+"cpu")
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte("CREATE RESOURCE "+p+"cpu (MASTER THREAD);\n"), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(applied.Stderr, qt.Matches, "(?s).*a CPU resource \\(MASTER THREAD, WORKER THREAD\\) schedules threads, not disk I/O.*")
	c.Assert(catalogReadBack(c, url, workloadEntityReads(p)), qt.DeepEquals, [][]string{{}, {}, {}})
}

// TestApplyClickHouseWorkloadEntitiesE2E_RefusesOn2410 declares a workload on
// ClickHouse 24.10, which cannot hold one: the run refuses the workload by
// name and applies nothing, the table beside it included. The server cannot
// create the entity, so there is nothing to drop afterward.
func TestApplyClickHouseWorkloadEntitiesE2E_RefusesOn2410(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse2410), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	p := "pl" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	file := filepath.Join(c.TempDir(), "schema.sql")
	schema := "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;\nCREATE WORKLOAD " + p + "root SETTINGS weight = 2;\n"
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(applied.Stderr, qt.Matches, "(?s).*ClickHouse WORKLOAD \""+p+"root\" cannot be declared on this server: "+
		"workload entities need ClickHouse 24\\.11 or later, and the capabilities this run plans with lack workload_entities.*")
	// The run plans against the server itself, so it names no flag.
	c.Assert(applied.Stderr, qt.Not(qt.Contains), "--server-version")
	c.Assert(catalogReadBack(c, url, []string{
		"SELECT name FROM system.tables WHERE database = 'system' AND name = 'workloads'",
		"SELECT name FROM system.tables WHERE database = currentDatabase() AND name != 'ptah_schema_apply_log'",
	}), qt.DeepEquals, [][]string{{}, {}})
}

// TestClickHouseWorkloadEntitiesE2E_InspectsAndRehearsesOn2410 reads a
// ClickHouse 24.10 server, which has no workload entities, through the two
// commands that write a read back as statements: schema inspect writes the
// table and no entity, and an apply rehearsed on a dev database of the same
// server replays the target there and creates the declared table. The read
// records that the server holds no entity, so neither command refuses it.
func TestClickHouseWorkloadEntitiesE2E_InspectsAndRehearsesOn2410(t *testing.T) {
	c := qt.New(t)
	admin := dbtarget.URL(c, dbtarget.ClickHouse2410)
	url := createdDevDialectDatabase(c, admin, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	dev := createdDevDialectDatabase(c, admin, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	rebuildExec(c, connectDevDialect(c, url), "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id")
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte("CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;\n"+
		"CREATE TABLE added (id UInt64) ENGINE = MergeTree ORDER BY id;\n"), 0o600), qt.IsNil)

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--dev-url", dev, "--auto-approve")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Matches, "(?s).*CREATE TABLE `?kept`? .*")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "WORKLOAD")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s", applied.Stderr))
	c.Assert(catalogReadBack(c, url, []string{
		"SELECT name FROM system.tables WHERE database = currentDatabase() AND name != 'ptah_schema_apply_log' ORDER BY name",
	}), qt.DeepEquals, [][]string{{"added", "kept"}})
}

// workloadDiffFiles writes the two files the schema diff rows compare into a
// new directory and returns it: from.sql holds a table, and to.sql holds the
// table and a workload. Neither file claims to describe the server's workload
// entities, so where the target can hold them the workload is undecided.
func workloadDiffFiles(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	table := "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "from.sql"), []byte(table), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "to.sql"), []byte(table+"CREATE WORKLOAD rv_all;\n"), 0o600), qt.IsNil)
	return dir
}

// TestClickHouseWorkloadEntitiesE2E_SchemaDiffOfTwoFilesPlansForTheDevServer
// diffs two files with a ClickHouse 26.11 dev database on both binaries. Two
// files hold no connection to the target, so the run plans for the server the
// dev database answers with, which can hold workload entities: nothing is
// refused, and the workload is reported as not compared.
func TestClickHouseWorkloadEntitiesE2E_SchemaDiffOfTwoFilesPlansForTheDevServer(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	dir := workloadDiffFiles(c)

	native := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "schema", "diff", "--from", "from.sql", "--to", "to.sql", "--dev-url", dev)
	compat := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"schema", "diff", "--from", "file://from.sql", "--to", "file://to.sql", "--dev-url", dev)

	for _, run := range []clirun.Result{native, compat} {
		c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
		c.Assert(run.Stderr, qt.Contains, "workload-entity rv_all could not be compared between --from and --to")
		c.Assert(run.Stderr, qt.Not(qt.Contains), "cannot be declared on this server")
	}
}

// TestClickHouseWorkloadEntitiesE2E_SchemaDiffOfTwoFilesRefusesOn2410 diffs
// the same files with a ClickHouse 24.10 dev database, which cannot hold a
// workload. Both binaries refuse it by name. The native one names
// --server-version as the way to plan for another server, and the
// compatibility one, which has no such flag, names none. A version on 24.11
// or later lifts the refusal.
func TestClickHouseWorkloadEntitiesE2E_SchemaDiffOfTwoFilesRefusesOn2410(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse2410), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	dir := workloadDiffFiles(c)
	refusal := "(?s).*ClickHouse WORKLOAD \"rv_all\" cannot be declared on this server: workload entities need ClickHouse 24\\.11 or later, " +
		"and the capabilities this run plans with lack workload_entities"

	native := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "schema", "diff", "--from", "from.sql", "--to", "to.sql", "--dev-url", dev)
	compat := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"schema", "diff", "--from", "file://from.sql", "--to", "file://to.sql", "--dev-url", dev)
	pinned := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"schema", "diff", "--from", "from.sql", "--to", "to.sql", "--dev-url", dev, "--server-version", "26.11.9")

	c.Assert(native.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(native.Stderr, qt.Matches, refusal+"; the run plans for the server the dev database answered with, "+
		"and --server-version names the version of another server to plan for.*")
	c.Assert(compat.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(compat.Stderr, qt.Matches, refusal+".*")
	c.Assert(compat.Stderr, qt.Not(qt.Contains), "--server-version")
	c.Assert(pinned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", pinned.Stdout, pinned.Stderr))
	c.Assert(pinned.Stderr, qt.Contains, "workload-entity rv_all could not be compared between --from and --to")
}

// TestClickHouseWorkloadEntitiesE2E_SchemaPlanTestLoadsASnapshotWithTheWorkloadRecord
// runs a plan case whose snapshot carries the `workload_entity` record that
// `schema inspect` writes for an account that cannot read workload entities.
// The snapshot is read with the runtime's coverage vocabulary, as `schema
// apply` reads it, so the case establishes the snapshot on the dev database
// rather than refusing the header as an unknown kind.
func TestClickHouseWorkloadEntitiesE2E_SchemaPlanTestLoadsASnapshotWithTheWorkloadRecord(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	dir := c.TempDir()
	directive := coverage.Set{}.With(coverage.Refused(chschema.WorkloadEntityNotDescribed)).Directives()[0]
	snapshot := "-- " + directive + "\nCREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"), []byte(snapshot), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "plan.test.hcl"), []byte(`test "plan" "restricted snapshot" {
  schema {
    url = "file://schema.sql"
  }
  exec {
    sql    = "SELECT count() FROM kept"
    output = "0"
  }
}
`), 0o600), qt.IsNil)

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "plan", "test", "--dev-url", dev, ".")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout+run.Stderr, qt.Not(qt.Contains), "unknown coverage kind")
}

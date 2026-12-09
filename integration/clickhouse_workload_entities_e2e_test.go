//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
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
// is dropped. A parent whose child no migration drops is refused by Ptah
// before the first statement of the run, naming the parent and the child, so
// the table the same migration creates first is not created and the server
// still holds both workloads. The same migration dropping the child before
// the parent runs. The workloads hang below one root, so the test runs on
// 24.11 to 25.x as on 26.x.
func TestClickHouseWorkloadDropMigrationsE2E(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	p := "pm" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	dropWorkloadEntitiesOnCleanup(c, conn, p,
		"DROP WORKLOAD IF EXISTS "+p+"member", "DROP WORKLOAD IF EXISTS "+p+"team", "DROP WORKLOAD IF EXISTS "+p+"leaf",
		"DROP WORKLOAD IF EXISTS "+p+"root",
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
	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{p + "member", p + "root", p + "team"}, {}})

	migration(c, "20240101000002_team.up.sql", "CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id;\nDROP WORKLOAD P_team;\n")

	refused := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{p + "member", p + "root", p + "team"}, {}})
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, "20240101000002_team.up.sql drops workload "+p+"team, and the server holds workloads "+
		"below it that the run does not drop before it: "+p+"member; ")

	migration(c, "20240101000002_team.up.sql",
		"CREATE TABLE marker (id UInt64) ENGINE = MergeTree ORDER BY id;\nDROP WORKLOAD P_member;\nDROP WORKLOAD P_team;\n")

	together := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

	c.Assert(together.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", together.Stdout, together.Stderr))
	c.Assert(catalogReadBack(c, url, reads), qt.DeepEquals, [][]string{{p + "root"}, {"marker"}})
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
		"ClickHouse 24\\.10[^ ]* has no workload entities; they arrive in 24\\.11.*")
	c.Assert(catalogReadBack(c, url, []string{
		"SELECT name FROM system.tables WHERE database = 'system' AND name = 'workloads'",
		"SELECT name FROM system.tables WHERE database = currentDatabase() AND name != 'ptah_schema_apply_log'",
	}), qt.DeepEquals, [][]string{{}, {}})
}

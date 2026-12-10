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

// TestApplyClickHouseWorkloadEntitiesE2E declares a disk resource and a
// workload hierarchy, applies it, changes a setting and takes a child out of
// the hierarchy, and reads the server back after each run. An inspection writes
// the applied entities, the parent before the child. The entities a declaration
// does not claim, a resource and a hierarchy of their own, stay as they were,
// and so does a table the run leaves alone. Entities belong to the server, so
// every name carries a suffix of its own and the test drops exactly what it
// created.
func TestApplyClickHouseWorkloadEntitiesE2E(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	p := "pw" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	dropWorkloadEntitiesOnCleanup(c, conn, p,
		"DROP WORKLOAD IF EXISTS "+p+"leaf", "DROP WORKLOAD IF EXISTS "+p+"grand", "DROP WORKLOAD IF EXISTS "+p+"child",
		"DROP WORKLOAD IF EXISTS "+p+"root", "DROP RESOURCE IF EXISTS "+p+"io",
		"DROP WORKLOAD IF EXISTS "+p+"u_child", "DROP WORKLOAD IF EXISTS "+p+"u_root",
		"DROP RESOURCE IF EXISTS "+p+"u_io",
	)
	rebuildExec(c, conn,
		"CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id",
		"CREATE RESOURCE "+p+"u_io (READ DISK default)",
		"CREATE WORKLOAD "+p+"u_root",
		"CREATE WORKLOAD "+p+"u_child IN "+p+"u_root SETTINGS weight = 7",
	)
	unrelatedResources := []string{p + "u_io: CREATE RESOURCE " + p + "u_io (READ DISK default)"}
	unrelatedWorkloads := []string{
		p + "u_child: CREATE WORKLOAD " + p + "u_child IN " + p + "u_root SETTINGS weight = 7",
		p + "u_root: CREATE WORKLOAD " + p + "u_root",
	}
	apply := func(c *qt.C, schema string) string {
		c.Helper()
		file := filepath.Join(c.TempDir(), "schema.sql")
		c.Assert(os.WriteFile(file, []byte(strings.ReplaceAll(schema, "P_", p)), 0o600), qt.IsNil)
		applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")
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
		append([]string{p + "io: CREATE RESOURCE " + p + "io (READ DISK default, WRITE DISK default)"}, unrelatedResources...),
		append([]string{
			p + "child: CREATE WORKLOAD " + p + "child IN " + p + "root SETTINGS weight = 3, max_io_requests = 10 FOR " + p + "io",
			p + "grand: CREATE WORKLOAD " + p + "grand IN " + p + "child",
			p + "root: CREATE WORKLOAD " + p + "root SETTINGS weight = 2",
		}, unrelatedWorkloads...),
		{"kept"},
	})
	c.Assert(apply(c, first), qt.Contains, "Schema is synced, no changes to be made.")
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Matches, "(?s).*CREATE RESOURCE "+p+"io \\(READ DISK default, WRITE DISK default\\);\n.*"+
		"CREATE WORKLOAD "+p+"root SETTINGS weight = 2;\n.*CREATE WORKLOAD "+p+"child IN "+p+"root .*")

	second := "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
		"CREATE RESOURCE P_io (READ DISK default);\n" +
		"CREATE WORKLOAD P_root SETTINGS weight = 5;\n" +
		"CREATE WORKLOAD P_leaf IN P_root SETTINGS max_bytes_per_second = '2Mi' FOR P_io;\n"

	output := apply(c, second)

	c.Assert(output, qt.Matches, "(?s).*DROP WORKLOAD "+p+"grand;\nDROP WORKLOAD "+p+"child;\n.*")
	c.Assert(catalogReadBack(c, url, workloadEntityReads(p)), qt.DeepEquals, [][]string{
		append([]string{p + "io: CREATE RESOURCE " + p + "io (READ DISK default)"}, unrelatedResources...),
		append([]string{
			p + "leaf: CREATE WORKLOAD " + p + "leaf IN " + p + "root SETTINGS max_bytes_per_second = '2Mi' FOR " + p + "io",
			p + "root: CREATE WORKLOAD " + p + "root SETTINGS weight = 5",
		}, unrelatedWorkloads...),
		{"kept"},
	})
	c.Assert(apply(c, second), qt.Contains, "Schema is synced, no changes to be made.")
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

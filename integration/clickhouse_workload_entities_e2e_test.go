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
	c.Cleanup(func() {
		for _, statement := range []string{
			"DROP WORKLOAD IF EXISTS " + p + "leaf", "DROP WORKLOAD IF EXISTS " + p + "grand", "DROP WORKLOAD IF EXISTS " + p + "child",
			"DROP WORKLOAD IF EXISTS " + p + "root", "DROP RESOURCE IF EXISTS " + p + "io",
			"DROP WORKLOAD IF EXISTS " + p + "u_child", "DROP WORKLOAD IF EXISTS " + p + "u_root",
			"DROP RESOURCE IF EXISTS " + p + "u_io",
		} {
			// The test's context is canceled before cleanups run.
			_, _ = conn.ExecContext(context.Background(), statement)
		}
	})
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
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte("CREATE RESOURCE "+p+"cpu (MASTER THREAD);\n"), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(applied.Stderr, qt.Matches, "(?s).*a CPU resource \\(MASTER THREAD, WORKER THREAD\\) schedules threads, not disk I/O.*")
	c.Assert(catalogReadBack(c, url, workloadEntityReads(p)), qt.DeepEquals, [][]string{{}, {}, {}})
}

// TestApplyClickHouseWorkloadEntitiesE2E_LeavesA2410ServerAlone declares a
// workload on ClickHouse 24.10, which has no workload entities: the run warns,
// applies the table it can, and creates no entity.
func TestApplyClickHouseWorkloadEntitiesE2E_LeavesA2410ServerAlone(t *testing.T) {
	c := qt.New(t)
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse2410), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	p := "pl" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	file := filepath.Join(c.TempDir(), "schema.sql")
	schema := "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id;\nCREATE WORKLOAD " + p + "root SETTINGS weight = 2;\n"
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s", applied.Stderr))
	c.Assert(applied.Stderr, qt.Matches, "(?s).*ClickHouse 24\\.10[^ ]* has no workload entities; they arrive in 24\\.11.*")
	c.Assert(catalogReadBack(c, url, []string{
		"SELECT name FROM system.tables WHERE database = 'system' AND name = 'workloads'",
		"SELECT name FROM system.tables WHERE database = currentDatabase() AND name != 'ptah_schema_apply_log'",
	}), qt.DeepEquals, [][]string{{}, {"kept"}})
}

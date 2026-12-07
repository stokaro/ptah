//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// withoutColumnStorage is an HCL document with every column's codec and ttl
// attribute left out.
func withoutColumnStorage(document string) string {
	lines := strings.SplitAfter(document, "\n")
	kept := lines[:0]
	for _, line := range lines {
		attribute := strings.TrimSpace(line)
		if !strings.HasPrefix(attribute, "codec = ") && !strings.HasPrefix(attribute, "ttl = ") {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "")
}

// columnStorage reads what the server holds of column body of table t: its
// compression_codec in system.columns, and the table's CREATE statement.
func columnStorage(c *qt.C, conn *dbschema.DatabaseConnection) (codec, create string) {
	c.Helper()
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 'body'",
	).Scan(&codec), qt.IsNil)
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 't'",
	).Scan(&create), qt.IsNil)
	return codec, create
}

// TestClickHouseHCLColumnStorageE2E exports a table whose column has a CODEC
// and a column TTL as HCL, which writes both as the column's codec and ttl. A
// drift check from the export finds nothing, and the same check from the
// export with both attributes left out reports the column's storage, so the
// check reads them. The table is dropped and applied again from the export,
// and the server then holds the codec and the TTL. An apply of the export
// without the attributes removes both, since an HCL column without a clause
// declares that it has none.
func TestClickHouseHCLColumnStorageE2E(t *testing.T) {
	for _, server := range clickHouseServers(qt.New(t)) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			url, conn := outlivedDatabase(c, server.url)
			rebuildExec(c, conn, "CREATE TABLE t (id UInt64, ts DateTime, body String CODEC(ZSTD(3)) TTL ts + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY id")
			dir := c.TempDir()

			exported := outlivedRun(c, dir, "schema", "inspect", "--format", "hcl", "--db-url", url)

			c.Assert(exported.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", exported.Stdout, exported.Stderr))
			c.Assert(exported.Stdout, qt.Contains, "    codec = sql(\"ZSTD(3)\")\n    ttl = sql(\"ts + toIntervalDay(1)\")\n")
			c.Assert(exported.Stderr, qt.Not(qt.Contains), "not represented in HCL")
			c.Assert(os.WriteFile(filepath.Join(dir, "schema.hcl"), []byte(exported.Stdout), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "bare.hcl"), []byte(withoutColumnStorage(exported.Stdout)), 0o600), qt.IsNil)

			drift := outlivedRun(c, dir, "schema", "drift", "--schema-file", "schema.hcl", "--db-url", url)
			c.Assert(drift.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", drift.Stdout, drift.Stderr))
			control := outlivedRun(c, dir, "schema", "drift", "--schema-file", "bare.hcl", "--db-url", url)
			c.Assert(control.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", control.Stdout, control.Stderr))
			c.Assert(control.Stdout, qt.Contains, "- feature_changes:ptah.run/clickhouse/column-change: 1 (warning)")

			rebuildExec(c, conn, "DROP TABLE t SYNC")
			applied := outlivedRun(c, dir, "schema", "apply", "--schema-file", "schema.hcl", "--db-url", url, "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			codec, create := columnStorage(c, conn)
			c.Assert(codec, qt.Equals, "CODEC(ZSTD(3))")
			c.Assert(create, qt.Contains, "`body` String CODEC(ZSTD(3)) TTL ts + toIntervalDay(1)")
			again := outlivedRun(c, dir, "schema", "drift", "--schema-file", "schema.hcl", "--db-url", url)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))

			removed := outlivedRun(c, dir, "schema", "apply", "--schema-file", "bare.hcl", "--db-url", url, "--auto-approve")
			c.Assert(removed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", removed.Stdout, removed.Stderr))
			codec, create = columnStorage(c, conn)
			c.Assert(codec, qt.Equals, "")
			c.Assert(create, qt.Contains, "`body` String)")
		})
	}
}

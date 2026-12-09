package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/clickhousereplay"
	"ptah.run/internal/devclean/replay"
)

// metadataConfiner is the ClickHouse guard as the run asks it to confine the
// migrator's own tables.
func metadataConfiner(c *qt.C) replay.MetadataTableConfiner {
	c.Helper()
	services := clickhousereplay.Services()
	c.Assert(services, qt.HasLen, 1)
	confiner, ok := services[0].Guard.(replay.MetadataTableConfiner)
	c.Assert(ok, qt.IsTrue)
	return confiner
}

// A Replicated MergeTree engine whose first two arguments are string literals
// loses them, and every other argument stays where it was.
func TestConfineMetadataTable_HappyPathRemovesReplicaPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      string
	}{
		{
			name: "documented fixed path",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) " +
				"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/schema_migrations', '{replica}') ORDER BY version",
			want: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = ReplicatedMergeTree() ORDER BY version",
		},
		{
			name: "version column after the replica name",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations_log (id UInt64, applied_at DateTime) " +
				"ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/log', '{replica}', applied_at) ORDER BY id",
			want: "CREATE TABLE IF NOT EXISTS schema_migrations_log (id UInt64, applied_at DateTime) " +
				"ENGINE = ReplicatedReplacingMergeTree(applied_at) ORDER BY id",
		},
		{
			name: "sign and version columns",
			statement: "CREATE TABLE IF NOT EXISTS t (id UInt64, sign Int8, v UInt64) " +
				"ENGINE = ReplicatedVersionedCollapsingMergeTree('/tables/t', 'r1', sign, v) ORDER BY id",
			want: "CREATE TABLE IF NOT EXISTS t (id UInt64, sign Int8, v UInt64) " +
				"ENGINE = ReplicatedVersionedCollapsingMergeTree(sign, v) ORDER BY id",
		},
		{
			name: "path keyed on the table UUID",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) " +
				"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY version",
			want: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = ReplicatedMergeTree() ORDER BY version",
		},
		{
			name: "escaped quote in the path and lower-case engine name",
			statement: `CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ` +
				`ENGINE = replicatedmergetree('/tables/it\'s', 'r1') ORDER BY version`,
			want: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = replicatedmergetree() ORDER BY version",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := metadataConfiner(c).ConfineMetadataTable(test.statement)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// Any other engine, and a Replicated engine whose first two arguments are not
// both string literals, is left as written for the guard to decide.
func TestConfineMetadataTable_HappyPathLeavesStatement(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{
			name:      "bare engine",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = ReplicatedMergeTree ORDER BY version",
		},
		{
			name:      "empty argument list",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = ReplicatedMergeTree() ORDER BY version",
		},
		{
			name:      "version column only",
			statement: "CREATE TABLE IF NOT EXISTS t (id UInt64, v UInt64) ENGINE = ReplicatedReplacingMergeTree(v) ORDER BY id",
		},
		{
			name: "path computed by an expression",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) " +
				"ENGINE = ReplicatedMergeTree(concat('/clickhouse/tables/', 'x'), '{replica}') ORDER BY version",
		},
		{
			name: "replica name computed by an expression",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) " +
				"ENGINE = ReplicatedMergeTree('/clickhouse/tables/x', getMacro('replica')) ORDER BY version",
		},
		{
			name:      "path without a replica name",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/x') ORDER BY version",
		},
		{
			name:      "engine without replication",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = MergeTree ORDER BY version",
		},
		{
			name:      "distributed engine",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = Distributed(cluster, production, schema_migrations)",
		},
		{
			name:      "statement that creates no table",
			statement: "ALTER TABLE schema_migrations ADD COLUMN source String",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(metadataConfiner(c).ConfineMetadataTable(test.statement), qt.Equals, test.statement)
		})
	}
}

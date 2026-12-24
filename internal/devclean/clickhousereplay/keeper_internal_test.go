package clickhousereplay

// White-box testing required: the placement a session reads is a value only a
// live ClickHouse server supplies through the exported guard, and these tests
// vary it row by row to pin the confinement decision for each database engine
// and replica path setting. The live behavior is driven under integration/.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

var (
	atomicPlacement = keeperPlacement{
		read: true, databaseEngine: "Atomic", replicaPath: "/clickhouse/tables/{uuid}/{shard}",
	}
	replicatedPlacement = keeperPlacement{
		read: true, databaseEngine: "Replicated", replicaPath: "/clickhouse/tables/{uuid}/{shard}",
	}
)

func TestValidateReplicatedTable_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		placement keeperPlacement
	}{
		{
			name:      "bare engine on an Atomic database",
			statement: "CREATE TABLE ptah_dev.events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			placement: atomicPlacement,
		},
		{
			name:      "empty argument list on an Atomic database",
			statement: "CREATE TABLE ptah_dev.events (id UInt64) ENGINE = ReplicatedMergeTree() ORDER BY id",
			placement: atomicPlacement,
		},
		{
			name:      "bare summing engine on a Replicated database",
			statement: "CREATE TABLE events_daily (day Date, n UInt64) ENGINE = ReplicatedSummingMergeTree ORDER BY day",
			placement: replicatedPlacement,
		},
		{
			name: "literal replica path keyed on the table UUID",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') " +
				"ORDER BY id",
			placement: atomicPlacement,
		},
		{
			name:      "version column as the first argument",
			statement: "CREATE TABLE events (id UInt64, version UInt64) ENGINE = ReplicatedReplacingMergeTree(version) ORDER BY id",
			placement: atomicPlacement,
		},
		{
			name:      "sign column on a Replicated database",
			statement: "CREATE TABLE events (id UInt64, sign Int8) ENGINE = ReplicatedCollapsingMergeTree(sign) ORDER BY id",
			placement: replicatedPlacement,
		},
		{
			name:      "replacing table with a bare engine",
			statement: "CREATE OR REPLACE TABLE events (id UInt64) ENGINE = ReplicatedReplacingMergeTree ORDER BY id",
			placement: atomicPlacement,
		},
		{
			name:      "materialized view with a bare engine on an Atomic database",
			statement: "CREATE MATERIALIZED VIEW events_mv ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM events",
			placement: atomicPlacement,
		},
		{
			name: "materialized view keyed on its inner table's UUID on a Replicated database",
			statement: "CREATE MATERIALIZED VIEW events_mv (id UInt64, uuid UUID) " +
				"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY uuid " +
				"AS SELECT id, generateUUIDv4() AS uuid FROM events",
			placement: replicatedPlacement,
		},
		{
			name:      "materialized view writing to a table it does not own",
			statement: "CREATE MATERIALIZED VIEW events_mv TO events_daily AS SELECT toDate(now()) AS day, count() AS n FROM events",
			placement: atomicPlacement,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := validateClickHouseReplayStatement(
				clickHouseReplayTokens(test.statement), replay.Scope{Database: "ptah_dev"}, test.placement,
			)
			c.Assert(err, qt.IsNil)
		})
	}
}

// A run that trusts its SQL lifts the refusal of a replica path, as it lifts
// every refusal whose only reason is confinement.
func TestValidateReplicatedTable_HappyPathTrustedSQL(t *testing.T) {
	c := qt.New(t)
	err := validateClickHouseReplayStatement(
		clickHouseReplayTokens("CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree('/tables/events', '{replica}') ORDER BY id"),
		replay.Scope{Database: "ptah_dev", TrustedSQL: true},
		keeperPlacement{},
	)
	c.Assert(err, qt.IsNil)
}

func TestValidateReplicatedTable_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		placement keeperPlacement
		wantErr   string
	}{
		{
			name:      "replica path without the UUID macro",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/events', '{replica}') ORDER BY id",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/events" does not contain \{uuid\}.*`,
		},
		{
			name: "a view after a dependency named select",
			statement: "CREATE MATERIALIZED VIEW events_mv REFRESH EVERY 1 HOUR DEPENDS ON select, to APPEND (id UInt64) " +
				"ENGINE = ReplicatedMergeTree('/clickhouse/tables/events', '{replica}') ORDER BY id AS SELECT id FROM events",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/events" does not contain \{uuid\}.*`,
		},
		{
			name: "a table UUID after a dependency named select",
			statement: "CREATE MATERIALIZED VIEW events_mv REFRESH EVERY 1 HOUR DEPENDS ON db.select APPEND TO INNER UUID '1f6e0b39-8d36-4f5c-9a42-2b0a8f0c1d11' " +
				"(id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM events",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the statement names the UUID of the table.*`,
		},
		{
			name: "replica path computed by an expression",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree(concat('/clickhouse/tables/', '{uuid}'), '{replica}') " +
				"ORDER BY id",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its first argument is not one string literal.*`,
		},
		{
			name:      "version column under a default path without the UUID macro",
			statement: "CREATE TABLE events (id UInt64, version UInt64) ENGINE = ReplicatedReplacingMergeTree(version) ORDER BY id",
			placement: keeperPlacement{read: true, databaseEngine: "Atomic", replicaPath: "/clickhouse/tables/{database}/{table}"},
			wantErr:   `clickhouse migration replay rejects REPLICATEDREPLACINGMERGETREE table engine because the server's default_replica_path .*`,
		},
		{
			name: "first argument an expression over a column",
			statement: "CREATE TABLE events (id UInt64, version UInt64) ENGINE = ReplicatedReplacingMergeTree(version + 1) " +
				"ORDER BY id",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDREPLACINGMERGETREE table engine because its first argument is not one string literal.*`,
		},
		{
			name: "materialized view that names its inner table's UUID",
			statement: "CREATE MATERIALIZED VIEW events_mv TO INNER UUID '1f6e0b39-8d36-4f5c-9a42-2b0a8f0c1d11' " +
				"ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM events",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the statement names the UUID of the table.*`,
		},
		{
			name: "materialized view that names both UUIDs",
			statement: "CREATE MATERIALIZED VIEW events_mv UUID '1f6e0b39-8d36-4f5c-9a42-2b0a8f0c1d10' " +
				"TO INNER UUID '1f6e0b39-8d36-4f5c-9a42-2b0a8f0c1d11' (id UInt64) " +
				"ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM events",
			placement: replicatedPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the statement names the UUID of the table.*`,
		},
		{
			name: "materialized view at a fixed replica path",
			statement: "CREATE MATERIALIZED VIEW events_mv ENGINE = ReplicatedMergeTree('/clickhouse/tables/01/prod_events', 'r2') " +
				"ORDER BY id AS SELECT id FROM events",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/01/prod_events" does not contain \{uuid\}.*`,
		},
		{
			name:      "materialized view under a default path without the UUID macro",
			statement: "CREATE MATERIALIZED VIEW events_mv ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM events",
			placement: keeperPlacement{read: true, databaseEngine: "Atomic", replicaPath: "/clickhouse/tables/{database}/{table}"},
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the server's default_replica_path .*`,
		},
		{
			name:      "materialized view in a database that assigns no UUID",
			statement: "CREATE MATERIALIZED VIEW events_mv ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM events",
			placement: keeperPlacement{read: true, databaseEngine: "Ordinary", replicaPath: "/clickhouse/tables/{uuid}/{shard}"},
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because a database of engine Ordinary gives the table no fresh UUID.*`,
		},
		{
			name: "window view engine without arguments after a local inner engine",
			statement: "CREATE WINDOW VIEW wv INNER ENGINE = AggregatingMergeTree ORDER BY w_id " +
				"ENGINE = ReplicatedMergeTree ORDER BY w AS SELECT count() AS n, tumbleStart(w_id) AS w " +
				"FROM events GROUP BY tumble(ts, INTERVAL '1' SECOND) AS w_id",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because a window view's table .*`,
		},
		{
			name:      "statement names its own UUID",
			statement: "CREATE TABLE events UUID '1f6e0b39-8d36-4f5c-9a42-2b0a8f0c1d11' (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the statement names the UUID of the table.*`,
		},
		{
			name:      "placement not read",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			placement: keeperPlacement{},
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because Ptah has not read the engine of the dev database .*`,
		},
		{
			name:      "placement read failed",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			placement: keeperPlacement{unread: "Ptah could not read the server's default_replica_path: denied"},
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because Ptah could not read the server's default_replica_path: denied.*`,
		},
		{
			name:      "default replica path without the UUID macro",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			placement: keeperPlacement{read: true, databaseEngine: "Atomic", replicaPath: "/clickhouse/tables/{database}/{table}"},
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the server's default_replica_path "/clickhouse/tables/\{database\}/\{table\}" does not contain \{uuid\}.*`,
		},
		{
			name:      "database engine that assigns no fresh UUID",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			placement: keeperPlacement{read: true, databaseEngine: "Ordinary", replicaPath: "/clickhouse/tables/{uuid}/{shard}"},
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because a database of engine Ordinary gives the table no fresh UUID.*`,
		},
		{
			name: "replica path behind a nested comment that ends in a line comment",
			statement: "CREATE TABLE events (w DateTime, n UInt64) ENGINE = ReplicatedMergeTree /* /* */ -- */ " +
				"('/clickhouse/tables/01/prod_events', 'r2') ORDER BY w",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/01/prod_events" does not contain \{uuid\}.*`,
		},
		{
			name: "replica path behind a nested comment that hides a sorting key",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree /* /* */ ORDER BY id */ " +
				"('/clickhouse/tables/01/prod_events', 'r2') ORDER BY id",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/01/prod_events" does not contain \{uuid\}.*`,
		},
		{
			name: "replica path behind a carriage return in a dash comment",
			statement: "CREATE TABLE ptah_dev.t (id UInt64) ENGINE = ReplicatedMergeTree -- x\r/*\n" +
				"('/clickhouse/tables/01/prod_events', 'r2') ORDER BY id -- */ ORDER BY id",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/01/prod_events" does not contain \{uuid\}.*`,
		},
		{
			name: "replica path behind a carriage return in a double slash comment",
			statement: "CREATE TABLE ptah_dev.t (id UInt64) ENGINE = ReplicatedMergeTree // x\r/*\n" +
				"('/clickhouse/tables/01/prod_events', 'r2') ORDER BY id // */ ORDER BY id",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/01/prod_events" does not contain \{uuid\}.*`,
		},
		{
			name:      "replacing table with a path of its own",
			statement: "REPLACE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/events', '{replica}') ORDER BY id",
			placement: atomicPlacement,
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := validateClickHouseReplayStatement(
				clickHouseReplayTokens(test.statement), replay.Scope{Database: "ptah_dev"}, test.placement,
			)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// keeperlessPlacement is an Atomic database on a server with no Keeper
// connection.
var keeperlessPlacement = keeperPlacement{
	read: true, databaseEngine: "Atomic", replicaPath: "/clickhouse/tables/{uuid}/{shard}", noKeeper: true,
}

// A server with no Keeper creates no table of a Replicated engine, and the
// guard says so, naming the engine, on a run that trusts its SQL too: the
// refusal is about what the server can do, not about where data lands. A
// window view's second engine clause is read as well; the trusted run is
// what reaches it, since an untrusted one refuses a view's replicated inner
// table first.
func TestValidateReplicatedTable_FailurePathWithoutKeeper(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
		wantErr   string
	}{
		{
			name:      "bare engine",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the server of the shadow or dev database has no Keeper connection, and a table of a Replicated engine needs one; give the replay a database on a server with Keeper, or a --migrations-engine without Replicated when the engine is the revision table's`,
		},
		{
			name:      "revision table engine on a run that trusts its SQL",
			statement: "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = ReplicatedReplacingMergeTree(version) ORDER BY version",
			trusted:   true,
			wantErr:   `clickhouse migration replay rejects REPLICATEDREPLACINGMERGETREE table engine because the server of the shadow or dev database has no Keeper connection.*`,
		},
		{
			name: "window view engine after a local inner engine on a run that trusts its SQL",
			statement: "CREATE WINDOW VIEW wv INNER ENGINE = AggregatingMergeTree ORDER BY w_id ENGINE = ReplicatedMergeTree ORDER BY w " +
				"AS SELECT count() AS n, tumbleStart(w_id) AS w FROM events GROUP BY tumble(ts, INTERVAL '1' SECOND) AS w_id",
			trusted: true,
			wantErr: `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the server of the shadow or dev database has no Keeper connection.*`,
		},
		{
			name: "named production path on a server without Keeper",
			statement: "CREATE TABLE events (id UInt64) " +
				"ENGINE = ReplicatedMergeTree('/clickhouse/tables/01/prod_events', 'r2') ORDER BY id",
			wantErr: `clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/01/prod_events" does not contain \{uuid\}.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := validateClickHouseReplayStatement(
				clickHouseReplayTokens(test.statement),
				replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted},
				keeperlessPlacement,
			)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// Without Keeper the server still takes every engine that is not Replicated.
func TestValidateReplicatedTable_HappyPathWithoutKeeper(t *testing.T) {
	c := qt.New(t)
	err := validateClickHouseReplayStatement(
		clickHouseReplayTokens("CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = MergeTree ORDER BY version"),
		replay.Scope{Database: "ptah_dev"},
		keeperlessPlacement,
	)
	c.Assert(err, qt.IsNil)
}

// REPLACE TABLE creates a table as CREATE TABLE does, so the engine guard reads
// it: a table engine that reaches outside the dev database is refused whichever
// verb creates the table.
func TestValidateClickHouseReplayStatement_FailurePathReplaceTable(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "remote URL engine",
			statement: "REPLACE TABLE ptah_dev.events (id UInt64) ENGINE = URL('http://192.0.2.1/x.csv', CSV)",
			wantErr:   `clickhouse migration replay rejects URL table engine .*`,
		},
		{
			name:      "distributed engine",
			statement: "REPLACE TABLE ptah_dev.events (id UInt64) ENGINE = Distributed(cluster, production, events)",
			wantErr:   `clickhouse migration replay rejects DISTRIBUTED table engine .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := validateClickHouseReplayStatement(
				clickHouseReplayTokens(test.statement), replay.Scope{Database: "ptah_dev"}, atomicPlacement,
			)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// uuidClause is the UUID clause the rewrite inserts: a random version 4 UUID.
const uuidClause = `UUID '[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}'`

func TestRewriteReplicatedTable_HappyPathAddsUUID(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      string
	}{
		{
			name:      "bare engine",
			statement: "CREATE TABLE ptah_dev.events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			want:      `CREATE TABLE ptah_dev\.events ` + uuidClause + ` \(id UInt64\) ENGINE = ReplicatedMergeTree ORDER BY id`,
		},
		{
			name:      "if not exists and a quoted name",
			statement: "CREATE TABLE IF NOT EXISTS `events` (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			want:      "CREATE TABLE IF NOT EXISTS `events` " + uuidClause + ` \(id UInt64\) ENGINE = ReplicatedMergeTree ORDER BY id`,
		},
		{
			name: "literal replica path keyed on the table UUID",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') " +
				"ORDER BY id",
			want: `CREATE TABLE events ` + uuidClause + ` \(id UInt64\) ENGINE = ReplicatedMergeTree\('/clickhouse/tables/\{uuid\}/\{shard\}', '\{replica\}'\) ORDER BY id`,
		},
		{
			name:      "version column as the first argument",
			statement: "CREATE TABLE events (id UInt64, v UInt64) ENGINE = ReplicatedReplacingMergeTree(v) ORDER BY id",
			want:      `CREATE TABLE events ` + uuidClause + ` \(id UInt64, v UInt64\) ENGINE = ReplicatedReplacingMergeTree\(v\) ORDER BY id`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := rewriteReplicatedTable(test.statement, atomicPlacement)
			c.Assert(got, qt.Matches, test.want)
			c.Assert(rewriteReplicatedTable(got, atomicPlacement), qt.Equals, got)
		})
	}
}

func TestRewriteReplicatedTable_HappyPathLeavesStatement(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		placement keeperPlacement
	}{
		{
			name:      "Replicated database assigns the UUID itself",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			placement: replicatedPlacement,
		},
		{
			name:      "statement names its own UUID",
			statement: "CREATE TABLE events UUID '1f6e0b39-8d36-4f5c-9a42-2b0a8f0c1d11' (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			placement: atomicPlacement,
		},
		{
			name:      "materialized view",
			statement: "CREATE MATERIALIZED VIEW events_mv ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM events",
			placement: atomicPlacement,
		},
		{
			name:      "engine without replication",
			statement: "CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id",
			placement: atomicPlacement,
		},
		{
			name:      "statement that creates no table",
			statement: "ALTER TABLE events ADD COLUMN source String",
			placement: atomicPlacement,
		},
		{
			name:      "placement not read",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			placement: keeperPlacement{},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(rewriteReplicatedTable(test.statement, test.placement), qt.Equals, test.statement)
		})
	}
}

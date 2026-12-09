package devclean_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/devclean"
	"ptah.run/migration/migrator"
)

// replicatedEvents creates a table of a bare Replicated MergeTree engine, the
// shape a migration directory written for a Replicated database holds.
const replicatedEvents = "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id"

// clickHouseDev is a dev database on ClickHouse that no URL marks as trusted.
var clickHouseDev = catalog.ServerInfo{Dialect: platform.ClickHouse, Schema: "ptah_dev", URL: "clickhouse://dev@dev-ch:9000/ptah_dev"}

// The guard a run binds to its session accepts a bare Replicated MergeTree
// table on an Atomic database and sends it with a fresh UUID, which the replica
// path is derived from; the run reaches both through the migrator's
// [migrator.StatementRewriter] contract.
func TestReplayGuardRewriteStatement_HappyPath(t *testing.T) {
	c := qt.New(t)
	guard := forSession(c, devclean.NewDevReplayGuard(clickHouseDev))
	var rewriter migrator.StatementRewriter = guard

	c.Assert(rewriter.ValidateStatement(replicatedEvents), qt.IsNil)
	c.Assert(rewriter.RewriteStatement(replicatedEvents), qt.Matches,
		`CREATE TABLE events UUID '[0-9a-f-]{36}' \(id UInt64\) ENGINE = ReplicatedMergeTree ORDER BY id`)
}

// fixedPathRevisionTable creates the revision table with the replicated
// engine the ClickHouse page documents for a target, whose Keeper path is the
// same for every database.
const fixedPathRevisionTable = "CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) " +
	"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/schema_migrations', '{replica}') ORDER BY version"

// The guard a run binds to its session takes the fixed Keeper path out of the
// revision table's engine, accepts the result, and sends it with a fresh
// UUID; the run reaches the first step through the migrator's
// [migrator.MetadataTableConfiner] contract.
func TestReplayGuardConfineMetadataTable_HappyPath(t *testing.T) {
	c := qt.New(t)
	guard := forSession(c, devclean.NewDevReplayGuard(clickHouseDev))
	var confiner migrator.MetadataTableConfiner = guard

	confined := confiner.ConfineMetadataTable(fixedPathRevisionTable)

	c.Assert(confined, qt.Equals,
		"CREATE TABLE IF NOT EXISTS schema_migrations (version Int64) ENGINE = ReplicatedMergeTree() ORDER BY version")
	c.Assert(guard.ValidateStatement(confined), qt.IsNil)
	c.Assert(guard.RewriteStatement(confined), qt.Matches,
		`CREATE TABLE IF NOT EXISTS schema_migrations UUID '[0-9a-f-]{36}' \(version Int64\) ENGINE = ReplicatedMergeTree\(\) ORDER BY version`)
}

// The fixed path itself stays refused: only the migrator's own tables are
// confined, and a table of the history at that path is decided as written.
func TestReplayGuardConfineMetadataTable_FailurePathUnconfined(t *testing.T) {
	c := qt.New(t)
	guard := forSession(c, devclean.NewDevReplayGuard(clickHouseDev))

	c.Assert(guard.ValidateStatement(fixedPathRevisionTable), qt.ErrorMatches,
		`(?s)clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/\{shard\}/schema_migrations" does not contain \{uuid\}.*`)
}

// A guard that read no session proves no replica path new: it refuses the
// table and sends every statement as written.
func TestReplayGuardRewriteStatement_FailurePathWithoutSession(t *testing.T) {
	c := qt.New(t)
	guard := devclean.NewDevReplayGuard(clickHouseDev)

	c.Assert(guard.ValidateStatement(replicatedEvents), qt.ErrorMatches,
		`(?s)clickhouse migration replay rejects REPLICATEDMERGETREE table engine because Ptah has not read .*`)
	c.Assert(guard.RewriteStatement(replicatedEvents), qt.Equals, replicatedEvents)
}

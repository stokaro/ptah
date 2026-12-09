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

// A guard that read no session proves no replica path new: it refuses the
// table and sends every statement as written.
func TestReplayGuardRewriteStatement_FailurePathWithoutSession(t *testing.T) {
	c := qt.New(t)
	guard := devclean.NewDevReplayGuard(clickHouseDev)

	c.Assert(guard.ValidateStatement(replicatedEvents), qt.ErrorMatches,
		`(?s)clickhouse migration replay rejects REPLICATEDMERGETREE table engine because Ptah has not read .*`)
	c.Assert(guard.RewriteStatement(replicatedEvents), qt.Equals, replicatedEvents)
}

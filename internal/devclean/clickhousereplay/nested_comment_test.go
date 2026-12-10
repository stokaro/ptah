package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/clickhousereplay"
	"ptah.run/internal/devclean/replay"
)

// clickHouseGuard is the ClickHouse replay guard before a session is read.
func clickHouseGuard(c *qt.C) replay.Guard {
	c.Helper()
	services := clickhousereplay.Services()
	c.Assert(services, qt.HasLen, 1)
	return services[0].Guard
}

// A block comment that holds no block comment reads the same to every reader,
// and the guard decides the statement around it.
func TestGuardValidate_HappyPathBlockComment(t *testing.T) {
	c := qt.New(t)
	err := clickHouseGuard(c).Validate(
		"CREATE TABLE ptah_dev.events (id UInt64) ENGINE = MergeTree /* sorted by id */ ORDER BY id",
		replay.Scope{Database: "ptah_dev"},
	)
	c.Assert(err, qt.IsNil)
}

// A statement whose tokens depend on whether a block comment nests is refused
// whatever it holds, and on a run that trusts its SQL too: a reader that ends
// the comment at the first */ reads a bare engine where the server reads the
// replica path after it.
func TestGuardValidate_FailurePathNestedBlockComment(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{
			name: "replica path behind a comment that ends in a line comment",
			statement: "CREATE TABLE events (w DateTime, n UInt64) ENGINE = ReplicatedMergeTree /* /* */ -- */ " +
				"('/clickhouse/tables/01/prod_events', 'r2') ORDER BY w",
		},
		{
			name: "replica path behind a comment that hides a sorting key",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree /* /* */ ORDER BY id */ " +
				"('/clickhouse/tables/01/prod_events', 'r2') ORDER BY id",
		},
		{
			name:      "local engine on a run that trusts its SQL",
			statement: "CREATE TABLE ptah_dev.events (id UInt64) ENGINE = MergeTree /* a /* b */ c */ ORDER BY id",
			trusted:   true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches,
				`clickhouse migration replay rejects nested block comment because ClickHouse ends a block comment that holds /\* at its matching \*/.*`)
		})
	}
}

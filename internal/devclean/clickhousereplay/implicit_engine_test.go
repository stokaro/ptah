package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A materialized view with no ENGINE and no TO clause in its head takes the
// server's default for its own table: ClickHouse 26.12 gave `AS SELECT a AS to`
// and `AS WITH 1 AS x SELECT name FROM system.tables WHERE engine = 'Memory'` a
// MergeTree table each. The word to is a name in every other position, TO INNER
// UUID names the view's own table, and the word engine in a query is no clause.
func TestGuardValidate_FailurePathImplicitEngine(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "alias of the query", statement: "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS to"},
		{name: "name of the view", statement: "CREATE MATERIALIZED VIEW to AS SELECT 1"},
		{name: "name of the view in the dev database", statement: "CREATE MATERIALIZED VIEW ptah_dev.to AS SELECT 1"},
		{name: "column of the view", statement: "CREATE MATERIALIZED VIEW mv (to UInt8) AS SELECT 1"},
		{name: "sorting key", statement: "CREATE MATERIALIZED VIEW mv ORDER BY to AS SELECT 1 AS to"},
		{name: "definer", statement: "CREATE MATERIALIZED VIEW mv DEFINER = to AS SELECT 1"},
		{name: "definer before the kind", statement: "CREATE DEFINER = to MATERIALIZED VIEW mv AS SELECT 1"},
		{name: "dependency", statement: "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR DEPENDS ON to AS SELECT 1 AS to"},
		{
			name:      "later dependency",
			statement: "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR DEPENDS ON a, to APPEND AS SELECT 1",
		},
		{
			name:      "the view's own table",
			statement: "CREATE MATERIALIZED VIEW mv TO INNER UUID '11111111-2222-3333-4444-555555555555' AS SELECT 1",
		},
		{
			name:      "engine compared in a view's query that begins with WITH",
			statement: "CREATE MATERIALIZED VIEW mv AS WITH 1 AS x SELECT name FROM system.tables WHERE engine = 'Memory'",
		},
		{
			name:      "engine compared in a view's query that begins with FROM",
			statement: "CREATE MATERIALIZED VIEW mv AS FROM system.tables SELECT name WHERE engine = 'Memory'",
		},
		{
			name: "engine compared after a parenthesized query",
			statement: "CREATE MATERIALIZED VIEW mv AS (SELECT 1) UNION ALL " +
				"SELECT name FROM system.tables WHERE engine = 'Memory'",
		},
		{
			name:      "engine compared in a table's query that begins with WITH",
			statement: "CREATE TABLE t AS WITH 1 AS x SELECT name FROM system.tables WHERE engine = 'Memory'",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects implicit/default table engine .*`)
		})
	}
}

// A TO clause in the head of a materialized view replays with no ENGINE, behind
// each thing ClickHouse 26.12 reads before it.
func TestGuardValidate_HappyPathViewWithATarget(t *testing.T) {
	tests := []struct {
		name string
		head string
	}{
		{name: "after the name", head: "mv TO t"},
		{name: "table called inner", head: "mv TO inner"},
		{name: "table called to", head: "mv to to"},
		{name: "UUID", head: "mv UUID '11111111-2222-3333-4444-555555555555' TO t"},
		{name: "intervals", head: "mv REFRESH AFTER 1 HOUR 30 MINUTE TO t"},
		{name: "offset and spread", head: "mv REFRESH EVERY 1 DAY OFFSET 2 HOUR RANDOMIZE FOR 1 MINUTE TO t"},
		{name: "signed number", head: "mv REFRESH EVERY +1 DAY TO t"},
		{name: "dependencies", head: "mv REFRESH EVERY 1 DAY DEPENDS ON ptah_dev.a, to APPEND TO t"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate("CREATE MATERIALIZED VIEW "+test.head+" AS SELECT 1",
				replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
		})
	}
}

// The TO clause is found behind the SETTINGS of a REFRESH clause too, so such a
// view is refused for its setting, which system.settings does not list, and not
// as one that takes the server's default engine.
func TestGuardValidate_FailurePathViewWithATargetAndRefreshSettings(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{
			name: "settings with values",
			statement: "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 DAY " +
				"SETTINGS refresh_retries = -1, refresh_retry_initial_backoff_ms = 10 APPEND TO t AS SELECT 1",
		},
		{
			name:      "a setting without a value",
			statement: "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 DAY SETTINGS refresh_retries TO t AS SELECT 1",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects refresh_retries setting .*`)
		})
	}
}

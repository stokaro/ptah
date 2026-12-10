package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// An ALTER TABLE action that fetches a partition or a part reads the Keeper
// path it names and copies another table's parts into the dev table, so the
// replay refuses it in any case and among other actions, bare or in the
// parentheses both lines take around an action.
func TestGuardValidate_FailurePathFetch(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "a partition", statement: "ALTER TABLE ptah_dev.events FETCH PARTITION tuple() FROM '/clickhouse/tables/prod/events'"},
		{name: "a part", statement: "ALTER TABLE ptah_dev.events FETCH PART 'all_0_0_0' FROM '/clickhouse/tables/prod/events'"},
		{name: "lower case", statement: "alter table ptah_dev.events fetch partition 202601 from '/clickhouse/tables/prod/events'"},
		{
			name:      "after another action",
			statement: "ALTER TABLE ptah_dev.events DELETE WHERE id = 0, FETCH PARTITION tuple() FROM '/clickhouse/tables/prod/events'",
		},
		{
			name:      "from an auxiliary Keeper",
			statement: "ALTER TABLE ptah_dev.events FETCH PARTITION tuple() FROM 'zookeeper2:/clickhouse/tables/prod/events'",
		},
		{name: "in parentheses", statement: "ALTER TABLE ptah_dev.events (FETCH PARTITION tuple() FROM '/clickhouse/tables/prod/events')"},
		{
			name:      "in parentheses after another action",
			statement: "ALTER TABLE ptah_dev.events (DROP COLUMN a), (FETCH PART 'all_0_0_0' FROM '/clickhouse/tables/prod/events')",
		},
		{
			name:      "in parentheses on a cluster",
			statement: "ALTER TABLE ptah_dev.events ON CLUSTER '{cluster}' (FETCH PARTITION tuple() FROM '/clickhouse/tables/prod/events')",
		},
		{
			name:      "after an UPDATE of two columns",
			statement: "ALTER TABLE ptah_dev.events UPDATE a = 1, b = 2 WHERE id = 0, FETCH PARTITION tuple() FROM '/clickhouse/tables/prod/events'",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects ALTER TABLE \.\.\. FETCH because it reads the `+
				`Keeper path it names, .*; write the rows the dev table needs with INSERT, or fetch outside the migrations`)
		})
	}
}

// A column named fetch is not an action, also where an UPDATE assigns it after
// another column, and a run that trusts its SQL fetches, as it reads through an engine that reaches past the dev database.
func TestGuardValidate_HappyPathFetch(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "a column named fetch", statement: "ALTER TABLE ptah_dev.events UPDATE fetch = 1 WHERE id = 0"},
		{name: "a column named fetch added", statement: "ALTER TABLE ptah_dev.events ADD COLUMN fetch UInt8"},
		{name: "a column named fetch updated after another", statement: "ALTER TABLE ptah_dev.events UPDATE a = 1, fetch = 2 WHERE 1"},
		{
			name:      "a column named fetch updated in parentheses",
			statement: "ALTER TABLE ptah_dev.events (UPDATE a = 1, fetch = 2 WHERE id IN (1, 2)), (DELETE WHERE id = 0)",
		},
		{
			name:      "on a trusted run",
			statement: "ALTER TABLE ptah_dev.events FETCH PARTITION tuple() FROM '/clickhouse/tables/prod/events'",
			trusted:   true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
	}
}

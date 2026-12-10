package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// FREEZE writes a snapshot of the table's parts that dropping the dev database
// leaves behind, and UNFREEZE removes a snapshot by name, so the replay refuses
// both in the parentheses both lines take around an action and after an
// UPDATE, as it refuses them bare.
func TestGuardValidate_FailurePathSnapshot(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "in parentheses", statement: "ALTER TABLE ptah_dev.events (FREEZE)"},
		{name: "a named snapshot in parentheses", statement: "ALTER TABLE ptah_dev.events (FREEZE WITH NAME 'x')"},
		{name: "an unfreeze in parentheses", statement: "ALTER TABLE ptah_dev.events (UNFREEZE WITH NAME 'x')"},
		{name: "in parentheses after another action", statement: "ALTER TABLE ptah_dev.events (DROP COLUMN a), (FREEZE)"},
		{name: "after an UPDATE", statement: "ALTER TABLE ptah_dev.events UPDATE a = 1 WHERE id IN (1, 2), FREEZE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects persistent table snapshot because its effects `+
				`cannot be confined to the disposable database realm`)
		})
	}
}

// A column named freeze that an UPDATE assigns after another column is not an
// action, and a run that trusts its SQL takes a snapshot.
func TestGuardValidate_HappyPathSnapshot(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "a column named freeze updated after another", statement: "ALTER TABLE ptah_dev.events UPDATE a = 1, freeze = 2 WHERE 1"},
		{name: "a column named unfreeze updated in parentheses", statement: "ALTER TABLE ptah_dev.events (UPDATE a = 1, unfreeze = 2 WHERE 1)"},
		{name: "on a trusted run", statement: "ALTER TABLE ptah_dev.events (FREEZE)", trusted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
	}
}

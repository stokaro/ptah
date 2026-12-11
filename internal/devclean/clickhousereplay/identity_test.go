package clickhousereplay_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A statement that changes the session's user or roles is refused on every
// run, a run that trusts its SQL included. EXECUTE AS runs the statements
// after it, or the one it holds, as another user under that user's settings
// profile, which the guard did not read: measured on 26.11, a profile that
// sets read_overflow_mode to break leaves 65409 of 1000000 rows of an INSERT
// ... SELECT under max_rows_to_read = 5, in both forms.
func TestGuardValidate_FailurePathIdentityChange(t *testing.T) {
	const (
		executeAs = `clickhouse migration replay rejects EXECUTE AS because it runs the statements after it, or the ` +
			`statement it holds, as another user under that user's settings profile, which the guard did not read when ` +
			`it checked the dev session's settings; leave the user change out of the migration, and connect as the user ` +
			`the history needs`
		roleChange = `clickhouse migration replay rejects role change .*`
	)
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{name: "EXECUTE AS alone", statement: "EXECUTE AS rvu", wantErr: executeAs},
		{name: "EXECUTE AS holding a statement", statement: "EXECUTE AS rvu INSERT INTO t SELECT number FROM numbers(1000000)", wantErr: executeAs},
		{name: "execute as in lower case", statement: "execute as rvu", wantErr: executeAs},
		{name: "EXECUTE AS a quoted user", statement: "EXECUTE AS `rvu`", wantErr: executeAs},
		{name: "EXECUTE AS DEFAULT", statement: "EXECUTE AS DEFAULT", wantErr: executeAs},
		{name: "SET ROLE NONE", statement: "SET ROLE NONE", wantErr: roleChange},
		{name: "SET ROLE DEFAULT", statement: "SET ROLE DEFAULT", wantErr: roleChange},
		{name: "SET ROLE of a role", statement: "SET ROLE rr", wantErr: roleChange},
		{name: "SET DEFAULT ROLE", statement: "SET DEFAULT ROLE rr TO CURRENT_USER", wantErr: roleChange},
	}
	for _, trusted := range []bool{false, true} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s trusted=%t", test.name, trusted), func(t *testing.T) {
				c := qt.New(t)

				err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: trusted})

				c.Assert(err, qt.ErrorMatches, test.wantErr)
				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			})
		}
	}
}

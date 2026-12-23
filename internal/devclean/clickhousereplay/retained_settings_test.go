package clickhousereplay_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chreplayprofile"
	"ptah.run/internal/devclean/replay"
)

// managedProfile is what a session lists as changed where the provider's
// settings profile sets two settings a replay can keep and one it cannot.
var managedProfile = [][4]string{
	{"http_send_timeout", "180", "30", "Seconds"},
	{"http_receive_timeout", "180", "30", "Seconds"},
	{"join_use_nulls", "1", "0", "Bool"},
}

// validateRetaining asks the ClickHouse guard about a session that lists
// changed, under scope, in a command whose operator keeps names. It returns
// what the run reported beside the guard's answer.
func validateRetaining(c *qt.C, changed [][4]string, scope replay.Scope, names ...string) (string, error) {
	c.Helper()
	var out bytes.Buffer
	ctx, err := chreplayprofile.With(c.Context(), names, &out)
	c.Assert(err, qt.IsNil)
	reader, ok := clickHouseGuard(c).(replay.SessionGuard)
	c.Assert(ok, qt.IsTrue)
	_, err = reader.ValidateSession(ctx, printingServer{sent: new([]string), changed: changed}, scope)
	return out.String(), err
}

// A replay confined to one database runs under the profile's value of each
// setting the operator chose, and says so.
func TestSessionGuardValidateSession_HappyPathRetainedSetting(t *testing.T) {
	c := qt.New(t)

	reported, err := validateRetaining(c, managedProfile[:2], replay.Scope{Database: "ptah_dev"}, "http_send_timeout", "http_receive_timeout")

	c.Assert(err, qt.IsNil)
	c.Assert(reported, qt.Equals, "warning: the ClickHouse replay keeps settings of its user's profile: "+
		"http_send_timeout = \"180\", http_receive_timeout = \"180\"\n")
}

// A refusal names the settings the operator did not choose, and ends with the
// flag that keeps the ones it can. A setting that changes what a history does
// is never among them.
func TestSessionGuardValidateSession_FailurePathRetainedSetting(t *testing.T) {
	const remedy = `; where the profile sets it and is not yours to change, replay under the profile's value with ` +
		`--retain-clickhouse-profile-setting `
	tests := []struct {
		name    string
		changed [][4]string
		keep    []string
		wantErr string
	}{
		{"nothing chosen", managedProfile, nil,
			sessionRefusal(`http_send_timeout = "180", http_receive_timeout = "180", join_use_nulls = "1"`) +
				remedy + `http_send_timeout,http_receive_timeout`},
		{"one chosen", managedProfile, []string{"http_send_timeout"},
			sessionRefusal(`http_receive_timeout = "180", join_use_nulls = "1"`) + remedy + `http_receive_timeout`},
		{"every one the flag accepts", managedProfile, []string{"http_send_timeout", "http_receive_timeout"},
			sessionRefusal(`join_use_nulls = "1"`)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			reported, err := validateRetaining(c, test.changed, replay.Scope{Database: "ptah_dev"}, test.keep...)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(reported, qt.Equals, "")
		})
	}
}

// A replay that may write outside one database keeps no setting: it refuses
// the choice, whatever the session changes, and its refusal of a changed
// setting names no flag that would not help it.
func TestSessionGuardValidateSession_FailurePathRetainedSettingWiderScope(t *testing.T) {
	scopes := []struct {
		name  string
		scope replay.Scope
	}{
		{"a server the run owns", replay.Scope{Database: "ptah_dev", Server: true}},
		{"every database of the server", replay.Scope{Databases: true}},
		{"trusted SQL", replay.Scope{Database: "ptah_dev", TrustedSQL: true}},
	}
	for _, test := range scopes {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, chosenErr := validateRetaining(c, managedProfile[:1], test.scope, "http_send_timeout")
			_, offeredErr := validateRetaining(c, managedProfile[:1], test.scope)

			c.Assert(chosenErr, qt.ErrorMatches, `--retain-clickhouse-profile-setting keeps a setting only for a replay the guard confines to one database: .*`)
			c.Assert(chosenErr, qt.ErrorIs, replay.ErrRefused)
			c.Assert(offeredErr, qt.ErrorMatches, sessionRefusal(`http_send_timeout = "180"`))
		})
	}
}

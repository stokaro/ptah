package clickhousereplay_test

import (
	"bytes"
	"slices"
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
	server := printingServer{sent: new([]string), changed: changed, settings: []string{"join_use_nulls", "load_balancing", "join_algorithm"}}
	_, err = reader.ValidateSession(ctx, server, scope)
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

// providerProfile is what a session lists as changed on a managed server, as
// stokaro/ptah#7629 measured it: settings the profile sets to the server's own
// default, settings the guard accepts by itself, and settings a replay keeps
// only by choice.
var providerProfile = [][4]string{
	{"load_balancing", "random", "random", "LoadBalancing"},
	{"join_algorithm", "direct,parallel_hash,hash", "direct,parallel_hash,hash", "JoinAlgorithm"},
	{"log_processors_profiles", "0", "1", "Bool"},
	{"max_concurrent_queries_for_user", "450", "0", "UInt64"},
	{"database_replicated_allow_only_replicated_engine", "1", "0", "Bool"},
	{"http_send_timeout", "180", "30", "Seconds"},
}

// The names of every setting a managed profile changes are a valid choice. The
// run reports the ones it keeps by that choice, and no name is an error that
// the session or the guard makes needless. auto comes to the same answer.
func TestSessionGuardValidateSession_HappyPathWholeProfileChosen(t *testing.T) {
	every := []string{"load_balancing", "join_algorithm", "log_processors_profiles", "max_concurrent_queries_for_user",
		"database_replicated_allow_only_replicated_engine", "http_send_timeout"}
	tests := []struct {
		name string
		keep []string
	}{
		{"every name", every},
		{"a name the session leaves at its default", []string{"http_send_timeout", "join_use_nulls"}},
		{"auto", []string{"auto"}},
		{"auto beside a name", []string{"auto", "http_send_timeout"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			reported, err := validateRetaining(c, providerProfile, replay.Scope{Database: "ptah_dev"}, test.keep...)

			c.Assert(err, qt.IsNil)
			c.Assert(reported, qt.Equals, "warning: the ClickHouse replay keeps settings of its user's profile: http_send_timeout = \"180\"\n")
		})
	}
}

// One refusal names every chosen setting the replay cannot keep and every name
// the server has no setting for. The choice does not widen what the guard
// accepts, by name or with auto.
func TestSessionGuardValidateSession_FailurePathRejectedChoice(t *testing.T) {
	const cannot = `; --retain-clickhouse-profile-setting cannot retain join_use_nulls, transform_null_in, ` +
		`since the replay could read or run the history differently under the profile's value`
	const unknown = `--retain-clickhouse-profile-setting names settings the server does not have: "http_send_timout", "HTTP_SEND_TIMEOUT"; ` +
		`check the spelling, which is the one system.settings lists`
	changed := append(slices.Clone(managedProfile), [4]string{"transform_null_in", "1", "0", "Bool"})
	refused := sessionRefusal(`join_use_nulls = "1", transform_null_in = "1"`)
	tests := []struct {
		name    string
		changed [][4]string
		keep    []string
		wantErr string
	}{
		{"named", changed, []string{"http_send_timeout", "http_receive_timeout", "join_use_nulls", "transform_null_in"}, refused + cannot},
		{"auto", changed, []string{"auto"}, refused + cannot},
		{"names the server does not have", managedProfile[:1], []string{"http_send_timeout", "http_send_timout", "HTTP_SEND_TIMEOUT"}, unknown},
		{"both", changed, []string{"auto", "http_send_timout", "HTTP_SEND_TIMEOUT"}, refused + cannot + "; " + unknown},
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

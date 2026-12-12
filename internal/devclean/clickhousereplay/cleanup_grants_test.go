package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// TestSessionGuardValidateSession_HappyPathCleanupGrants pins the sessions the
// check of the cleanup's grants accepts: one whose user holds them, asked on
// the dev database, and one on 24.10, which has no CHECK GRANT and is sent
// none, whatever its user holds.
func TestSessionGuardValidateSession_HappyPathCleanupGrants(t *testing.T) {
	const check = "CHECK GRANT SHOW DATABASES, SHOW TABLES, DROP TABLE, DROP VIEW, DROP DICTIONARY ON `ptah_dev`.*"
	tests := []struct {
		name    string
		version string
		denied  bool
		want    []string
	}{
		{name: "a user holding the grants", want: []string{check}},
		{name: "a server with no CHECK GRANT", version: "24.10.4.191", denied: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var checks []string
			server := printingServer{sent: new([]string), version: test.version, dropDenied: test.denied, grantChecks: &checks}

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
			c.Assert(checks, qt.DeepEquals, test.want)
		})
	}
}

// TestSessionGuardValidateSession_FailurePathCleanupGrants pins the refusal of
// a session whose user cannot drop what the run creates, before the run
// creates anything. Without it the cleanup after the run fails with code 497
// and leaves the revision table and the history's objects behind.
func TestSessionGuardValidateSession_FailurePathCleanupGrants(t *testing.T) {
	c := qt.New(t)
	server := printingServer{sent: new([]string), dropDenied: true}

	err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.ErrorMatches, "the dev connection's user cannot drop what the run creates in database `ptah_dev`, "+
		"and the cleanup after the run drops every table, view and dictionary there; grant SHOW DATABASES, "+
		"SHOW TABLES, DROP TABLE, DROP VIEW, DROP DICTIONARY on `ptah_dev`.\\* to that user")
	var refusal *replay.SessionRefusal
	c.Assert(err, qt.ErrorAs, &refusal)
}

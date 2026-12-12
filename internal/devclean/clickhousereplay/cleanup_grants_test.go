package clickhousereplay_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/devclean/replay"
)

// grantsServer is a dev session that also reads every row SHOW GRANTS
// prints, as the dev connection does, through rows.
type grantsServer struct {
	printingServer
	rows *sql.DB
}

func (s grantsServer) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return s.rows.QueryContext(ctx, query, args...)
}

// newGrantsServer is server answering each SHOW GRANTS statement of grants
// with its rows, recording each statement in shown, and refusing any other
// with code 497.
func newGrantsServer(c *qt.C, server printingServer, grants map[string][]string, shown *[]string) grantsServer {
	c.Helper()
	db := dbtest.Open(c, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		*shown = append(*shown, query)
		lines, found := grants[query]
		if !found {
			return dbtest.QueryResult{}, fmt.Errorf("code: 497, message: Not enough privileges to run %s", query)
		}
		result := dbtest.QueryResult{Columns: []string{"GRANTS"}}
		for _, line := range lines {
			result.Rows = append(result.Rows, []driver.Value{line})
		}
		return result, nil
	})
	return grantsServer{printingServer: server, rows: db.SQL}
}

// cleanupRefusal is the refusal of a session whose user cannot drop what the
// run creates in ptah_dev.
const cleanupRefusal = "the dev connection's user cannot drop what the run creates in database `ptah_dev`, " +
	"and the cleanup after the run drops every table, view and dictionary there; grant SHOW DATABASES, " +
	"SHOW TABLES, DROP TABLE, DROP VIEW, DROP DICTIONARY on `ptah_dev`.\\* to that user, or to a role of that " +
	"user that is a default role \\(SET DEFAULT ROLE\\)"

// TestSessionGuardValidateSession_HappyPathCleanupGrants pins a session whose
// user holds the grants, asked with CHECK GRANT on the dev database.
func TestSessionGuardValidateSession_HappyPathCleanupGrants(t *testing.T) {
	c := qt.New(t)
	var checks []string
	server := printingServer{sent: new([]string), grantChecks: &checks}

	err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.IsNil)
	c.Assert(checks, qt.DeepEquals, []string{"CHECK GRANT SHOW DATABASES, SHOW TABLES, DROP TABLE, DROP VIEW, DROP DICTIONARY ON `ptah_dev`.*"})
}

// TestSessionGuardValidateSession_HappyPathCleanupGrantsWithoutCheckGrant pins
// the sessions on 24.10, which has no CHECK GRANT, that the check accepts:
// their user holds the DROP privileges on the dev database, directly or
// through an enabled role, which SHOW GRANTS prints, and no CHECK GRANT is
// sent.
func TestSessionGuardValidateSession_HappyPathCleanupGrantsWithoutCheckGrant(t *testing.T) {
	tests := []struct {
		name      string
		enabled   []string
		grants    map[string][]string
		wantShown []string
	}{
		{
			name:      "direct grants",
			grants:    map[string][]string{"SHOW GRANTS": {"GRANT CREATE TABLE, DROP TABLE, DROP VIEW, DROP DICTIONARY ON ptah_dev.* TO dev"}},
			wantShown: []string{"SHOW GRANTS"},
		},
		{
			name:    "an enabled role and the role granted to it",
			enabled: []string{"dropper", "inner"},
			grants: map[string][]string{
				"SHOW GRANTS":               {"GRANT CREATE TABLE ON ptah_dev.* TO dev", "GRANT dropper TO dev"},
				"SHOW GRANTS FOR `dropper`": {"GRANT DROP TABLE, DROP VIEW ON ptah_dev.* TO dropper", "GRANT inner TO dropper"},
				"SHOW GRANTS FOR `inner`":   {"GRANT DROP DICTIONARY ON ptah_dev.* TO inner"},
			},
			wantShown: []string{"SHOW GRANTS", "SHOW GRANTS FOR `dropper`", "SHOW GRANTS FOR `inner`"},
		},
		{
			name:    "a revoke of the user and an enabled role that holds the privileges",
			enabled: []string{"rd"},
			grants: map[string][]string{
				"SHOW GRANTS": {
					"GRANT DROP ON *.* TO dev", "REVOKE DROP TABLE, DROP VIEW, DROP DICTIONARY ON ptah_dev.* FROM dev", "GRANT rd TO dev",
				},
				"SHOW GRANTS FOR `rd`": {"GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON ptah_dev.* TO rd"},
			},
			wantShown: []string{"SHOW GRANTS", "SHOW GRANTS FOR `rd`"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var checks, shown []string
			server := newGrantsServer(c, printingServer{
				sent: new([]string), version: "24.10.4.191", dropDenied: true, grantChecks: &checks, enabledRoles: test.enabled,
			}, test.grants, &shown)

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
			c.Assert(checks, qt.IsNil)
			c.Assert(shown, qt.DeepEquals, test.wantShown)
		})
	}
}

// TestSessionGuardValidateSession_FailurePathCleanupGrants pins the refusal of
// a session whose user cannot drop what the run creates, before the run
// creates anything, on 26.11 through CHECK GRANT and on 24.10 through SHOW
// GRANTS. Where the user holds a role that is not enabled, the refusal names
// it with SET DEFAULT ROLE. Without the refusal the cleanup after the run
// fails with code 497 and leaves the revision table and the history's objects
// behind.
func TestSessionGuardValidateSession_FailurePathCleanupGrants(t *testing.T) {
	tests := []struct {
		name     string
		version  string
		enabled  []string
		defaults []string
		grants   map[string][]string
		wantErr  string
	}{
		{
			name:    "26.11, no DROP privilege",
			grants:  map[string][]string{"SHOW GRANTS": {"GRANT CREATE TABLE ON ptah_dev.* TO dev"}},
			wantErr: cleanupRefusal,
		},
		{
			name: "26.11, a role that is not a default role",
			grants: map[string][]string{
				"SHOW GRANTS": {"GRANT CREATE TABLE ON ptah_dev.* TO dev", "GRANT dropper TO dev"},
			},
			wantErr: cleanupRefusal + "; the user holds `dropper`, which is not enabled: SET DEFAULT ROLE `dropper` TO `dev` " +
				"enables it in every session",
		},
		{
			name:    "24.10, no DROP privilege",
			version: "24.10.4.191",
			grants:  map[string][]string{"SHOW GRANTS": {"GRANT SHOW, SELECT, INSERT, CREATE TABLE ON ptah_dev.* TO dev"}},
			wantErr: cleanupRefusal,
		},
		{
			name:    "24.10, DROP TABLE on another database",
			version: "24.10.4.191",
			grants:  map[string][]string{"SHOW GRANTS": {"GRANT DROP ON other.* TO dev", "GRANT DROP VIEW, DROP DICTIONARY ON ptah_dev.* TO dev"}},
			wantErr: cleanupRefusal,
		},
		{
			name:    "24.10, a role that is not a default role",
			version: "24.10.4.191",
			grants: map[string][]string{
				"SHOW GRANTS":              {"GRANT CREATE TABLE ON ptah_dev.* TO dev", "GRANT dropper, reader TO dev"},
				"SHOW GRANTS FOR `reader`": {"GRANT SELECT ON ptah_dev.* TO reader"},
			},
			enabled: []string{"reader"},
			wantErr: cleanupRefusal + "; the user holds `dropper`, which is not enabled: SET DEFAULT ROLE `dropper` TO `dev` " +
				"enables it in every session",
		},
		{
			name: "26.11, a role that is not a default role, beside one that is",
			grants: map[string][]string{
				"SHOW GRANTS": {"GRANT creator, dropper TO dev"},
			},
			enabled:  []string{"creator"},
			defaults: []string{"creator"},
			wantErr: cleanupRefusal + "; the user holds `dropper`, which is not enabled: SET DEFAULT ROLE `creator`, `dropper` " +
				"TO `dev` enables it in every session and keeps the default roles the user has",
		},
		{
			name:    "24.10, a role that is not a default role, beside one that is",
			version: "24.10.4.191",
			grants: map[string][]string{
				"SHOW GRANTS":               {"GRANT creator, dropper TO dev"},
				"SHOW GRANTS FOR `creator`": {"GRANT CREATE TABLE, INSERT, SELECT ON ptah_dev.* TO creator"},
			},
			enabled:  []string{"creator"},
			defaults: []string{"creator"},
			wantErr: cleanupRefusal + "; the user holds `dropper`, which is not enabled: SET DEFAULT ROLE `creator`, `dropper` " +
				"TO `dev` enables it in every session and keeps the default roles the user has",
		},
		{
			name:    "24.10, DROP on a database named with a star",
			version: "24.10.4.191",
			grants: map[string][]string{
				"SHOW GRANTS": {"GRANT CREATE TABLE ON ptah_dev.* TO dev", "GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON `ptah*`.* TO dev"},
			},
			wantErr: cleanupRefusal,
		},
		{
			name:    "24.10, a revoke on a pattern with a quoted prefix",
			version: "24.10.4.191",
			grants:  map[string][]string{"SHOW GRANTS": {"GRANT DROP ON *.* TO dev", "REVOKE DROP TABLE ON `ptah_`*.* FROM dev"}},
			wantErr: cleanupRefusal,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var shown []string
			server := newGrantsServer(c, printingServer{
				sent: new([]string), version: test.version, dropDenied: true, enabledRoles: test.enabled,
				defaultRoles: test.defaults, user: "dev",
			}, test.grants, &shown)

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
		})
	}
}

// TestSessionGuardValidateSession_FailurePathCleanupGrantsUnread reports, on
// 24.10, a session whose grants the check cannot read: the read fails, and
// the run does not start. A session that cannot name its idle roles on 26.11
// is still refused, without them.
func TestSessionGuardValidateSession_FailurePathCleanupGrantsUnread(t *testing.T) {
	tests := []struct {
		name    string
		version string
		wantErr string
		refused bool
	}{
		{
			name:    "24.10",
			version: "24.10.4.191",
			wantErr: "read what the dev session may drop in database `ptah_dev`: the dev session does not read the rows of SHOW GRANTS",
		},
		{name: "26.11", wantErr: cleanupRefusal, refused: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := printingServer{sent: new([]string), version: test.version, dropDenied: true}

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(errors.Is(err, replay.ErrRefused), qt.Equals, test.refused)
		})
	}
}

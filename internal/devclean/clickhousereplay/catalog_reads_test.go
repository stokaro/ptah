package clickhousereplay_test

import (
	"errors"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// TestSessionGuardValidateSession_HappyPathCatalogReads pins the sessions the
// probe of the read after a run accepts: one that reads both tables, one on a
// server that has no system.view_refreshes, which holds nothing to read, and
// one that may read neither table, for a caller that reads nothing back after
// the run, such as a validation of the history.
func TestSessionGuardValidateSession_HappyPathCatalogReads(t *testing.T) {
	denied := &clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"}
	tests := []struct {
		name  string
		errs  map[string]error
		scope replay.Scope
	}{
		{name: "both tables read", scope: replay.Scope{Database: "ptah_dev"}},
		{
			name:  "a server without system.view_refreshes",
			errs:  map[string]error{"system.view_refreshes": &clickhousedriver.Exception{Code: 60, Message: "Unknown table"}},
			scope: replay.Scope{Database: "ptah_dev"},
		},
		{
			name:  "neither table read, for a run whose result is not read",
			errs:  map[string]error{"system.data_skipping_indices": denied, "system.view_refreshes": denied},
			scope: replay.Scope{Database: "ptah_dev", ResultUnread: true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := printingServer{sent: new([]string), catalogErrs: test.errs}

			err := validateSession(c, server, test.scope)

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestSessionGuardValidateSession_FailurePathCatalogReads pins the refusal of
// a session whose user may not read the system tables the read after a run
// takes skipping indexes and refresh schedules from, before the run creates
// anything, for a run whose result is read. Without it the read reports both
// as uninspected, and a checkpoint refuses only after the run.
func TestSessionGuardValidateSession_FailurePathCatalogReads(t *testing.T) {
	denied := &clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"}
	tests := []struct {
		name    string
		errs    map[string]error
		wantErr string
	}{
		{
			name: "system.data_skipping_indices",
			errs: map[string]error{"system.data_skipping_indices": denied},
			wantErr: "the dev connection's user may not read system.data_skipping_indices \\(code 497\\), from which Ptah " +
				"reads the skipping indexes of what the run creates; a read the server refuses leaves them out of the " +
				"result without an error, so the result would miss them; grant SELECT on system.data_skipping_indices " +
				"to that user",
		},
		{
			name: "both tables",
			errs: map[string]error{"system.data_skipping_indices": denied, "system.view_refreshes": denied},
			wantErr: "the dev connection's user may not read system.data_skipping_indices and system.view_refreshes " +
				"\\(code 497\\), from which Ptah reads the skipping indexes and refresh schedules of what the run " +
				"creates; a read the server refuses leaves them out of the result without an error, so the result " +
				"would miss them; grant SELECT on system.data_skipping_indices and system.view_refreshes to that user",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := printingServer{sent: new([]string), catalogErrs: test.errs}

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
		})
	}
}

// TestSessionGuardValidateSession_FailurePathCatalogReadsUnread reports a
// probe the server fails for another reason: the run does not start, and the
// failure is not a refusal of the session.
func TestSessionGuardValidateSession_FailurePathCatalogReadsUnread(t *testing.T) {
	c := qt.New(t)
	server := printingServer{sent: new([]string), catalogErrs: map[string]error{"system.view_refreshes": errors.New("connection reset")}}

	err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.ErrorMatches, "read whether the dev session may read system.view_refreshes: connection reset")
	c.Assert(err, qt.Not(qt.ErrorIs), replay.ErrRefused)
}

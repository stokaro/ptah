package oraclereplay_test

import (
	qt "github.com/frankban/quicktest"
	"testing"

	"ptah.run/internal/devclean/oraclereplay"
	"ptah.run/internal/devclean/replay"
)

func TestAccountScope(t *testing.T) {
	for _, tc := range []struct {
		name, sql        string
		trusted, allowed bool
	}{
		{"table", "CREATE TABLE t(id NUMBER PRIMARY KEY)", false, true},
		{"index", "CREATE UNIQUE INDEX ix ON t(id)", false, true},
		{"change", "ALTER TABLE t MODIFY (id NOT NULL)", false, true},
		{"outside", "DROP TABLE other.t", false, false},
		{"session", "ALTER SESSION SET CURRENT_SCHEMA=other", true, false},
		{"lock", `DROP TABLE "PTAH_LOCKS"`, true, false},
		{"role", "CREATE ROLE app", true, false},
		{"compound", "CREATE TABLE t(id NUMBER); DROP TABLE other.x", false, false},
		{"procedure", "CREATE OR REPLACE PROCEDURE p AS BEGIN NULL; END;", false, false},
		{"trusted procedure", "CREATE OR REPLACE PROCEDURE p AS BEGIN NULL; END;", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			err := oraclereplay.Services()[0].Guard.Validate(tc.sql, replay.Scope{TrustedSQL: tc.trusted})
			if tc.allowed {
				c.Assert(err, qt.IsNil)
			} else {
				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			}
		})
	}
}

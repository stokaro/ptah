package oraclereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/oraclereplay"
	"ptah.run/internal/devclean/replay"
)

func TestAccountScope(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		trusted   bool
		want      error
	}{
		{"table", "CREATE TABLE t(id NUMBER PRIMARY KEY)", false, nil},
		{"index", "CREATE UNIQUE INDEX ix ON t(id)", false, nil},
		{"change", "ALTER TABLE t MODIFY (id NOT NULL)", false, nil},
		{"outside", "DROP TABLE other.t", false, replay.ErrRefused},
		{"session", "ALTER SESSION SET CURRENT_SCHEMA=other", true, replay.ErrRefused},
		{"lock", `DROP TABLE "PTAH_LOCKS"`, true, replay.ErrRefused},
		{"role", "CREATE ROLE app", true, replay.ErrRefused},
		{"compound", "CREATE TABLE t(id NUMBER); DROP TABLE other.x", false, replay.ErrRefused},
		{"procedure", "CREATE OR REPLACE PROCEDURE p AS BEGIN NULL; END;", false, replay.ErrRefused},
		{"trusted procedure", "CREATE OR REPLACE PROCEDURE p AS BEGIN NULL; END;", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			err := oraclereplay.Services()[0].Guard.Validate(tc.sql, replay.Scope{TrustedSQL: tc.trusted})
			c.Assert(err, qt.ErrorIs, tc.want)
		})
	}
}

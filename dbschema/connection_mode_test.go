package dbschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

func TestConnectionModeRefusesBeforeDial(t *testing.T) {
	for _, raw := range []string{
		"sqlserver://127.0.0.1:1?mode=bad",
		"sqlserver://127.0.0.1:1?mode=database&mode=schema",
		"oracle://127.0.0.1:1/service?mode=bad",
		"oracle://127.0.0.1:1/service?mode=database",
	} {
		t.Run(raw, func(t *testing.T) {
			c := qt.New(t)
			_, err := dbschema.ConnectToDatabase(t.Context(), raw)
			c.Assert(err, qt.ErrorMatches, `.*connection mode.*`)
		})
	}
}

package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/yamlschema"
)

func TestTableCheckExpressions(t *testing.T) {
	for _, checks := range []string{"status IN ('a','b')", `["status IN ('a','b')"]`} {
		t.Run(checks, func(t *testing.T) {
			c := qt.New(t)
			db, err := yamlschema.Parse(t.Context(), noOwners, []byte("tables:\n  users:\n    columns:\n      status: {type: TEXT}\n    checks: "+checks+"\n"))
			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables[0].Checks, qt.DeepEquals, []string{"status IN ('a','b')"})
		})
	}
}

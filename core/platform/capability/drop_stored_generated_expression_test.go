package capability_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

func TestResolveStoredGenerationDropCapabilities(t *testing.T) {
	for _, tc := range []struct {
		version string
		want    bool
	}{
		{"PostgreSQL 12.22", false},
		{"PostgreSQL 13.23", true},
		{"PostgreSQL 19.0", true},
	} {
		t.Run(tc.version, func(t *testing.T) {
			c := qt.New(t)
			caps := capability.ForServerVersion(platform.Postgres, tc.version)
			c.Assert(caps.Has(capability.GeneratedColumns), qt.IsTrue)
			c.Assert(caps.Has(capability.DropStoredGeneratedExpression), qt.Equals, tc.want)
		})
	}
}

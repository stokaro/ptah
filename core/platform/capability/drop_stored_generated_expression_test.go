package capability_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

func TestResolveStoredGenerationDropCapabilities(t *testing.T) {
	for _, tc := range []struct {
		version              string
		wantColumn, wantDrop bool
	}{
		{version: "PostgreSQL 11.16"},
		{version: "PostgreSQL 12.22", wantColumn: true},
		{version: "PostgreSQL 13.23", wantColumn: true, wantDrop: true},
		{version: "PostgreSQL 19.0", wantColumn: true, wantDrop: true},
	} {
		t.Run(tc.version, func(t *testing.T) {
			c := qt.New(t)
			caps := capability.ForServerVersion(platform.Postgres, tc.version)
			c.Assert(caps.Has(capability.GeneratedColumns), qt.Equals, tc.wantColumn)
			c.Assert(caps.Has(capability.DropStoredGeneratedExpression), qt.Equals, tc.wantDrop)
		})
	}
}

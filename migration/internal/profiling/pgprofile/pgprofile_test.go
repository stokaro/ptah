package pgprofile_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/internal/profiling"
	"ptah.run/migration/internal/profiling/pgprofile"
)

func TestCheckVersion_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		versionNum int
		version    string
	}{
		{name: "the oldest accepted line", versionNum: 130000, version: "13.0"},
		{name: "a current line", versionNum: 180007, version: "18.7"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := pgprofile.CheckVersion(test.versionNum, test.version)

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestCheckVersion_FailurePath refuses a server older than PostgreSQL 13 by
// the version it runs, as a refusal the runner reports before any case.
func TestCheckVersion_FailurePath(t *testing.T) {
	c := qt.New(t)

	err := pgprofile.CheckVersion(120022, "12.22")

	var refusal *profiling.Refusal
	c.Assert(err, qt.ErrorAs, &refusal)
	c.Assert(err, qt.ErrorMatches, `profiling runs on PostgreSQL 13 and later, and this server runs PostgreSQL 12\.22`)
}

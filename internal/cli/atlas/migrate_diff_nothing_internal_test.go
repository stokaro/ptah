package atlas

// White-box testing required: nothingToWrite has no exported entry of its own,
// and the command that prints it replays a directory on a server.

import (
	"testing"

	"ptah.run/internal/migrationwrite"

	qt "github.com/frankban/quicktest"
)

// TestNothingToWrite keeps a run that left a difference as it is from calling
// the directory synced.
func TestNothingToWrite(t *testing.T) {
	tests := []struct {
		name   string
		result migrationwrite.DiffResult
		want   string
	}{
		{name: "a synced directory", result: migrationwrite.DiffResult{Synced: true},
			want: "The migration directory is synced with the desired state, no changes to be made"},
		{name: "a difference left as it is", result: migrationwrite.DiffResult{NotPlanned: 1},
			want: "No migration file written, but the migration directory is not synced with the desired state: see the warnings above"},
		{name: "a file to write", result: migrationwrite.DiffResult{SQL: "SELECT 1;"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(nothingToWrite(test.result), qt.Equals, test.want)
		})
	}
}

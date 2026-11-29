package atlas_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
)

// Strict mode refuses a PTAH_* variable that a command of the full tree reads,
// whatever command runs. A variable of a native flag whose binding every
// adapter forwarding to it disables is read by no command, so strict mode
// leaves it alone, as it leaves an arbitrary PTAH_* name (stokaro/ptah#6562).
// `migrate down` unbinds PTAH_TARGET on its target, and `migrate drift`
// unbinds PTAH_MIGRATION_LOCK_NAME.
func TestValidateStrictCompatFlagEnvironment_HappyPathLeavesUnreadVariables(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "PTAH_TARGET", value: "2"},
		{name: "PTAH_MIGRATION_LOCK_NAME", value: "other"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(test.name, test.value)

			err := atlas.ValidateStrictCompatFlagEnvironment(atlascompatpolicy.StrictCE())

			c.Assert(err, qt.IsNil)
		})
	}
}

// The control: the variables those commands read in place of the unbound
// ones are still refused, so the variables above pass because nothing reads
// them, not because the check stopped looking.
func TestValidateStrictCompatFlagEnvironment_FailurePathRefusesReadVariables(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		wantErr string
	}{
		{
			name:    "PTAH_TO_VERSION",
			value:   "2",
			wantErr: `PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_TO_VERSION`,
		},
		{
			name:    "PTAH_LOCK_NAME",
			value:   "other",
			wantErr: `PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_LOCK_NAME`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(test.name, test.value)

			err := atlas.ValidateStrictCompatFlagEnvironment(atlascompatpolicy.StrictCE())

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

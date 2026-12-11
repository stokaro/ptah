package migratetests_test

import (
	"bytes"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
)

// TestCompatCommand_TestVerbsRefuseProfiling_FailurePath holds profiling on
// the native surface. The compatibility test verbs build the native commands,
// which declare the profiling flags, so without the refusal every one of them
// would reach the native runner through this surface. The forwarding tests
// beside this one are the control: the same invocations without a profiling
// flag run.
func TestCompatCommand_TestVerbsRefuseProfiling_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name: "migrate test --profile",
			args: []string{"migrate", "test", "--profile"},
			wantErr: `atlas migrate test does not accept native Ptah flag --profile; ` +
				`run ptah migrations test --profile`,
		},
		{
			name: "migrate test with a limit",
			args: []string{"migrate", "test", "--profile-fail-on-rewrite"},
			wantErr: `atlas migrate test does not accept native Ptah flag --profile-fail-on-rewrite; ` +
				`run ptah migrations test --profile --profile-fail-on-rewrite`,
		},
		{
			name: "migrate test with an inline value",
			args: []string{"migrate", "test", "--profile-max-blocking=0"},
			wantErr: `atlas migrate test does not accept native Ptah flag --profile-max-blocking; ` +
				`run ptah migrations test --profile --profile-max-blocking`,
		},
		{
			name: "migrate test with the interval",
			args: []string{"migrate", "test", "--profile-interval", "1s"},
			wantErr: `atlas migrate test does not accept native Ptah flag --profile-interval; ` +
				`run ptah migrations test --profile --profile-interval`,
		},
		{
			name: "schema test --profile",
			args: []string{"schema", "test", "--profile"},
			wantErr: `atlas schema test does not accept native Ptah flag --profile; ` +
				`run ptah schema test --profile`,
		},
		{
			name: "schema test with the storage limit",
			args: []string{"schema", "test", "--profile-fail-on-storage-change"},
			wantErr: `atlas schema test does not accept native Ptah flag --profile-fail-on-storage-change; ` +
				`run ptah schema test --profile --profile-fail-on-storage-change`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			cmd := atlas.NewCompatCommand("atlas")
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs(append(test.args, "--dev-url", "sqlite://"+filepath.Join(t.TempDir(), "dev.db")))

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

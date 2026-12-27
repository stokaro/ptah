package compare

// White-box testing required: which dev database a run asks is decided before
// anything connects, and the command shows it only against a live server.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/urlname"
)

// The flag names the dev database of a run, and the project file does where
// the flag is absent. Only the flag's is opened when no probe needs it, since
// the project's names a database for every command.
func TestEffectiveDevDatabase(t *testing.T) {
	const flagURL, projectURL = "oracle://flag/x", "oracle://project/x"
	tests := []struct {
		name string
		args []string
		want devDatabase
	}{
		{name: "the project file", want: devDatabase{url: projectURL, source: urlname.ProjectDev()}},
		{name: "the flag", args: []string{"--dev-url", flagURL}, want: devDatabase{url: flagURL, source: urlname.Flag("--dev-url"), checkUnused: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			cmd := &cobra.Command{}
			flag := cmd.Flags().String(devURLFlag, "", "")
			c.Assert(cmd.ParseFlags(test.args), qt.IsNil)

			got := effectiveDevDatabase(cmd, *flag, projectconfig.Config{DevURL: projectURL})

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

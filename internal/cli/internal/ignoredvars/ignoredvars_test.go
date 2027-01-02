package ignoredvars_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/ignoredvars"
)

// run executes `tool NAME` of a tree with one command for each flag, and returns
// what it wrote to standard error.
func run(c *qt.C, name string) string {
	c.Helper()
	root := &cobra.Command{Use: "tool"}
	for _, flag := range []string{"format", "output", "other"} {
		child := &cobra.Command{Use: flag, RunE: func(*cobra.Command, []string) error { return nil }}
		child.Flags().String(flag, "", "")
		root.AddCommand(child)
	}
	ignoredvars.Install(root, ignoredvars.Format, ignoredvars.Output)
	var stderr bytes.Buffer
	root.SetErr(&stderr)
	root.SetArgs([]string{name})
	c.Assert(root.Execute(), qt.IsNil)
	return stderr.String()
}

func TestInstall(t *testing.T) {
	for _, test := range []struct{ name, command, want string }{
		{"two variables of one flag, one of them empty", "format", "note: ignored PTAH_FORMAT, PTAH_REPORT: no environment variable chooses an output format; use --format.\n"},
		{"the variable of another flag", "output", "note: ignored PTAH_OUT: the variable of --output is PTAH_OUTPUT.\n"},
		{"a command without such a flag", "other", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv("PTAH_REPORT", "json")
			t.Setenv("PTAH_FORMAT", "")
			t.Setenv("PTAH_OUT", "f.json")
			c.Assert(run(c, test.command), qt.Equals, test.want)
		})
	}
}

func TestInstall_NothingSet(t *testing.T) {
	c := qt.New(t)
	c.Assert(run(c, "format"), qt.Equals, "")
}

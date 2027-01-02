package root_test

import (
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/internal/cli/root"
)

// agreedFlagNames are the names a native command gives to what several commands
// take. other matches the names the same thing has elsewhere, which a new
// command could bring in.
var agreedFlagNames = []struct {
	name  string
	other *regexp.Regexp
	// commands is a floor under the commands that have the flag, so the test
	// cannot pass over a tree it did not read.
	commands int
}{
	{name: "seeds-dir", other: regexp.MustCompile(`^seeds?(-?(dir|directory|path))?$`), commands: 3},
	{name: "output", other: regexp.MustCompile(`^(out|output|dest|destination)(-?(dir|directory|file|path))?$`), commands: 8},
}

// walkNative calls visit for every native command with its path below the root.
func walkNative(visit func(path string, cmd *cobra.Command)) {
	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		visit(strings.TrimPrefix(cmd.CommandPath(), "ptah "), cmd)
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(root.NewRootCommand())
}

// One thing has one flag name on every native command, and so one variable.
func TestNativeFlagsHaveTheAgreedNames(t *testing.T) {
	for _, agreed := range agreedFlagNames {
		t.Run(agreed.name, func(t *testing.T) {
			c := qt.New(t)
			found := 0
			walkNative(func(path string, cmd *cobra.Command) {
				cmd.LocalFlags().VisitAll(func(flag *pflag.Flag) {
					if !agreed.other.MatchString(flag.Name) {
						return
					}
					found++
					c.Check(flag.Name, qt.Equals, agreed.name, qt.Commentf("ptah %s", path))
				})
			})
			c.Assert(found >= agreed.commands, qt.IsTrue, qt.Commentf("%d commands", found))
		})
	}
}

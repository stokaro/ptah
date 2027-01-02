package root_test

import (
	"regexp"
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
	{name: "format", other: regexp.MustCompile(`^(format|json|yaml|html|report|(output|report|result)-?format|as-json)$`), commands: 50},
	{name: "output", other: regexp.MustCompile(`^(out|output|dest|destination)(-?(dir|directory|file|path))?$`), commands: 8},
}

// nativeFlag is a flag of a command, with the path of the command below the root.
type nativeFlag struct {
	command string
	flag    *pflag.Flag
}

// nativeFlags returns the flags of every native command whose name matches.
func nativeFlags(name *regexp.Regexp) []nativeFlag {
	var found []nativeFlag
	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		cmd.LocalFlags().VisitAll(func(flag *pflag.Flag) {
			if name.MatchString(flag.Name) {
				found = append(found, nativeFlag{command: cmd.CommandPath(), flag: flag})
			}
		})
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(root.NewRootCommand())
	return found
}

// One thing has one flag name on every native command, and so one variable.
func TestNativeFlagsHaveTheAgreedNames(t *testing.T) {
	for _, agreed := range agreedFlagNames {
		t.Run(agreed.name, func(t *testing.T) {
			c := qt.New(t)

			found := nativeFlags(agreed.other)

			c.Assert(len(found) >= agreed.commands, qt.IsTrue, qt.Commentf("%d commands", len(found)))
			for _, one := range found {
				c.Check(one.flag.Name, qt.Equals, agreed.name, qt.Commentf("%s", one.command))
			}
		})
	}
}

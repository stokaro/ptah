package root_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/root"
)

// commandsWithoutArguments returns the path of every command that runs and
// whose usage line names no argument.
func commandsWithoutArguments() [][]string {
	var paths [][]string
	var visit func(cmd *cobra.Command, path []string)
	visit = func(cmd *cobra.Command, path []string) {
		if cmd.Runnable() && !cmd.HasSubCommands() && cmd.Use == cmd.Name() {
			paths = append(paths, path)
		}
		for _, child := range cmd.Commands() {
			visit(child, append(append([]string(nil), path...), child.Name()))
		}
	}
	visit(root.NewRootCommand(), nil)
	return paths
}

// TestCommandsWithoutArgumentsRefuseAStrayOne reads the rule off the built
// tree, so a command added later cannot miss it. A value that is accepted and
// ignored, such as a database URL without --db-url, leaves the command reading
// something else than the caller named.
func TestCommandsWithoutArgumentsRefuseAStrayOne(t *testing.T) {
	c := qt.New(t)
	paths := commandsWithoutArguments()
	c.Assert(len(paths) > 70, qt.IsTrue, qt.Commentf("the walk found %d commands", len(paths)))
	for _, path := range paths {
		t.Run(qt.Commentf("%v", path).String(), func(t *testing.T) {
			c := qt.New(t)

			output, err := runNativeRoot(c, append(append([]string(nil), path...), "stray")...)

			c.Assert(err, qt.ErrorMatches, `.*"stray".*`)
			c.Assert(exitcode.Code(err, 1), qt.Equals, 2)
			c.Assert(output, qt.Contains, `"stray"`)
		})
	}
}

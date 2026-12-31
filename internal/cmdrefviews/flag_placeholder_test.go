package cmdrefviews_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/cmdrefviews"
)

// spacedPlaceholders lists the flags of tree whose help shows a value name with
// a space in it. pflag takes the first backquoted text of a usage string as that
// name, so a command written in backquotes there is printed as a type.
func spacedPlaceholders(cmd *cobra.Command) []string {
	var found []string
	cmd.LocalFlags().VisitAll(func(flag *pflag.Flag) {
		if name, _ := pflag.UnquoteUsage(flag); strings.Contains(name, " ") {
			found = append(found, cmd.CommandPath()+" --"+flag.Name+" "+name)
		}
	})
	for _, child := range cmd.Commands() {
		found = append(found, spacedPlaceholders(child)...)
	}
	return found
}

func TestNoFlagShowsACommandAsItsValue(t *testing.T) {
	trees := map[string]*cobra.Command{
		"native": root.NewRootCommand(),
		"compat": cmdrefviews.Compat(atlascompatpolicy.Full()),
	}
	for name, tree := range trees {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(spacedPlaceholders(tree), qt.HasLen, 0)
		})
	}
}

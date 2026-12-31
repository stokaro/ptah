package cmdrefviews_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/envbool"

	// The import registers the variables each package declares: the command
	// trees reach every one of them.
	_ "ptah.run/internal/cmdrefviews"
)

// gatedVariables is every registered variable that adds behavior the Atlas
// community CLI does not have.
func gatedVariables() []string {
	var names []string
	for _, variable := range envbool.Registered() {
		if variable.Class() == envbool.Gated {
			names = append(names, variable.Name())
		}
	}
	return names
}

// TestExtensionVariablesPageListsEveryGatedVariable holds the inventory to the
// registry. Strict compatibility mode refuses each gated variable, so an operator
// who prepares for it reads the page as the complete list.
func TestExtensionVariablesPageListsEveryGatedVariable(t *testing.T) {
	c := qt.New(t)
	page, err := os.ReadFile(filepath.Join("..", "..",
		"docs", "site", "src", "content", "docs", "reference", "extension-variables.md"))
	c.Assert(err, qt.IsNil)
	names := gatedVariables()
	c.Assert(len(names) > 20, qt.IsTrue)

	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(string(page), qt.Contains, "| [`"+name+"`](#")
			c.Assert(string(page), qt.Contains, "\n## `"+name+"`\n")
		})
	}
}

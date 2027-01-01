package cmdrefviews_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cmdrefviews"
)

// documentedCommands returns the commands of the list of names that the Atlas
// documentation holds, with the status the list gives them.
func documentedCommands(c *qt.C) map[string]string {
	c.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "scripts", "data", "atlas-documented-names.json"))
	c.Assert(err, qt.IsNil)
	var list struct {
		Commands map[string]struct {
			Status string `json:"status"`
		} `json:"commands"`
	}
	c.Assert(json.Unmarshal(raw, &list), qt.IsNil)
	statuses := make(map[string]string, len(list.Commands))
	for name, command := range list.Commands {
		statuses[name] = command.Status
	}
	return statuses
}

// has reports whether a tree runs a command. Some names are registered only to
// refuse: a command that the strict mode leaves out has no description, and the
// description of one that Ptah does not implement says so.
func has(tree *cobra.Command, name string) bool {
	found, rest, err := tree.Find(strings.Fields(name))
	return err == nil && len(rest) == 0 && found.Short != "" && !strings.Contains(found.Long+found.Short, "not implemented by Ptah")
}

// A list that calls a command supported does not make it so. The two trees of
// ptah-compat decide: the strict one holds what the community binary has, and
// the default one, with the commands that a variable turns on, what Ptah adds.
func TestDocumentedAtlasCommandsHaveTheirStatus(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_ATLAS_MIGRATE_DRIFT", "1")
	t.Setenv("PTAH_ATLAS_SECURITY_SCAN", "1")
	strict := cmdrefviews.Compat(atlascompatpolicy.StrictCE())
	full := cmdrefviews.Compat(atlascompatpolicy.Full())
	// community, then supported by the default tree.
	want := map[string][2]bool{
		"community": {true, true},
		"supported": {false, true},
		"partial":   {false, true},
		"planned":   {false, false},
		"declined":  {false, false},
	}
	commands := documentedCommands(c)
	c.Assert(len(commands) >= 60, qt.IsTrue, qt.Commentf("the list holds %d commands", len(commands)))

	for name, status := range commands {
		c.Check([2]bool{has(strict, name), has(full, name)}, qt.Equals, want[status], qt.Commentf("%s is %s", name, status))
	}
}

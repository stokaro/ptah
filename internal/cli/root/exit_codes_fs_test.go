package root_test

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
)

// exitCodeRow is a row of the native command table: the command in a code span
// in the first cell.
var exitCodeRow = regexp.MustCompile("(?m)^\\| `ptah ([a-z -]+)` \\|")

// TestTheExitCodeReferenceListsEveryNativeCommand holds the published table to
// the command tree both ways, so a command cannot ship without a row that says
// whether it uses exit code 1, and the page cannot describe a command that does
// not exist. The site page repeats the table, and check-exit-codes.mjs holds
// the two copies together.
func TestTheExitCodeReferenceListsEveryNativeCommand(t *testing.T) {
	c := qt.New(t)
	page, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "exit_codes.md"))
	c.Assert(err, qt.IsNil)
	_, section, found := strings.Cut(string(page), "\n## Native Commands\n")
	c.Assert(found, qt.IsTrue)
	section, _, _ = strings.Cut(section, "\n## ")

	var documented []string
	for _, match := range exitCodeRow.FindAllStringSubmatch(section, -1) {
		documented = append(documented, match[1])
	}
	slices.Sort(documented)

	// Every other command that has subcommands only prints its help.
	commands := []string{"assist"}
	for path := range nativeLeafCommands(root.NewRootCommand()) {
		commands = append(commands, path)
	}
	slices.Sort(commands)

	c.Assert(documented, qt.DeepEquals, commands)
}

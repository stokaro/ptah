package importer_test

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/importer"
)

// toolRow is a row of the supported tools table.
var toolRow = regexp.MustCompile(`(?m)^\| ([A-Za-z-]+) \| \*\*Supported\*\* \|`)

// TestTheImportGuideListsEverySupportedTool holds the table of the import guide
// to the parsers both ways, so a source tool cannot be added without a row.
func TestTheImportGuideListsEverySupportedTool(t *testing.T) {
	c := qt.New(t)
	guide, err := os.ReadFile(filepath.Join("..", "..", "docs", "migrations-import.md"))
	c.Assert(err, qt.IsNil)
	_, section, found := strings.Cut(string(guide), "\n## Supported tools\n")
	c.Assert(found, qt.IsTrue)
	section, _, _ = strings.Cut(section, "\n## ")

	var documented []string
	for _, match := range toolRow.FindAllStringSubmatch(section, -1) {
		documented = append(documented, strings.ToLower(match[1]))
	}
	slices.Sort(documented)

	c.Assert(documented, qt.DeepEquals, slices.Sorted(slices.Values(importer.SupportedTools())))
}

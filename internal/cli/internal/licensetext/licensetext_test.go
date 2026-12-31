package licensetext_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/licensetext"
)

// copyrightLines returns the lines of text that name a copyright holder.
func copyrightLines(text string) []string {
	var found []string
	for line := range strings.Lines(text) {
		if line = strings.TrimSpace(line); strings.HasPrefix(line, "Copyright (c)") {
			found = append(found, line)
		}
	}
	return found
}

// TestWrite_NamesTheHoldersOfTheLicenseFile compares the notice with the root
// LICENSE, so a holder added to one is missed in the other only until this runs.
func TestWrite_NamesTheHoldersOfTheLicenseFile(t *testing.T) {
	c := qt.New(t)
	license, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "LICENSE"))
	c.Assert(err, qt.IsNil)
	want := copyrightLines(string(license))
	c.Assert(len(want) > 0, qt.IsTrue)

	var out bytes.Buffer
	licensetext.Write(&out)

	c.Assert(copyrightLines(out.String()), qt.DeepEquals, want)
}

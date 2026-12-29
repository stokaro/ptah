//go:build unix

package atlasprojectpath_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasprojectpath"
)

// Windows reserves question marks in filenames.
func TestHCLProjectQuestionMark(t *testing.T) {
	c := qt.New(t)
	dir := filepath.Join(t.TempDir(), "p?q")
	c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
	resolved, err := atlasprojectpath.SchemaFileURL("file://schema.sql", dir)
	c.Assert(err, qt.IsNil)
	c.Assert(resolved, qt.Contains, "p%3Fq/schema.sql")
}

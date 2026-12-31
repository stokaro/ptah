package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaFmt_NamesTheFilesItRewroteBeforeAnError expects the rewritten file
// on standard output and the error after it: the file is changed on disk, and
// nothing else tells the user.
func TestSchemaFmt_NamesTheFilesItRewroteBeforeAnError(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	rewritten := filepath.Join(dir, "a.hcl")
	c.Assert(os.WriteFile(rewritten, []byte("schema   \"a\" {\n}\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "b.hcl"), []byte("schema \"a\" {\n"), 0o600), qt.IsNil)

	stdout, stderr, code := runCompat(c, "schema", "fmt", dir)

	c.Assert(code, qt.Equals, 1)
	c.Assert(stdout, qt.Equals, rewritten+"\n")
	c.Assert(stderr, qt.Contains, "Unclosed configuration block")
	content, err := os.ReadFile(rewritten)
	c.Assert(err, qt.IsNil)
	c.Assert(string(content), qt.Equals, "schema \"a\" {\n}\n")
}

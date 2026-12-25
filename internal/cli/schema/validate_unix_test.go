//go:build unix

package schema_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaValidateUnreadableSourceExitsTwo holds a source that exists and
// cannot be read: the YAML and HCL readers surface the read as a *fs.PathError
// that the loader marks unreadable, so the run ends with exit 2 instead of
// reporting a schema finding. Windows does not deny a read by mode bits, so
// the case exists on Unix only.
func TestSchemaValidateUnreadableSourceExitsTwo(t *testing.T) {
	rows := []struct {
		name string
		file string
	}{
		{name: "yaml", file: "schema.yaml"},
		{name: "hcl", file: "schema.hcl"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(t.TempDir(), row.file)
			c.Assert(os.WriteFile(path, []byte("tables: {}\n"), 0o000), qt.IsNil)

			out, code := validateExitCode(c, "--schema-file", path, "--dialect", "postgres")

			c.Assert(code, qt.Equals, 2)
			c.Assert(out, qt.Contains, "error: error parsing schema file:")
			c.Assert(out, qt.Contains, "permission denied")
			c.Assert(out, qt.Not(qt.Contains), "structural problem")
		})
	}
}

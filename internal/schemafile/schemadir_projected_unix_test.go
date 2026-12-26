//go:build unix

package schemafile_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
)

func TestLoadPath_HappyPathReadsProjectedSchemaDirectory(t *testing.T) {
	tests := []struct {
		name string
		file string
		body string
	}{
		{
			name: "sql",
			file: "schema.sql",
			body: "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
		},
		{
			name: "hcl",
			file: "schema.hcl",
			body: "schema \"main\" {}\ntable \"users\" {\n  schema = schema.main\n  column \"id\" {\n    type = int\n  }\n}\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			const generation = "..2026_12_25_00_00_00.123"
			const stale = "..2026_12_24_00_00_00.456"
			dir := writeSchemaDir(c, map[string]string{
				filepath.Join(generation, test.file): test.body,
				filepath.Join(stale, test.file):      "this file belongs to an old volume generation",
			})
			c.Assert(os.Symlink(generation, filepath.Join(dir, "..data")), qt.IsNil)
			c.Assert(os.Symlink(filepath.Join("..data", test.file), filepath.Join(dir, test.file)), qt.IsNil)
			runtime := builtintest.Runtime()

			db, err := schemafile.LoadPath(t.Context(), dir, schemafile.Options{
				Dialect: "sqlite", SQL: runtime.SQL(), HCL: runtime.HCL(),
			})

			c.Assert(err, qt.IsNil)
			c.Assert(tableNames(db), qt.DeepEquals, []string{"users"})
		})
	}
}

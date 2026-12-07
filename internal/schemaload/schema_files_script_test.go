package schemaload_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemaload"
)

// writeSchemaFiles writes each file under dir, its name relative to dir, and
// returns their paths in the order given.
func writeSchemaFiles(c *qt.C, dir string, files [][2]string) []string {
	c.Helper()
	paths := make([]string, 0, len(files))
	for _, file := range files {
		path := filepath.Join(dir, file[0])
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o750), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(file[1]), 0o600), qt.IsNil)
		paths = append(paths, path)
	}
	return paths
}

// The SQL schema files of one load are one script run in the order they are
// named, as the files of a schema directory are, so a later file changes what
// an earlier one declared. Read one by one, the second file starts from
// nothing and refuses the ALTER TABLE.
func TestLoad_SchemaFilesAreOneScript_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		files       [][2]string
		sources     []string
		wantColumns int
	}{
		{
			name:        "two files",
			files:       [][2]string{{"a.sql", "CREATE TABLE t (a INTEGER);\n"}, {"b.sql", "ALTER TABLE t ADD COLUMN b INTEGER;\n"}},
			sources:     []string{"a.sql", "b.sql"},
			wantColumns: 2,
		},
		{
			name:        "a file and a directory",
			files:       [][2]string{{"a.sql", "CREATE TABLE t (a INTEGER);\n"}, {"dir/1.sql", "ALTER TABLE t ADD COLUMN b INTEGER;\n"}},
			sources:     []string{"a.sql", "dir"},
			wantColumns: 2,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			writeSchemaFiles(c, dir, test.files)
			sources := make([]string, 0, len(test.sources))
			for _, source := range test.sources {
				sources = append(sources, filepath.Join(dir, source))
			}

			result, err := schemaload.Load(schemaload.Options{Owners: builtintest.Runtime(), SchemaFiles: sources, Dialect: "sqlite"})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Tables, qt.HasLen, 1)
			c.Assert(result.Fields, qt.HasLen, test.wantColumns)
		})
	}
}

// A name an earlier file takes is taken for the later ones. Measured on
// sqlite3 3.54, a view T after a table t answers "there is already a table
// named T", whether the two statements are in one script or in two run one
// after the other.
func TestLoad_SchemaFilesAreOneScript_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		files   [][2]string
		sources []string
	}{
		{
			name:    "two files",
			files:   [][2]string{{"a.sql", "CREATE TABLE t (a INTEGER);\n"}, {"b.sql", "CREATE VIEW T AS SELECT 1 AS x;\n"}},
			sources: []string{"a.sql", "b.sql"},
		},
		{
			name:    "a file and a directory",
			files:   [][2]string{{"a.sql", "CREATE TABLE t (a INTEGER);\n"}, {"dir/1.sql", "CREATE VIEW T AS SELECT 1 AS x;\n"}},
			sources: []string{"a.sql", "dir"},
		},
		{
			name:    "a directory and a file",
			files:   [][2]string{{"dir/1.sql", "CREATE TABLE t (a INTEGER);\n"}, {"b.sql", "CREATE VIEW T AS SELECT 1 AS x;\n"}},
			sources: []string{"dir", "b.sql"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			writeSchemaFiles(c, dir, test.files)
			sources := make([]string, 0, len(test.sources))
			for _, source := range test.sources {
				sources = append(sources, filepath.Join(dir, source))
			}

			result, err := schemaload.Load(schemaload.Options{Owners: builtintest.Runtime(), SchemaFiles: sources, Dialect: "sqlite"})

			c.Assert(err, qt.ErrorMatches, `(?s)error parsing schema file: read SQL schema file .*: a name the file declares is already in use: `+
				`view "T" in schema "main" takes the name of table "t", and the server refuses the second declaration`)
			c.Assert(result, qt.IsNil)
		})
	}
}

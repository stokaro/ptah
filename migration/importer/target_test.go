package importer_test

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratesum"
	"ptah.run/migration/importer"
	"ptah.run/migration/migrationfile"
)

// writeTarget fills a new output directory with files, hashed into ptah.sum.
func writeTarget(c *qt.C, files map[string]string) string {
	c.Helper()
	dir := c.TempDir()
	for name, content := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	_, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatPtah)
	c.Assert(err, qt.IsNil)
	return dir
}

// readTarget returns the files of dir with their content.
func readTarget(c *qt.C, dir string) map[string]string {
	c.Helper()
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	files := make(map[string]string, len(entries))
	for _, entry := range entries {
		content, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		c.Assert(err, qt.IsNil)
		files[entry.Name()] = string(content)
	}
	return files
}

func oldPair() map[string]string {
	return map[string]string{
		"0000000001_old.up.sql":   "CREATE TABLE old (id int);\n",
		"0000000001_old.down.sql": "DROP TABLE old;\n",
	}
}

func laterSource() fstest.MapFS {
	return fstest.MapFS{"V2__new.sql": {Data: []byte("CREATE TABLE new (id int);\n")}}
}

// An import writes ptah.sum over everything in the output directory, so a file
// changed since the last hash would come out verified. It is refused by name,
// and the directory stays as it was. A dry run gives the same answer.
func TestImport_TargetThatDoesNotMatchItsSum_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		file    string
		content string
		wantErr string
	}{
		{
			name:    "a changed migration",
			file:    "0000000001_old.up.sql",
			content: "CREATE TABLE old (id int);\nCREATE TABLE sneaked (id int);\n",
			wantErr: `(?s)refusing to import into .*, because writing ptah\.sum again would hide this:\n` +
				`migration directory does not match ptah\.sum:\n  changed: 0000000001_old\.up\.sql`,
		},
		{
			name:    "an added migration",
			file:    "0000000009_late.up.sql",
			content: "CREATE TABLE late (id int);\n",
			wantErr: `(?s)refusing to import into .*\n  added \(not in ptah\.sum\): 0000000009_late\.up\.sql`,
		},
		{
			name:    "a sum file that does not parse",
			file:    "ptah.sum",
			content: "not a sum file\n",
			wantErr: `verify output directory .*: failed to parse ptah\.sum: .*`,
		},
		{
			name:    "an empty sum file",
			file:    "ptah.sum",
			content: "",
			wantErr: `verify output directory .*: failed to parse ptah\.sum: empty or missing directory hash line`,
		},
	}
	for _, test := range tests {
		for _, dryRun := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, dry run %t", test.name, dryRun), func(t *testing.T) {
				c := qt.New(t)
				out := writeTarget(c, oldPair())
				c.Assert(os.WriteFile(filepath.Join(out, test.file), []byte(test.content), 0o600), qt.IsNil)
				before := readTarget(c, out)

				result, err := importer.Import(c.Context(), laterSource(), nil, out, importer.Options{DryRun: dryRun})

				c.Assert(err, qt.ErrorMatches, test.wantErr)
				c.Assert(result, qt.IsNil)
				c.Assert(readTarget(c, out), qt.DeepEquals, before)
			})
		}
	}
}

// A checkout on Windows may write the sum file with CRLF. Every reader of the file
// takes those line ends, and so does the import.
func TestImport_TargetWithASumInCRLF_HappyPath(t *testing.T) {
	c := qt.New(t)
	out := writeTarget(c, oldPair())
	sum := filepath.Join(out, "ptah.sum")
	content, err := os.ReadFile(sum)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(sum, bytes.ReplaceAll(content, []byte("\n"), []byte("\r\n")), 0o600), qt.IsNil)

	result, err := importer.Import(c.Context(), laterSource(), nil, out, importer.Options{})

	c.Assert(err, qt.IsNil)
	c.Assert(result.SumFile, qt.Equals, "ptah.sum")
}

// A directory that matches its ptah.sum takes the import, and its new sum covers
// both parts.
func TestImport_TargetThatMatchesItsSum_HappyPath(t *testing.T) {
	c := qt.New(t)
	out := writeTarget(c, oldPair())

	_, err := importer.Import(c.Context(), laterSource(), nil, out, importer.Options{})

	c.Assert(err, qt.IsNil)
	c.Assert(slices.Sorted(maps.Keys(readTarget(c, out))), qt.DeepEquals, []string{
		"0000000001_old.down.sql", "0000000001_old.up.sql",
		"0000000002_new.down.sql", "0000000002_new.up.sql", "ptah.sum",
	})
	verified, err := migratesum.VerifyDirWithFormat(out, migrationfile.DirFormatPtah)
	c.Assert(err, qt.IsNil)
	c.Assert(verified.OK(), qt.IsTrue)
}

// Without a ptah.sum nothing says that a file changed.
func TestImport_TargetWithoutASum_HappyPath(t *testing.T) {
	c := qt.New(t)
	out := writeTarget(c, oldPair())
	c.Assert(os.Remove(filepath.Join(out, "ptah.sum")), qt.IsNil)

	result, err := importer.Import(c.Context(), laterSource(), nil, out, importer.Options{})

	c.Assert(err, qt.IsNil)
	c.Assert(result.SumFile, qt.Equals, "ptah.sum")
}

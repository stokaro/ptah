package schema_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/schema"
)

const messyHCL = "schema   \"main\" {\n}\n"

func TestSchemaFmtRewritesFileAndPrintsIt(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "schema.hcl")
	c.Assert(os.WriteFile(path, []byte(messyHCL), 0o600), qt.IsNil)

	out, err := runSchema("", "fmt", path)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, path)
	formatted, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	c.Assert(string(formatted), qt.Equals, "schema \"main\" {\n}\n")
}

func TestSchemaFmtCheckReportsWithoutRewriting(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "schema.hcl")
	c.Assert(os.WriteFile(path, []byte(messyHCL), 0o600), qt.IsNil)

	out, err := runSchema("", "fmt", "--check", path)

	c.Assert(err, qt.ErrorMatches, `1 file\(s\) are not canonically formatted; .*`, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, path)
	content, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	c.Assert(string(content), qt.Equals, messyHCL)
}

func TestSchemaFmtCheckPassesOnCanonicalFiles(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "schema.hcl")
	c.Assert(os.WriteFile(path, []byte("schema \"main\" {\n}\n"), 0o600), qt.IsNil)

	out, err := runSchema("", "fmt", "--check", dir)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Equals, "")
}

// TestSchemaFmtNamesTheFilesItFoundBeforeAnError puts a broken file behind two
// it can format, in one directory and as arguments of their own. The files
// before the error are rewritten by then, or reported by --check.
func TestSchemaFmtNamesTheFilesItFoundBeforeAnError(t *testing.T) {
	tests := []struct {
		name  string
		flags []string
		// paths are the arguments, below the test directory, and want the
		// content the first file has afterward.
		paths []string
		want  string
	}{
		{name: "a directory", paths: []string{"."}, want: "schema \"main\" {\n}\n"},
		{name: "separate arguments", paths: []string{"a.hcl", "b.hcl", "c.hcl", "d.hcl"}, want: "schema \"main\" {\n}\n"},
		{name: "check", flags: []string{"--check"}, paths: []string{"."}, want: messyHCL},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			for name, content := range map[string]string{
				"a.hcl": messyHCL, "b.hcl": messyHCL, "c.hcl": "schema \"broken\" {\n", "d.hcl": messyHCL,
			} {
				c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
			}
			args := append([]string{"fmt"}, test.flags...)
			for _, path := range test.paths {
				args = append(args, filepath.Join(dir, path))
			}
			cmd := schema.NewSchemaCommand()
			var stdout, stderr bytes.Buffer
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			cmd.SetArgs(args)

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches, `(?s).*c\.hcl:1.*Unclosed configuration block.*`)
			c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
			c.Assert(stdout.String(), qt.Equals, filepath.Join(dir, "a.hcl")+"\n"+filepath.Join(dir, "b.hcl")+"\n")
			c.Assert(stderr.String(), qt.Contains, "Unclosed configuration block")
			first, err := os.ReadFile(filepath.Join(dir, "a.hcl"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(first), qt.Equals, test.want)
		})
	}
}

package schema_test

import (
	"io"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/schema"
)

// writeSchemaSQL writes a schema file for an export to read.
func writeSchemaSQL(c *qt.C, body string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	return path
}

// TestSchemaExportRefusesAFlagTheTargetDoesNotUse gives each target the flags
// that would change what its file holds if it used them.
func TestSchemaExportRefusesAFlagTheTargetDoesNotUse(t *testing.T) {
	const (
		tables = "openapi-v3, graphql, protobuf, markdown, html, or dbml"
		policy = "openapi-v3, graphql, or protobuf"
	)
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "field policy, dbml", args: []string{"--to", "dbml", "--api-field-policy", "allowlist"}, want: "--api-field-policy is only supported with --to " + policy},
		{name: "field policy, markdown", args: []string{"--to", "markdown", "--api-field-policy", "allowlist"}, want: "--api-field-policy is only supported with --to " + policy},
		{name: "field policy, html", args: []string{"--to", "html", "--api-field-policy", "allowlist"}, want: "--api-field-policy is only supported with --to " + policy},
		{name: "field policy, hcl", args: []string{"--to", "hcl", "--api-field-policy", "allowlist"}, want: "--api-field-policy is only supported with --to " + policy},
		{name: "unknown field policy, hcl", args: []string{"--to", "hcl", "--api-field-policy", "garbage"}, want: "--api-field-policy is only supported with --to " + policy},
		{name: "unknown field policy, graphql", args: []string{"--to", "graphql", "--api-field-policy", "garbage"}, want: `--api-field-policy: unknown API field policy "garbage": valid values are all, allowlist`},
		{name: "included tables, hcl", args: []string{"--to", "hcl", "--include-tables", "users"}, want: "--include-tables is only supported with --to " + tables},
		{name: "excluded tables, hcl", args: []string{"--to", "hcl", "--exclude-tables", "users"}, want: "--exclude-tables is only supported with --to " + tables},
		{name: "operations, dbml", args: []string{"--to", "dbml", "--graphql-operations", "list"}, want: "--graphql-operations is only supported with --to graphql"},
		{name: "cleanup, html", args: []string{"--to", "html", "--cleanup-go-annotations"}, want: "--cleanup-go-annotations is only supported with --to hcl"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeDBMLModel(c)
			outPath := filepath.Join(dir, "out.txt")

			stdout, stderr, err := runSchemaExport(append([]string{"--root-dir", dir, "--output", outPath}, test.args...)...)

			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
			c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
			c.Assert(stderr, qt.Contains, "error: "+test.want+"\n")
			c.Assert(stdout, qt.Equals, "")
			_, statErr := os.Stat(outPath)
			c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// TestSchemaExportNamesTheFirstUnusedFlagOnEveryRun repeats a run that gives
// many flags of one other target, so an answer that depends on map order shows.
func TestSchemaExportNamesTheFirstUnusedFlagOnEveryRun(t *testing.T) {
	c := qt.New(t)
	dir := writeDBMLModel(c)
	for range 20 {
		_, _, err := runSchemaExport("--to", "graphql", "--root-dir", dir,
			"--proto-comments", "all", "--proto-split", "table", "--proto-type-removal", "drop",
			"--go-package", "x/y", "--proto-package", "a.v1")

		c.Assert(err, qt.ErrorMatches, "--proto-package is only supported with --to protobuf")
	}
}

func TestSchemaExportNamesTheVariableOfAnUnusedFlag(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_API_FIELD_POLICY", "allowlist")
	dir := writeDBMLModel(c)

	cmd := schema.NewSchemaCommand()
	cmdflags.InstallEnvBinding("PTAH", cmd)
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"export", "--to", "dbml", "--root-dir", dir})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches,
		"PTAH_API_FIELD_POLICY: --api-field-policy is only supported with --to openapi-v3, graphql, or protobuf")
}

// TestSchemaExportWarnsAboutAnIgnoredTitleOrOpen covers the flags that say
// nothing about what the file holds: the export succeeds, and the caller hears
// that the flag did nothing.
func TestSchemaExportWarnsAboutAnIgnoredTitleOrOpen(t *testing.T) {
	const (
		title = "warning: --title is ignored for --to "
		open  = "warning: --open is ignored for --to "
	)
	tests := []struct {
		target string
		want   string
	}{
		{target: "hcl", want: title + "hcl\n" + open + "hcl\n"},
		{target: "graphql", want: title + "graphql\n" + open + "graphql\n"},
		{target: "dbml", want: title + "dbml\n" + open + "dbml\n"},
		{target: "markdown", want: open + "markdown\n"},
		{target: "openapi-v3", want: open + "openapi-v3\n"},
	}
	for _, test := range tests {
		t.Run(test.target, func(t *testing.T) {
			c := qt.New(t)
			dir := writeDBMLModel(c)
			outPath := filepath.Join(dir, "out.txt")

			_, stderr, err := runSchemaExport("--to", test.target, "--root-dir", dir, "--output", outPath, "--title", "T", "--open")

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(stderr, qt.Equals, test.want)
			_, statErr := os.Stat(outPath)
			c.Assert(statErr, qt.IsNil)
		})
	}
}

// TestSchemaExportAcceptsADefaultValueForEveryTarget passes the defaults of
// the flags of other targets, as a script that shares one set of flags does.
func TestSchemaExportAcceptsADefaultValueForEveryTarget(t *testing.T) {
	c := qt.New(t)
	dir := writeDBMLModel(c)

	stdout, stderr, err := runSchemaExport("--to", "dbml", "--root-dir", dir,
		"--api-field-policy", "all", "--proto-comments", "none", "--proto-split", "none", "--title", "")

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Assert(stderr, qt.Equals, "")
	c.Assert(stdout, qt.Contains, `Table "users" {`)
}

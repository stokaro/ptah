package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// writeTwoProjectFiles writes two project files declaring one env each, so a
// selection that keeps only one of them is visible in the outcome.
func writeTwoProjectFiles(c *qt.C) {
	c.Helper()
	c.Assert(os.WriteFile("first.hcl", []byte("env \"first\" {\n  url = \"sqlite://a.db\"\n}\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("second.hcl", []byte("env \"second\" {\n  url = \"sqlite://b.db\"\n}\n"), 0o600), qt.IsNil)
}

// TestCompatCommand_ConfigSelectingSeveralFiles_FailurePath pins that a project
// selection Ptah cannot honor is refused by name.
//
// The pinned community binary registers `-c/--config` as `strings`:
// comma-separated and repeatable. Ptah reads one project file, and registered as
// a plain string it lost what the author wrote in both spellings. The repeated
// form was the worse half: pflag kept the last silently, so an env declared in
// the first file answered `atlas env "first" not found` and the diagnostic
// blamed a missing env rather than the discarded file (stokaro/ptah#3109).
func TestCompatCommand_ConfigSelectingSeveralFiles_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "forwarded comma separated",
			args:    []string{"migrate", "validate", "--config=file://first.hcl,file://second.hcl"},
			wantErr: `(?s).*--config names 2 files .*and Ptah reads one.*`,
		}, {
			name:    "forwarded repeated hash",
			args:    []string{"migrate", "hash", "-c", "file://first.hcl", "-c=file://second.hcl"},
			wantErr: `(?s).*--config was given more than once, and Ptah reads one project file.*`,
		}, {
			name:    "forwarded attached short flag",
			args:    []string{"migrate", "ls", "-cfile://first.hcl", "--config", "file://second.hcl"},
			wantErr: `(?s).*--config was given more than once, and Ptah reads one project file.*`,
		}, {
			name:    "comma separated",
			args:    []string{"schema", "inspect", "-c", "file://first.hcl,file://second.hcl", "--env", "first"},
			wantErr: `(?s).*--config names 2 files \(file://first\.hcl, file://second\.hcl\), and Ptah reads one.*`,
		},
		{
			name:    "repeated flag",
			args:    []string{"schema", "inspect", "-c", "file://first.hcl", "-c", "file://second.hcl", "--env", "first"},
			wantErr: `(?s).*--config was given more than once, and Ptah reads one project file.*`,
		},
		{
			name:    "long spelling repeated",
			args:    []string{"schema", "inspect", "--config", "file://first.hcl", "--config", "file://second.hcl", "--env", "first"},
			wantErr: `(?s).*--config was given more than once, and Ptah reads one project file.*`,
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			writeTwoProjectFiles(c)

			_, stderr, code := runCompat(c, row.args...)

			c.Assert(code, qt.Not(qt.Equals), 0)
			c.Assert(stderr, qt.Matches, row.wantErr)
		})
	}
}

// TestCompatCommand_ConfigSelectingOneFile_HappyPath is the control.
//
// Without it, "refuse every --config" would satisfy the table above while
// breaking the spelling the whole compatibility surface depends on. The env
// named here lives only in the selected file, so the run proves the selection
// arrived rather than that some default did.
func TestCompatCommand_ConfigSelectingOneFile_HappyPath(t *testing.T) {
	rows := []struct {
		name string
		args []string
	}{
		{name: "short flag", args: []string{"schema", "inspect", "-c", "file://first.hcl", "--env", "first"}},
		{name: "long flag", args: []string{"schema", "inspect", "--config", "file://first.hcl", "--env", "first"}},
		{name: "equals form", args: []string{"schema", "inspect", "--config=file://first.hcl", "--env", "first"}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			writeTwoProjectFiles(c)

			stdout, stderr, code := runCompat(c, row.args...)

			c.Assert(code, qt.Equals, 0, qt.Commentf("stderr:\n%s\nstdout:\n%s", stderr, stdout))
		})
	}
}

// TestCompatCommand_ConfigFileURLIsDecoded_HappyPath selects a project file
// whose directory holds a space or a percent sign. A URL escapes both, and a
// path without a scheme is the name on disk.
func TestCompatCommand_ConfigFileURLIsDecoded_HappyPath(t *testing.T) {
	for _, row := range []struct {
		name string
		dir  string
		args []string
	}{
		{name: "escaped space", dir: "my dir", args: []string{"schema", "inspect", "-c", "file://my%20dir/atlas.hcl", "--env", "x"}},
		{name: "literal space", dir: "my dir", args: []string{"schema", "inspect", "-c", "file://my dir/atlas.hcl", "--env", "x"}},
		{name: "scheme in capitals", dir: "my dir", args: []string{"schema", "inspect", "-c", "FILE://my%20dir/atlas.hcl", "--env", "x"}},
		{name: "escaped percent", dir: "a%20b", args: []string{"schema", "inspect", "-c", "file://a%2520b/atlas.hcl", "--env", "x"}},
		{name: "bare path with a percent", dir: "a%20b", args: []string{"schema", "inspect", "-c", "a%20b/atlas.hcl", "--env", "x"}},
		{name: "bare path with no escape", dir: "50%", args: []string{"schema", "inspect", "-c", "50%/atlas.hcl", "--env", "x"}},
		{name: "forwarding command", dir: "my dir", args: []string{"migrate", "hash", "-c", "file://my%20dir/atlas.hcl", "--env", "x"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.MkdirAll(filepath.Join(row.dir, "migrations"), 0o700), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(row.dir, "atlas.hcl"), []byte(
				"env \"x\" {\n  url = \"sqlite://a.db\"\n  migration {\n    dir = \"file://migrations\"\n  }\n}\n"), 0o600), qt.IsNil)

			stdout, stderr, code := runCompat(c, row.args...)

			c.Assert(code, qt.Equals, 0, qt.Commentf("stderr:\n%s\nstdout:\n%s", stderr, stdout))
		})
	}
}

func TestCompatCommand_ConfigFileURLWithABadEscape_FailurePath(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.Mkdir("50%", 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("50%", "atlas.hcl"), []byte("env \"x\" {}\n"), 0o600), qt.IsNil)

	_, stderr, code := runCompat(c, "schema", "inspect", "-c", "file://50%/atlas.hcl", "--env", "x")

	c.Assert(code, qt.Equals, 1)
	c.Assert(stderr, qt.Equals, `Error: decode --config URL "file://50%/atlas.hcl": it holds a % that starts no escape; `+
		"write a % of the name as %25, or give the path without file://\n")
}

// TestCompatCommand_ConfigHelpLineIsUnchanged_HappyPath keeps the refusal from
// changing the surface the conformance tier compares.
//
// The value type exists to refuse, not to re-advertise the flag: the type stays
// `string` because claiming CE's `strings` would trade a silent loss for a false
// promise of a list this surface refuses.
func TestCompatCommand_ConfigHelpLineIsUnchanged_HappyPath(t *testing.T) {
	c := qt.New(t)

	stdout, _, code := runCompat(c, "schema", "inspect", "--help")

	c.Assert(code, qt.Equals, 0)
	c.Assert(stdout, qt.Contains, `-c, --config string`)
	c.Assert(stdout, qt.Contains, `(default "file://atlas.hcl")`)
}

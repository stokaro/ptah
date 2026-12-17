package providerconfig_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/providerconfig"
)

// launchManifest is an unpinned manifest entry for an executable that exists,
// carrying the launch fields given as raw JSON members.
func launchManifest(c *qt.C, fields string) []byte {
	c.Helper()
	executable := filepath.Join(c.TempDir(), "provider")
	c.Assert(os.WriteFile(executable, []byte("provider"), 0o600), qt.IsNil)
	path, err := json.Marshal(executable)
	c.Assert(err, qt.IsNil)
	return []byte(`{"format_version":2,"providers":[{"provider_id":"example.org/custom","executable":` +
		string(path) + `,"engines":[{"id":"custom"}]` + fields + `}]}`)
}

// workingDirectoryMissing is the message of the provider_working_directory_missing
// diagnostic, as list, check and every command print it.
const workingDirectoryMissing = "The configured provider working directory was not found, is not a directory, or cannot be entered; " +
	"create it, let the user running Ptah enter it, or correct the trusted manifest."

func quoted(c *qt.C, value string) string {
	c.Helper()
	data, err := json.Marshal(value)
	c.Assert(err, qt.IsNil)
	return string(data)
}

func TestManifestLaunchOptions_HappyPath(t *testing.T) {
	c := qt.New(t)
	directory := c.TempDir()
	config, err := providerconfig.Decode(launchManifest(c, `,"args":["--mode","read only","","$HOME"],"working_directory":`+quoted(c, directory)))
	c.Assert(err, qt.IsNil)
	entry := config.Providers[0]
	c.Assert(entry.Args, qt.DeepEquals, []string{"--mode", "read only", "", "$HOME"})
	c.Assert(entry.WorkingDirectory, qt.Equals, directory)
	c.Assert(entry.Verify("custom"), qt.IsNil)
}

func TestManifestLaunchOptions_AbsentFieldsKeepTheDefaultLaunch(t *testing.T) {
	c := qt.New(t)
	config, err := providerconfig.Decode(launchManifest(c, `,"args":[]`))
	c.Assert(err, qt.IsNil)
	c.Assert(config.Providers[0].Args, qt.HasLen, 0)
	c.Assert(config.Providers[0].WorkingDirectory, qt.Equals, "")
	c.Assert(config.Providers[0].Verify("custom"), qt.IsNil)
}

func TestManifestLaunchOptions_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, fields, want string }{
		{"an argument holding NUL", `,"args":["--config","prod\u0000.yaml"]`, `.*provider "example.org/custom" has a launch argument that holds a NUL byte`},
		{"arguments that are not an array", `,"args":"--mode read-only"`, `.*cannot unmarshal string.*`},
		{"a relative working directory", `,"working_directory":"providers/custom"`, `.*provider "example.org/custom" requires an absolute working directory`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			config, err := providerconfig.Decode(launchManifest(c, test.fields))
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(config.Providers, qt.HasLen, 0)
		})
	}
}

// The directory is absolute on every platform, so the refusal is the NUL
// check's and not the absolute-path check's.
func TestManifestLaunchOptionsRefuseAWorkingDirectoryHoldingNUL(t *testing.T) {
	c := qt.New(t)
	config, err := providerconfig.Decode(launchManifest(c, `,"working_directory":`+quoted(c, c.TempDir()+"\x00")))
	c.Assert(err, qt.ErrorMatches, `.*provider "example.org/custom" has a working directory that holds a NUL byte`)
	c.Assert(config.Providers, qt.HasLen, 0)
}

// The manifest is valid, so the absent directory is reported where every
// installation fault is: by Verify, which list, check and Start each run.
func TestVerifyRefusesAWorkingDirectoryThatIsNotADirectory(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	file := filepath.Join(root, "file")
	c.Assert(os.WriteFile(file, nil, 0o600), qt.IsNil)
	for _, test := range []struct{ name, directory string }{
		{"absent", filepath.Join(root, "absent")},
		{"a regular file", file},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			config, err := providerconfig.Decode(launchManifest(c, `,"working_directory":`+quoted(c, test.directory)))
			c.Assert(err, qt.IsNil)
			diagnostic := diagnosticOf(c, config.Providers[0].Verify("custom"))
			c.Assert(diagnostic.Code, qt.Equals, "provider_working_directory_missing")
			c.Assert(diagnostic.Message, qt.Equals, workingDirectoryMissing)
		})
	}
}

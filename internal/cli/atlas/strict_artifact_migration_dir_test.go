package atlas_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
)

// writeArtifactMigrationDirProject writes an atlas.hcl whose env reads its
// migration directory from a bucket nothing listens for, and moves into it.
func writeArtifactMigrationDirProject(c *qt.C) {
	c.Helper()
	dir := c.TempDir()
	body := "env \"local\" {\n  url = \"sqlite://" + filepath.ToSlash(filepath.Join(dir, "app.db")) + "\"\n" +
		"  migration {\n    dir = \"s3://bucket/migrations:prod?endpoint=http://127.0.0.1:1&use_path_style=true\"\n  }\n}\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(body), 0o600), qt.IsNil)
	c.Chdir(dir)
}

// TestCompatMigrationDir_StrictRefusesObjectStorage is the strict policy
// reaching the project parser: a verb that reads the directory and a verb
// that writes it both answer as the community binary does, and the default
// surface reaches the pull.
func TestCompatMigrationDir_StrictRefusesObjectStorage(t *testing.T) {
	tests := []struct {
		name string
		verb string
	}{
		{name: "a verb that reads the directory", verb: "status"},
		{name: "a verb that rewrites the integrity file", verb: "hash"},
		{name: "a verb that adds a migration file", verb: "new"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			writeArtifactMigrationDirProject(c)
			root := atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.StrictCE())
			var out bytes.Buffer
			root.SetOut(&out)
			root.SetErr(&out)
			root.SetArgs([]string{"migrate", test.verb, "--env", "local"})

			err := root.Execute()

			c.Assert(err, qt.ErrorMatches, `(?s).*only local file:// migration directories are supported`)
			c.Assert(err.Error(), qt.Not(qt.Contains), "came from a registry")
		})
	}
}

func TestCompatMigrationDir_DefaultPullsObjectStorage(t *testing.T) {
	c := qt.New(t)
	writeArtifactMigrationDirProject(c)
	c.Setenv("AWS_ACCESS_KEY_ID", "AKIATEST")
	c.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
	root := atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.Full())
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs([]string{"migrate", "status", "--env", "local"})

	err := root.Execute()

	// The pull reaches the stopped endpoint, so the error carries the read of
	// the version tag. The operating system's words for the refused dial differ
	// between platforms and are not asserted.
	c.Assert(err, qt.ErrorMatches, `(?s).*pull s3://bucket/migrations:prod.*: fetch OCI manifest: read tag "prod".*`)
	c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*only local file:// migration directories are supported.*`)
}

// A desired state the compatibility surface cannot read is named in the
// refusal with its shared access signature hidden.
func TestCompatDesiredState_RefusalRepeatsNoSignature(t *testing.T) {
	c := qt.New(t)
	root := atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.Full())
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs([]string{
		"schema", "apply", "--url", "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "app.db")),
		"--to", "azureblob://c/app:prod?sv=1&sig=SIGSECRET", "--auto-approve",
	})

	err := root.Execute()

	c.Assert(err, qt.ErrorMatches, `(?s)--to "azureblob://c/app:prod\?sig=redacted&sv=1": unsupported desired-state URL scheme.*`)
	c.Assert(err.Error()+out.String(), qt.Not(qt.Contains), "SIGSECRET")
}

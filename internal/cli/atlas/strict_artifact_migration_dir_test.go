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
// reaching the project parser: the command that opens the directory answers
// as the community binary does, and the default surface reaches the pull.
func TestCompatMigrationDir_StrictRefusesObjectStorage(t *testing.T) {
	c := qt.New(t)
	writeArtifactMigrationDirProject(c)
	root := atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.StrictCE())
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs([]string{"migrate", "status", "--env", "local"})

	err := root.Execute()

	c.Assert(err, qt.ErrorMatches, `(?s).*only local file:// migration directories are supported.*`)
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

	c.Assert(err, qt.ErrorMatches, `(?s).*connection refused.*`)
	c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*only local file:// migration directories are supported.*`)
}

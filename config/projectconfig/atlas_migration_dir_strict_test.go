package projectconfig_test

import (
	"context"
	"os"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// artifactMigrationDirs are the locations the community binary cannot read a
// migration directory from and Ptah's default surface can.
var artifactMigrationDirs = []struct {
	name string
	dir  string
}{
	{name: "an OCI registry", dir: "oci://127.0.0.1:1/acme/migrations:prod"},
	{name: "Amazon S3", dir: "s3://bucket/migrations:prod?endpoint=http://127.0.0.1:1&use_path_style=true"},
	{name: "Google Cloud Storage", dir: "gs://bucket/migrations:prod"},
	{name: "Azure Blob Storage", dir: "azureblob://container/migrations:prod?storage_account=acme"},
}

func parseMigrationDir(c *qt.C, dir string, strict bool) (projectconfig.MigrationDirectorySource, bool) {
	c.Helper()
	project := []byte(`env "local" {
  url = "sqlite://app.db"
  migration {
    dir = "` + dir + `"
  }
}
`)
	cfg, err := projectconfig.ParseAtlasWithOptions(project, "atlas.hcl", projectconfig.AtlasLoadOptions{
		Context:                    context.Background(),
		EnvName:                    "local",
		RejectArtifactMigrationDir: strict,
	})
	c.Assert(err, qt.IsNil)
	return cfg.MigrationDirectorySource(cfg.StringValue(projectconfig.StringMigrationDir).Value)
}

// TestAtlasMigrationDir_StrictRefusesArtifactLocations holds the strict
// policy to the community binary's answer. The refusal comes from the read,
// so a verb that never opens the directory is not refused for it.
func TestAtlasMigrationDir_StrictRefusesArtifactLocations(t *testing.T) {
	for _, test := range artifactMigrationDirs {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			source, registered := parseMigrationDir(c, test.dir, true)
			c.Assert(registered, qt.IsTrue)
			c.Assert(source.Path, qt.Equals, test.dir)
			_, err := source.FileSystem.Open("atlas.sum")
			c.Assert(err, qt.ErrorMatches, `only local file:// migration directories are supported`)
		})
	}
}

// TestAtlasMigrationDir_DefaultPullsArtifactLocations is the control: the
// default surface keeps the capability, so the read reaches the pull. No
// store is reachable here, so the pull itself fails, with an error that is
// not the strict refusal. Every location is a loopback address nothing
// listens on, so the test sends nothing off the machine.
func TestAtlasMigrationDir_DefaultPullsArtifactLocations(t *testing.T) {
	for _, test := range artifactMigrationDirs {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv("STORAGE_EMULATOR_HOST", "127.0.0.1:1")
			c.Setenv("AWS_EC2_METADATA_DISABLED", "true")
			c.Setenv("AZURE_STORAGE_CONNECTION_STRING", "")
			source, registered := parseMigrationDir(c, test.dir, false)
			c.Assert(registered, qt.IsTrue)
			_, err := source.FileSystem.Open("atlas.sum")
			c.Assert(err, qt.Not(qt.ErrorMatches), `only local file:// migration directories are supported`)
			c.Assert(err, qt.Not(qt.ErrorIs), os.ErrNotExist)
		})
	}
}

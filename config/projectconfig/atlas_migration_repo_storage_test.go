package projectconfig_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// An env.migration.repo block names the storage the env's atlas:// migration
// directory is read from: `url` the primary, `backup` the stores read when it
// is unavailable.

const repoStorageProject = `env "prod" {
  url = "sqlite://s.db"
  migration {
    dir = "atlas://app?tag=prod"
    repo {
      name   = "app"
      url    = "s3://bucket/registry?region=us-east-1"
      backup = ["gs://backup/registry", "azureblob://mirror/registry?storage_account=acct"]
    }
  }
}
`

func TestAtlasMigrationRepoStorage_HappyPath(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlas([]byte(repoStorageProject), "atlas.hcl", "prod")
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Migration.Repo, qt.DeepEquals, &projectconfig.MigrationRepoConfig{
		URL:     "s3://bucket/registry?region=us-east-1",
		Backups: []string{"gs://backup/registry", "azureblob://mirror/registry?storage_account=acct"},
	})
	names := make([]string, 0, len(cfg.IgnoredConstructs))
	for _, ignored := range cfg.IgnoredConstructs {
		names = append(names, ignored.Name)
	}
	c.Assert(names, qt.Contains, "name")
	c.Assert(names, qt.Not(qt.Contains), "url")
	c.Assert(names, qt.Not(qt.Contains), "backup")
}

func TestAtlasMigrationRepoStorage_StrictPolicyReportsTheStorageAsIgnored(t *testing.T) {
	c := qt.New(t)
	configs, err := projectconfig.ParseAtlasWithOptions([]byte(repoStorageProject), "atlas.hcl", projectconfig.AtlasLoadOptions{
		Context:           context.Background(),
		EnvName:           "prod",
		IgnoreRepoStorage: true,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(configs.Migration.Repo, qt.IsNil)
	names := make([]string, 0, len(configs.IgnoredConstructs))
	for _, ignored := range configs.IgnoredConstructs {
		names = append(names, ignored.Name)
	}
	c.Assert(names, qt.Contains, "url")
	c.Assert(names, qt.Contains, "backup")
}

func TestAtlasMigrationRepoStorage_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		backup  string
		wantErr string
	}{
		{
			name:    "an unsupported url scheme is refused while the file is read",
			url:     `"ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/registry"`,
			backup:  `[]`,
			wantErr: `atlas\.hcl env\.migration\.repo at atlas\.hcl:5: the repository storage "ecr://.*" uses the scheme "ecr", which Ptah does not support; the supported schemes are oci://, s3://, gs:// and azureblob://`,
		},
		{
			name:    "an unsupported backup scheme",
			url:     `"gs://bucket"`,
			backup:  `["https://backup.example/registry"]`,
			wantErr: `atlas\.hcl env\.migration\.repo at atlas\.hcl:5: the repository storage "https://backup.example/registry" uses the scheme "https".*`,
		},
		{
			name:    "a backup that is not a list",
			url:     `"gs://bucket"`,
			backup:  `"s3://backup"`,
			wantErr: `.*backup.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			project := `env "prod" {
  url = "sqlite://s.db"
  migration {
    dir = "atlas://app"
    repo {
      url    = ` + test.url + `
      backup = ` + test.backup + `
    }
  }
}
`
			cfg, err := projectconfig.ParseAtlas([]byte(project), "atlas.hcl", "prod")
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(cfg.Migration.Repo, qt.IsNil)
		})
	}
}

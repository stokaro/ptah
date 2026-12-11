package projectconfig_test

import (
	"context"
	"io/fs"
	"net"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasregistry"
)

// An env.schema.repo block names the storage the env's atlas:// desired state
// is read from, with the same `url` and `backup` env.migration.repo takes. A
// data "remote_dir" block is read through the env's migration.repo block.

const schemaRepoStorageProject = `env "prod" {
  url = "sqlite://s.db"
  src = "atlas://app?tag=prod"
  schema {
    repo {
      name   = "app"
      url    = "gs://bucket/schemas"
      backup = ["s3://mirror/schemas?region=eu-west-1"]
    }
  }
}
`

func TestAtlasSchemaRepoStorage_HappyPath(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlas([]byte(schemaRepoStorageProject), "atlas.hcl", "prod")
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Schema.Repo.Name, qt.Equals, "app")
	c.Assert(cfg.Schema.Repo.Storage, qt.DeepEquals, &projectconfig.RepoStorage{
		URL:     "gs://bucket/schemas",
		Backups: []string{"s3://mirror/schemas?region=eu-west-1"},
	})
	names := make([]string, 0, len(cfg.IgnoredConstructs))
	for _, ignored := range cfg.IgnoredConstructs {
		names = append(names, ignored.Name)
	}
	c.Assert(names, qt.Not(qt.Contains), "url")
	c.Assert(names, qt.Not(qt.Contains), "backup")
}

func TestAtlasSchemaRepoStorage_StrictPolicyReportsTheStorageAsIgnored(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlasWithOptions([]byte(schemaRepoStorageProject), "atlas.hcl", projectconfig.AtlasLoadOptions{
		Context:           context.Background(),
		EnvName:           "prod",
		IgnoreRepoStorage: true,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Schema.Repo.Storage, qt.IsNil)
	names := make([]string, 0, len(cfg.IgnoredConstructs))
	for _, ignored := range cfg.IgnoredConstructs {
		names = append(names, ignored.Name)
	}
	c.Assert(names, qt.Contains, "url")
	c.Assert(names, qt.Contains, "backup")
}

func TestAtlasSchemaRepoStorage_FailurePath(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlas([]byte(`env "prod" {
  url = "sqlite://s.db"
  schema {
    repo {
      url = "ftp://bucket/schemas"
    }
  }
}
`), "atlas.hcl", "prod")
	c.Assert(err, qt.ErrorMatches, `atlas\.hcl env\.schema\.repo at atlas\.hcl:4: the repository storage "ftp://bucket/schemas" uses the scheme "ftp".*`)
	c.Assert(cfg.Schema.Repo.Storage, qt.IsNil)
}

// remoteDirProject declares a data "remote_dir" read by an env whose
// migration.repo block names url.
func remoteDirProject(url string) string {
	return `data "remote_dir" "app" {
  name = "app"
  tag  = "prod"
}
env "prod" {
  url = "sqlite://s.db"
  migration {
    dir = data.remote_dir.app.url
    repo {
      url = "` + url + `"
    }
  }
}
`
}

// readRemoteDir parses project and reads the env's migration directory.
func readRemoteDir(c *qt.C, project string) error {
	c.Helper()
	cfg, err := projectconfig.ParseAtlas([]byte(project), "atlas.hcl", "prod")
	c.Assert(err, qt.IsNil)
	fsys, ok := cfg.MigrationDirectoryFS(cfg.StringValue(projectconfig.StringMigrationDir).Value)
	c.Assert(ok, qt.IsTrue)
	_, err = fs.ReadDir(fsys, ".")
	return err
}

func TestAtlasRemoteDirReadsThroughTheMigrationRepo_FailurePath(t *testing.T) {
	t.Run("the repo url is where the directory is read from", func(t *testing.T) {
		c := qt.New(t)
		t.Setenv(atlasregistry.NamespaceEnvVar, "")
		t.Setenv("STORAGE_EMULATOR_HOST", stoppedAddress(c))

		err := readRemoteDir(c, remoteDirProject("gs://bucket/registry"))

		c.Assert(err, qt.ErrorMatches, `pull gs://bucket/registry/app:prod: .*`)
	})

	t.Run("a repo url and PTAH_ATLAS_REGISTRY together are refused", func(t *testing.T) {
		c := qt.New(t)
		t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

		err := readRemoteDir(c, remoteDirProject("gs://bucket/registry"))

		c.Assert(err, qt.ErrorMatches, `atlas:// references resolve against one storage, and two are named: the atlas\.hcl repo url gs://bucket/registry and PTAH_ATLAS_REGISTRY=ghcr\.io/acme.*`)
	})
}

// stoppedAddress is a loopback address nothing listens on.
func stoppedAddress(c *qt.C) string {
	c.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	address := listener.Addr().String()
	c.Assert(listener.Close(), qt.IsNil)
	return address
}

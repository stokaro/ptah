package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasregistry"
)

// parseRemoteSchemaSource parses a project file whose env src is a
// remote_schema reference and returns what that reference resolved to.
func parseRemoteSchemaSource(c *qt.C, body string) (string, error) {
	c.Helper()
	cfg, err := projectconfig.ParseAtlas([]byte(`data "remote_schema" "app" {
`+body+`
}

env "local" {
  url = "sqlite://app.db"
  src = data.remote_schema.app.url
}
`), "atlas.hcl", "local")
	if err != nil {
		return "", err
	}
	c.Assert(cfg.SchemaSources, qt.HasLen, 1)
	return cfg.SchemaSources[0], nil
}

// TestParseAtlas_RemoteSchemaMintsAMarker is the project-file half of
// stokaro/ptah#1210.
//
// The block mints a MARKER rather than pulling: a project file is read by every
// verb, so fetching an artifact the run never uses would make an unrelated
// command fail whenever the registry is unreachable.
func TestParseAtlas_RemoteSchemaMintsAMarker(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "name only takes the movable latest tag",
			body: `  name = "app"`,
			want: "ptah-remote-schema://atlas://app",
		},
		{
			name: "tag names a movable tag",
			body: "  name = \"app\"\n  tag  = \"prod\"",
			want: "ptah-remote-schema://atlas://app?tag=prod",
		},
		{
			name: "version names a write-once tag",
			body: "  name = \"app\"\n  version = \"20260806123000\"",
			want: "ptah-remote-schema://atlas://app?version=20260806123000",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

			source, err := parseRemoteSchemaSource(c, test.body)

			c.Assert(err, qt.IsNil)
			c.Assert(source, qt.Equals, test.want)
		})
	}
}

// TestParseAtlas_RemoteSchemaRefusesAReferenceMistakeWhenWritten keeps the
// deferral from hiding a mistake in the reference itself: tag and version
// together name two artifacts, whichever storage is chosen later.
func TestParseAtlas_RemoteSchemaRefusesAReferenceMistakeWhenWritten(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "")
	source, err := parseRemoteSchemaSource(c, "  name = \"app\"\n  tag = \"prod\"\n  version = \"v1\"")
	c.Assert(err, qt.ErrorMatches, `.*data\.remote_schema\.app: checking the reference: .*`)
	c.Assert(source, qt.Equals, "")
}

// TestParseAtlas_RemoteSchemaNeedsAName keeps the required attribute required.
func TestParseAtlas_RemoteSchemaNeedsAName(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

	_, err := parseRemoteSchemaSource(c, `  tag = "prod"`)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "name")
}

// TestParseAtlas_UnreferencedRemoteSchemaShapeIsChecked pins that the shape is
// checked whether or not anything references it.
//
// Accepting the declaration whatever it says — which a source whose resolution
// is refused anyway invites — lets a project carry a `remote_schema` block with
// a misspelled attribute and learn nothing until the day it starts using it.
func TestParseAtlas_UnreferencedRemoteSchemaShapeIsChecked(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

	_, err := projectconfig.ParseAtlas([]byte(`data "remote_schema" "unused" {
  name       = "app"
  frobnicate = "x"
}

env "local" {
  url = "sqlite://app.db"
}
`), "atlas.hcl", "local")

	c.Assert(err, qt.IsNotNil)
}

// TestParseAtlas_UnreferencedRemoteSchemaIsNotFetched is the paired case, and
// the reason the check above is a SHAPE check rather than a resolution.
//
// With no namespace configured, resolving would refuse — so reaching a registry
// at all is observable here as an error that must not appear.
func TestParseAtlas_UnreferencedRemoteSchemaIsNotFetched(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "")

	_, err := projectconfig.ParseAtlas([]byte(`data "remote_schema" "unused" {
  name = "app"
  tag  = "prod"
}

env "local" {
  url = "sqlite://app.db"
}
`), "atlas.hcl", "local")

	c.Assert(err, qt.IsNil)
}

// TestParseAtlas_RemoteSchemaAndRemoteDirAgreeOnTheNamespace states the
// property that keeps the two sources usable together: a project addressing a
// migration directory and a schema in the same namespace must not have the two
// disagree about what name, tag and version mean. Both carry the same
// reference to the one resolver.
func TestParseAtlas_RemoteSchemaAndRemoteDirAgreeOnTheNamespace(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")
	source, err := parseRemoteSchemaSource(c, "  name = \"app\"\n  tag  = \"prod\"")
	c.Assert(err, qt.IsNil)
	cfg, err := projectconfig.ParseAtlas([]byte(`data "remote_dir" "app" {
  name = "app"
  tag  = "prod"
}
env "local" {
  url = "sqlite://app.db"
  migration {
    dir = data.remote_dir.app.url
  }
}
`), "atlas.hcl", "local")
	c.Assert(err, qt.IsNil)
	directory, ok := cfg.MigrationDirectorySource(cfg.StringValue(projectconfig.StringMigrationDir).Value)
	c.Assert(ok, qt.IsTrue)
	c.Assert(directory.Path, qt.Equals, "atlas://app?tag=prod")
	c.Assert(source, qt.Equals, projectconfig.RemoteSchemaMarkerScheme+"://"+directory.Path)
}

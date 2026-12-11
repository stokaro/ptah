package atlassource_test

import (
	"net"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/schemaartifacttest"
)

// remoteUsersSchema is the desired state the test registry serves.
func remoteUsersSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "User", Name: "email", Type: "TEXT"},
		},
	}
}

// envWithSchemaSource builds the project env an `env.src` expansion reads.
func envWithSchemaSource(value string) atlassource.ProjectEnv {
	return atlassource.ProjectEnv{
		Loaded: true,
		Config: projectconfig.Config{SchemaSources: []string{value}},
	}
}

// TestClassify_RemoteSchemaMarkerIsReserved is the compatibility boundary, and
// the reason this feature is reached through a marker at all.
//
// `oci://` is deliberately not a desired-state scheme on this surface: the
// pinned community binary answers it with `unknown driver "oci"` at exit 1, and
// AGENTS.md rule (a) forbids ptah-compat exiting 0 where that binary exits 1.
// The marker keeps the capability reachable through a project file without
// making the registry spelling acceptable on a flag — so a hand-written marker
// has to be refused, or the boundary is decorative (stokaro/ptah#1210).
func TestClassify_RemoteSchemaMarkerIsReserved(t *testing.T) {
	c := qt.New(t)

	_, err := atlassource.Classify(
		projectconfig.RemoteSchemaMarkerScheme+"://ghcr.io/acme/app:prod", nil)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "reserved internal marker scheme")
	c.Assert(err.Error(), qt.Contains, "data.remote_schema.<name>.url")
}

// TestClassify_OCIStaysUnsupportedOnAFlag is the other half of that boundary,
// stated directly rather than inferred from the marker being reserved.
//
// A change that taught the shared classifier `oci://` would make compat accept
// a URL the community binary rejects. This is the assertion that reddens if
// anyone does.
func TestClassify_OCIStaysUnsupportedOnAFlag(t *testing.T) {
	c := qt.New(t)

	_, err := atlassource.Classify("oci://ghcr.io/acme/app:prod", nil)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `unsupported desired-state URL scheme "oci"`)
}

// TestClassifySet_RemoteSchemaMarkerFromEnvResolvesToTheArtifact is the
// acceptance case: the marker a project file minted is recognized on the env
// path and carries the reference to the resolver.
func TestClassifySet_RemoteSchemaMarkerFromEnvResolvesToTheArtifact(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.PlainHTTP.Name(), "1")
	host := schemaartifacttest.StartSchemaArtifactRegistry(c, "acme/app", "prod", remoteUsersSchema())
	t.Setenv(atlasregistry.NamespaceEnvVar, host+"/acme")
	marker := projectconfig.RemoteSchemaMarkerScheme + "://atlas://app?tag=prod"

	set, err := atlassource.ClassifySet("--to", []string{"env://src"}, envWithSchemaSource(marker), nil)
	c.Assert(err, qt.IsNil)
	c.Assert(set.Kind, qt.Equals, atlassource.KindRemoteSchema)
	c.Assert(set.Sources[0].OCIReference, qt.Equals, "oci://"+host+"/acme/app:prod")

	state, err := set.Resolve(c.TB.Context(), atlassource.ResolveOptions{Runtime: sourceRuntime(c), Dialect: "sqlite"})

	c.Assert(err, qt.IsNil)
	c.Assert(state.Kind, qt.Equals, atlassource.KindRemoteSchema)
	c.Assert(state.Schema, qt.IsNotNil)
	// The schema is the artifact's own IR, not a re-parse of rendered text.
	c.Assert(state.Schema.Tables, qt.HasLen, 1)
	c.Assert(state.Schema.Tables[0].Name, qt.Equals, "users")
	names := make([]string, 0, len(state.Schema.Fields))
	for _, field := range state.Schema.Fields {
		names = append(names, field.Name)
	}
	c.Assert(names, qt.Contains, "email")
}

// TestClassifySet_RemoteSchemaMissingArtifactNamesTheReference keeps a registry
// miss reporting what was asked for rather than a bare transport failure.
func TestClassifySet_RemoteSchemaMissingArtifactNamesTheReference(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.PlainHTTP.Name(), "1")
	host := schemaartifacttest.StartSchemaArtifactRegistry(c, "acme/app", "prod", remoteUsersSchema())
	t.Setenv(atlasregistry.NamespaceEnvVar, host+"/acme")
	marker := projectconfig.RemoteSchemaMarkerScheme + "://atlas://app?tag=absent"

	set, err := atlassource.ClassifySet("--to", []string{"env://src"}, envWithSchemaSource(marker), nil)
	c.Assert(err, qt.IsNil)
	_, err = set.Resolve(c.TB.Context(), atlassource.ResolveOptions{Runtime: sourceRuntime(c), Dialect: "sqlite"})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "acme/app:absent")
}

// TestClassifyEnv_RemoteSchemaMarkerWithoutAReferenceIsRefused keeps an empty
// marker from reaching a registry client as a blank reference.
func TestClassifyEnv_RemoteSchemaMarkerWithoutAReferenceIsRefused(t *testing.T) {
	c := qt.New(t)
	marker := projectconfig.RemoteSchemaMarkerScheme + "://"

	_, err := atlassource.ClassifySet("--to", []string{"env://src"}, envWithSchemaSource(marker), nil)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "carries no artifact reference")
}

// envWithSchemaRepo is envWithSchemaSource with an env.schema.repo block that
// declares storage.
func envWithSchemaRepo(value string, storage projectconfig.RepoStorage) atlassource.ProjectEnv {
	env := envWithSchemaSource(value)
	env.Config.Schema.Repo.Storage = &storage
	return env
}

// The env's schema.repo block decides where a remote_schema marker and an
// atlas:// schema source are read from, as migration.repo does for a
// migration directory.

func TestClassifySet_SchemaRepoStorage_HappyPath(t *testing.T) {
	t.Run("the url resolves the marker", func(t *testing.T) {
		c := qt.New(t)
		t.Setenv(atlasregistry.NamespaceEnvVar, "")
		marker := projectconfig.RemoteSchemaMarkerScheme + "://atlas://app?tag=prod"

		set, err := atlassource.ClassifySet("--to", []string{"env://src"},
			envWithSchemaRepo(marker, projectconfig.RepoStorage{URL: "s3://bucket/schemas?region=eu-west-1"}), nil)
		c.Assert(err, qt.IsNil)
		c.Assert(set.Sources[0].OCIReference, qt.Equals, "s3://bucket/schemas/app:prod?region=eu-west-1")
		c.Assert(set.Sources[0].Backups, qt.IsNil)
	})

	t.Run("an atlas:// schema source resolves through the url too", func(t *testing.T) {
		c := qt.New(t)
		t.Setenv(atlasregistry.NamespaceEnvVar, "")

		set, err := atlassource.ClassifySet("--to", []string{"env://src"},
			envWithSchemaRepo("atlas://app?version=v2", projectconfig.RepoStorage{URL: "gs://bucket"}), nil)
		c.Assert(err, qt.IsNil)
		c.Assert(set.Kind, qt.Equals, atlassource.KindRemoteSchema)
		c.Assert(set.Sources[0].OCIReference, qt.Equals, "gs://bucket/app:v2")
	})

	t.Run("a backup serves the schema while the primary is down", func(t *testing.T) {
		c := qt.New(t)
		t.Setenv(atlasregistry.PlainHTTP.Name(), "1")
		t.Setenv(atlasregistry.NamespaceEnvVar, "")
		host := schemaartifacttest.StartSchemaArtifactRegistry(c, "mirror/app", "prod", remoteUsersSchema())
		marker := projectconfig.RemoteSchemaMarkerScheme + "://atlas://app?tag=prod"
		storage := projectconfig.RepoStorage{URL: "oci://" + stoppedAddress(c) + "/acme", Backups: []string{"oci://" + host + "/mirror"}}

		set, err := atlassource.ClassifySet("--to", []string{"env://src"}, envWithSchemaRepo(marker, storage), nil)
		c.Assert(err, qt.IsNil)
		c.Assert(set.Sources[0].Backups, qt.DeepEquals, []string{"oci://" + host + "/mirror/app"})
		state, err := set.Resolve(c.TB.Context(), atlassource.ResolveOptions{Runtime: sourceRuntime(c), Dialect: "sqlite"})
		c.Assert(err, qt.IsNil)
		c.Assert(state.Schema.Tables[0].Name, qt.Equals, "users")
	})
}

func TestClassifySet_SchemaRepoStorage_FailurePath(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")
	marker := projectconfig.RemoteSchemaMarkerScheme + "://atlas://app"

	set, err := atlassource.ClassifySet("--to", []string{"env://src"},
		envWithSchemaRepo(marker, projectconfig.RepoStorage{URL: "gs://bucket"}), nil)
	c.Assert(err, qt.ErrorMatches, `.*atlas:// references resolve against one storage, and two are named: the atlas.hcl repo url gs://bucket and PTAH_ATLAS_REGISTRY=ghcr.io/acme.*`)
	c.Assert(set.Sources, qt.IsNil)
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

//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/artifactstore"
)

// The verbs that consume an artifact read one kept in object storage, and
// every read that names a backup says which store answered.

// canonicalObjectReference is raw as Ptah prints it, with its query encoded.
func canonicalObjectReference(c *qt.C, raw string) string {
	c.Helper()
	ref, err := artifactstore.ParseReference(raw)
	c.Assert(err, qt.IsNil)
	return ref.String()
}

func TestObjectStorageMigrationsUpE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	endpoint := requiredTestService(t, s3EndpointEnv)
	binaries := buildObjectStorageBinaries(c, ctx, e2eRepoRoot(t))
	reference := s3TestRoot(c, endpoint) + "/app:prod" + s3Query(endpoint)
	work := c.TempDir()

	migrations := writeNativeMigrationDirectory(c, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	pushed, err := runInDir(ctx, work, binaries.ptah, nil,
		"migrations", "push", reference, "--migrations-dir", migrations, "--dir-format", "ptah", "--verify-sum")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", pushed))

	database := filepath.Join(c.TempDir(), "up.db")
	out, err := runInDir(ctx, work, binaries.ptah, nil,
		"migrations", "up", "--db-url", "sqlite://"+filepath.ToSlash(database), "--migrations-dir", reference)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(sqliteTables(c, database), qt.Contains, "users")
	c.Assert(out, qt.Contains, "no deployment report was attached: "+canonicalObjectReference(c, reference)+" is in object storage")
}

func TestObjectStorageSchemaFileE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	endpoint := requiredTestService(t, s3EndpointEnv)
	binaries := buildObjectStorageBinaries(c, ctx, e2eRepoRoot(t))
	reference := canonicalObjectReference(c, s3TestRoot(c, endpoint)+"/schema:v1"+s3Query(endpoint))
	work := c.TempDir()
	schemaFile := filepath.Join(work, "schema.sql")
	c.Assert(os.WriteFile(schemaFile, []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)

	pushed, err := runInDir(ctx, work, binaries.ptah, nil,
		"schema", "push", reference, "--schema-file", schemaFile, "--dialect", "sqlite")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", pushed))

	t.Run("schema apply reads the desired schema from the bucket", func(t *testing.T) {
		c := qt.New(t)
		database := filepath.Join(c.TempDir(), "apply.db")
		out, err := runInDir(ctx, work, binaries.ptah, nil,
			"schema", "apply", "--db-url", "sqlite://"+filepath.ToSlash(database),
			"--schema-file", reference, "--auto-approve")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(sqliteTables(c, database), qt.Contains, "users")
	})

	t.Run("migrations plan --attach refuses a bucket source", func(t *testing.T) {
		c := qt.New(t)
		database := filepath.Join(c.TempDir(), "plan.db")
		out, err := runInDir(ctx, work, binaries.ptah, nil,
			"migrations", "plan", "--db-url", "sqlite://"+filepath.ToSlash(database),
			"--schema-file", reference, "--attach")
		c.Assert(err, qt.IsNotNil)
		c.Assert(out, qt.Contains,
			"--attach requires an OCI --schema-file source in a registry: "+reference+" is in object storage, which keeps no referrers")
	})
}

// pullReceipt is the part of a pull's JSON receipt that names the store.
type pullReceipt struct {
	ServedBy string `json:"served_by"`
	Backup   string `json:"backup"`
}

func TestObjectStorageSchemaBackupE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	registry := requiredOCIRegistry(t)
	endpoint := requiredTestService(t, s3EndpointEnv)
	binaries := buildObjectStorageBinaries(c, ctx, e2eRepoRoot(t))
	proxy := startTCPProxy(c, registry)
	repository := uniqueBucketName(c) + "/schema"
	primary := "oci://" + strings.TrimPrefix(proxy.URL(), "http://") + "/" + repository + ":v1"
	backup := s3TestRoot(c, endpoint) + "/schema" + s3Query(endpoint)
	work := c.TempDir()
	schemaFile := filepath.Join(work, "schema.sql")
	c.Assert(os.WriteFile(schemaFile, []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)

	pushed, err := runInDir(ctx, work, binaries.ptah, nil,
		"schema", "push", primary, "--schema-file", schemaFile, "--dialect", "sqlite",
		"--plain-http", "--backup", backup)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", pushed))

	pull := func(c *qt.C, name string, extra ...string) (string, error) {
		args := append([]string{
			"schema", "pull", primary, "--out", filepath.Join(c.TempDir(), name),
			"--plain-http", "--backup", backup,
		}, extra...)
		return runInDir(ctx, work, binaries.ptah, nil, args...)
	}

	t.Run("the primary serves while it answers", func(t *testing.T) {
		c := qt.New(t)
		out, err := pull(c, "primary.hcl")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "Served by: primary\n")
	})

	t.Run("the backup serves when the primary stops answering", func(t *testing.T) {
		c := qt.New(t)
		proxy.Close()
		// The receipt names the backup reference that was read, selector
		// included.
		served := canonicalObjectReference(c, strings.Replace(backup, "/schema?", "/schema:v1?", 1))
		out, err := pull(c, "backup.hcl")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "Served by: backup "+served+" (the primary was unavailable)\n")
		c.Assert(out, qt.Contains, "was read from the backup "+served+", because the primary did not serve it: ")

		document, diagnostics, err := runInDirStreams(ctx, work, binaries.ptah, nil,
			"schema", "pull", primary, "--out", filepath.Join(c.TempDir(), "backup-json.hcl"),
			"--plain-http", "--backup", backup, "--json")
		c.Assert(err, qt.IsNil, qt.Commentf("%s%s", document, diagnostics))
		var receipt pullReceipt
		c.Assert(json.Unmarshal([]byte(document), &receipt), qt.IsNil, qt.Commentf("%s", document))
		c.Assert(receipt, qt.Equals, pullReceipt{ServedBy: "backup", Backup: served})
		c.Assert(diagnostics, qt.Contains, "was read from the backup "+served)
	})
}

// explicitDirProject is an atlas.hcl env whose migration.dir names an
// oci:// location beneath its repo url.
func explicitDirProject(database, dir, repoURL, backup string) string {
	return `env "prod" {
  url = "sqlite://` + filepath.ToSlash(database) + `"
  migration {
    dir = "` + dir + `"
    repo {
      url    = "` + repoURL + `"
      backup = ["` + backup + `"]
    }
  }
}
`
}

func TestObjectStorageExplicitDirBackupE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	registry := requiredOCIRegistry(t)
	endpoint := requiredTestService(t, s3EndpointEnv)
	binaries := buildObjectStorageBinaries(c, ctx, e2eRepoRoot(t))
	proxy := startTCPProxy(c, registry)
	namespace := "oci://" + strings.TrimPrefix(proxy.URL(), "http://") + "/" + uniqueBucketName(c)
	backupRoot := s3TestRoot(c, endpoint) + s3Query(endpoint)
	backupRepository := strings.Replace(backupRoot, "/registry?", "/registry/app?", 1)
	work := c.TempDir()
	env := []string{"PTAH_ATLAS_REGISTRY=", "PTAH_ATLAS_REGISTRY_PLAIN_HTTP=1"}

	migrations := writeCompatMigrationDirectory(c, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	pushed, err := runInDir(ctx, work, binaries.ptah, nil,
		"migrations", "push", namespace+"/app:prod", "--migrations-dir", migrations, "--dir-format", "ptah",
		"--plain-http", "--backup", backupRepository)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", pushed))
	proxy.Close()

	t.Run("a location beneath the repo url reads the backup", func(t *testing.T) {
		c := qt.New(t)
		database := filepath.Join(c.TempDir(), "beneath.db")
		writeAtlasProject(c, work, explicitDirProject(database, namespace+"/app:prod", namespace, backupRoot))
		out, err := runInDir(ctx, work, binaries.compat, env, "migrate", "apply", "--env", "prod")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(revisionTableVersions(c, database), qt.DeepEquals, []string{"1775000000"})
	})

	t.Run("migrations pull names the backup that served it", func(t *testing.T) {
		c := qt.New(t)
		served := canonicalObjectReference(c, strings.Replace(backupRepository, "/app?", "/app:prod?", 1))
		out, err := runInDir(ctx, work, binaries.ptah, nil,
			"migrations", "pull", namespace+"/app:prod", "--out", filepath.Join(c.TempDir(), "text"),
			"--plain-http", "--backup", backupRepository)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "Served by: backup "+served+" (the primary was unavailable)\n")

		document, diagnostics, err := runInDirStreams(ctx, work, binaries.ptah, nil,
			"migrations", "pull", namespace+"/app:prod", "--out", filepath.Join(c.TempDir(), "json"),
			"--plain-http", "--backup", backupRepository, "--json")
		c.Assert(err, qt.IsNil, qt.Commentf("%s%s", document, diagnostics))
		var receipt pullReceipt
		c.Assert(json.Unmarshal([]byte(document), &receipt), qt.IsNil, qt.Commentf("%s", document))
		c.Assert(receipt, qt.Equals, pullReceipt{ServedBy: "backup", Backup: served})
		c.Assert(diagnostics, qt.Contains, "was read from the backup "+served)
	})

	t.Run("a location outside the repo url has no backup", func(t *testing.T) {
		c := qt.New(t)
		database := filepath.Join(c.TempDir(), "outside.db")
		writeAtlasProject(c, work, explicitDirProject(database, namespace+"/app:prod", "oci://other.example/acme", backupRoot))
		out, err := runInDir(ctx, work, binaries.compat, env, "migrate", "apply", "--env", "prod")
		c.Assert(err, qt.IsNotNil)
		c.Assert(out, qt.Contains, "connection refused")
	})
}

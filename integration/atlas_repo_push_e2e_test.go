//go:build integration

package integration_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestCompatRepoPushMirrorsArtifacts_HappyPath(t *testing.T) {
	c := qt.New(t)
	s3Endpoint := requiredTestService(t, s3EndpointEnv)
	gcsHost := requiredTestService(t, gcsEmulatorEnv)
	azureConnection := requiredTestService(t, azureConnectionEnv)
	registry := requiredOCIRegistry(t)
	binaries := buildObjectStorageBinaries(c, c.Context(), e2eRepoRoot(t))
	c.Setenv("PTAH_ATLAS_REGISTRY", "")
	c.Setenv("PTAH_ATLAS_REGISTRY_PLAIN_HTTP", "1")
	c.Setenv("PTAH_ATLAS_STRICT_COMPAT", "0")

	tests := []struct {
		name, primary, backup string
	}{
		{"S3", s3TestRoot(c, s3Endpoint) + s3Query(s3Endpoint), s3TestRoot(c, s3Endpoint) + s3Query(s3Endpoint)},
		{"Google Cloud Storage", gcsTestRoot(c, gcsHost), gcsTestRoot(c, gcsHost)},
		{"Azure Blob Storage", azureTestRoot(c, azureConnection), azureTestRoot(c, azureConnection)},
		{"OCI", "oci://" + registry + "/" + uniqueBucketName(c), "oci://" + registry + "/" + uniqueBucketName(c)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx := c.Context()
			work := c.TempDir()
			migrations := writeAtlasMigrationDir(c, "CREATE TABLE migrated (id INTEGER PRIMARY KEY);\n")
			c.Assert(os.Rename(migrations, filepath.Join(work, "migrations")), qt.IsNil)
			hashed, err := runInDir(ctx, work, binaries.compat, nil, "migrate", "hash", "--dir", "file://migrations")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", hashed))
			c.Assert(os.WriteFile(filepath.Join(work, "schema.sql"), []byte("CREATE TABLE desired (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
			writeAtlasProject(c, work, fmt.Sprintf(`
env "release" {
  src = "file://schema.sql"
  migration {
    dir = "file://migrations"
    repo {
      url = %q
      backup = [%q]
    }
  }
  schema {
    repo {
      name = "app-schema"
      url = %q
      backup = [%q]
    }
  }
}
`, test.primary, test.backup, test.primary, test.backup))

			migrationOutput, err := runInDir(ctx, work, binaries.compat, nil,
				"migrate", "push", "app:prod", "--env", "release", "--format", "{{ json . }}")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", migrationOutput))
			migrationDigest := receiptDigest(c, migrationOutput, "app")
			c.Assert(migrationDigest, qt.Matches, "sha256:[0-9a-f]{64}")
			schemaOutput, err := runInDir(ctx, work, binaries.compat, nil,
				"schema", "push", "app-schema", "--tag", "prod", "--version", "20261216070000",
				"--env", "release", "--format", "{{ json . }}")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", schemaOutput))
			schemaDigest := receiptDigest(c, schemaOutput, "app-schema")
			c.Assert(schemaDigest, qt.Matches, "sha256:[0-9a-f]{64}")

			for _, root := range []string{test.primary, test.backup} {
				migrationDir := filepath.Join(c.TempDir(), "migrations")
				out, err := runInDir(ctx, work, binaries.ptah, nil, "migrations", "pull",
					repoPushTestSelector(root, "app:prod"),
					"--out", migrationDir, "--plain-http", "--json")
				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
				c.Assert(out, qt.Contains, migrationDigest)
				sql, err := os.ReadFile(filepath.Join(migrationDir, "20260101000000_init.sql"))
				c.Assert(err, qt.IsNil)
				c.Assert(string(sql), qt.Equals, "CREATE TABLE migrated (id INTEGER PRIMARY KEY);\n")

				snapshot := filepath.Join(c.TempDir(), "schema.hcl")
				out, err = runInDir(ctx, work, binaries.ptah, nil, "schema", "pull",
					repoPushTestSelector(root, "app-schema:20261216070000"),
					"--out", snapshot, "--plain-http", "--json")
				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
				c.Assert(out, qt.Contains, schemaDigest)
				hcl, err := os.ReadFile(snapshot)
				c.Assert(err, qt.IsNil)
				c.Assert(string(hcl), qt.Contains, `table "desired"`)
			}
		})
	}
}

func repoPushTestSelector(root, repository string) string {
	path, query, _ := strings.Cut(root, "?")
	if query == "" {
		return path + "/" + repository
	}
	return path + "/" + repository + "?" + query
}

func receiptDigest(c *qt.C, output, slug string) string {
	c.Helper()
	var receipt struct{ Slug, URL, Digest string }
	c.Assert(json.Unmarshal([]byte(output), &receipt), qt.IsNil)
	c.Assert(receipt.Slug, qt.Equals, slug)
	c.Assert(receipt.URL, qt.Contains, receipt.Digest)
	return receipt.Digest
}

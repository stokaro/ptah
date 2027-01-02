//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	qt "github.com/frankban/quicktest"
	"github.com/opencontainers/go-digest"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/cli/schemapull"
	"ptah.run/internal/cli/schemapush"
	"ptah.run/internal/migrationartifact"
	"ptah.run/internal/ociartifact"
	"ptah.run/migration/migrationfile"
)

// The emulators the object-storage tests run against. Each variable names a
// service, not a database, so it is read here the way PTAH_OCI_TEST_REGISTRY
// is, rather than through internal/dbtarget.
const (
	// s3EndpointEnv is an S3-compatible endpoint, such as SeaweedFS or MinIO,
	// as an http:// URL. It accepts any access key.
	s3EndpointEnv = "PTAH_S3_TEST_ENDPOINT"
	// gcsEmulatorEnv is the host:port of fake-gcs-server, which the Google
	// Cloud Storage client reaches through STORAGE_EMULATOR_HOST.
	gcsEmulatorEnv = "PTAH_GCS_TEST_EMULATOR_HOST"
	// azureConnectionEnv is an Azurite connection string, which the Azure
	// client reads from AZURE_STORAGE_CONNECTION_STRING.
	azureConnectionEnv = "PTAH_AZURE_TEST_CONNECTION_STRING"
)

func requiredTestService(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Skip(name + " is not set")
	}
	return value
}

func uniqueBucketName(c *qt.C) string {
	suffix := make([]byte, 6)
	_, err := rand.Read(suffix)
	c.Assert(err, qt.IsNil)
	return "ptah-" + hex.EncodeToString(suffix)
}

// s3TestBucket is the one bucket the S3 tests share; each test writes
// beneath its own prefix. An emulator such as SeaweedFS reserves storage
// per bucket, so a bucket per test exhausts it over a long run.
const s3TestBucket = "ptah-test"

// s3TestRoot returns a storage root beneath a fresh prefix of the shared
// bucket, creating the bucket on first use. It also gives the process the
// credentials the SDK's default chain reads, which the emulator accepts
// whatever their value.
func s3TestRoot(c *qt.C, endpoint string) string {
	c.Setenv("AWS_ACCESS_KEY_ID", "ptah")
	c.Setenv("AWS_SECRET_ACCESS_KEY", "ptah-secret")
	c.Setenv("AWS_REGION", "us-east-1")
	c.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	cfg, err := config.LoadDefaultConfig(context.Background())
	c.Assert(err, qt.IsNil)
	client := s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.BaseEndpoint = aws.String(endpoint)
		options.UsePathStyle = true
	})
	ensureS3Bucket(c, client)
	return "s3://" + s3TestBucket + "/" + uniqueBucketName(c) + "/registry"
}

func ensureS3Bucket(c *qt.C, client *s3.Client) {
	c.Helper()
	_, err := client.HeadBucket(context.Background(), &s3.HeadBucketInput{Bucket: aws.String(s3TestBucket)})
	if err == nil {
		return
	}
	_, err = client.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(s3TestBucket)})
	c.Assert(err, qt.IsNil)
}

// s3Query is the parameter list a reference into the S3 emulator carries.
func s3Query(endpoint string) string {
	return "?endpoint=" + endpoint + "&use_path_style=true"
}

func gcsTestRoot(c *qt.C, emulatorHost string) string {
	c.Setenv("STORAGE_EMULATOR_HOST", emulatorHost)
	bucket := uniqueBucketName(c)
	// The JSON API's buckets.insert; the emulator takes any project.
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		"http://"+emulatorHost+"/storage/v1/b?project=ptah-test", strings.NewReader(`{"name":"`+bucket+`"}`))
	c.Assert(err, qt.IsNil)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = response.Body.Close() })
	c.Assert(response.StatusCode, qt.Equals, http.StatusOK)
	return "gs://" + bucket + "/registry"
}

func azureTestRoot(c *qt.C, connection string) string {
	c.Setenv("AZURE_STORAGE_CONNECTION_STRING", connection)
	container := uniqueBucketName(c)
	client, err := azblob.NewClientFromConnectionString(connection, nil)
	c.Assert(err, qt.IsNil)
	_, err = client.CreateContainer(context.Background(), container, nil)
	c.Assert(err, qt.IsNil)
	return "azureblob://" + container + "/registry"
}

func writeAtlasMigrationDir(c *qt.C, statements string) string {
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_init.sql"), []byte(statements), 0o600), qt.IsNil)
	return dir
}

// exerciseObjectStore pushes a migration directory to repository, reads it
// back by tag and by digest, and checks that a version is written once.
func exerciseObjectStore(c *qt.C, repository, query string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	first := writeAtlasMigrationDir(c, "CREATE TABLE users (id INTEGER PRIMARY KEY);\n")
	pushed, err := migrationartifact.PushDirectory(ctx, migrationartifact.DirectoryPushOptions{
		Reference: repository + ":prod" + query,
		Directory: first,
		Version:   "v1",
		DirFormat: migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(pushed.Tags, qt.DeepEquals, []string{"v1", "prod"})

	out := filepath.Join(c.TempDir(), "pulled")
	pulled, err := migrationartifact.PullDirectory(ctx, migrationartifact.DirectoryPullOptions{
		Reference:      repository + ":prod" + query,
		Output:         out,
		SkipValidation: true,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(pulled.Artifact.Descriptor.Digest, qt.Equals, pushed.Descriptor.Digest)
	body, err := os.ReadFile(filepath.Join(out, "20260101000000_init.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(string(body), qt.Equals, "CREATE TABLE users (id INTEGER PRIMARY KEY);\n")

	pinned := pushed.Reference.PinnedString(pushed.Descriptor.Digest.String())
	byDigest, err := migrationartifact.PullDirectory(ctx, migrationartifact.DirectoryPullOptions{
		Reference:      pinned,
		Output:         filepath.Join(c.TempDir(), "pinned"),
		SkipValidation: true,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(byDigest.Artifact.Descriptor.Digest, qt.Equals, pushed.Descriptor.Digest)

	second := writeAtlasMigrationDir(c, "CREATE TABLE accounts (id INTEGER PRIMARY KEY);\n")
	_, err = migrationartifact.PushDirectory(ctx, migrationartifact.DirectoryPushOptions{
		Reference: repository + ":next" + query,
		Directory: second,
		Version:   "v1",
		DirFormat: migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.ErrorIs, ociartifact.ErrTagConflict)

	// The refusal above is the check before any tag moves. The conditional
	// write is what holds when two writers pass that check together: the
	// service itself refuses to create v1 again and answers what it holds.
	other, err := migrationartifact.PushDirectory(ctx, migrationartifact.DirectoryPushOptions{
		Reference: repository + ":next" + query,
		Directory: second,
		DirFormat: migrationfile.DirFormatAtlas,
	})
	c.Assert(err, qt.IsNil)
	ref, err := artifactstore.ParseReference(repository + query)
	c.Assert(err, qt.IsNil)
	target, err := artifactstore.Open(ctx, ref)
	c.Assert(err, qt.IsNil)
	held, err := target.TagOnce(ctx, other.Descriptor, "v1")
	c.Assert(err, qt.IsNil)
	c.Assert(held.Digest, qt.Equals, pushed.Descriptor.Digest)
	exerciseBucketDirectory(c, repository+query)
}

// exerciseBucketDirectory reads the repository as the plain objects it is made
// of, which is how a `data "blob_dir"` reads a prefix. Each blob is stored under
// its own digest, so the listing and the reads check themselves, and the size
// limit is one only the service's own listing can trip.
func exerciseBucketDirectory(c *qt.C, location string) {
	c.Helper()
	ref, err := artifactstore.ParseDirectory(location)
	c.Assert(err, qt.IsNil)
	all := func(string) bool { return true }
	limits := artifactstore.DirectoryLimits{Listed: 1000, Files: 1000, FileBytes: 1 << 20, TotalBytes: 1 << 24}

	files, err := artifactstore.ReadDirectory(c.Context(), ref, all, limits)

	c.Assert(err, qt.IsNil)
	stored, computed := blobNames(files)
	c.Assert(stored, qt.Not(qt.HasLen), 0)
	c.Assert(stored, qt.DeepEquals, computed)
	c.Assert(string(files["tags/prod"]), qt.Contains, `"digest"`)

	limits.FileBytes = 1
	_, err = artifactstore.ReadDirectory(c.Context(), ref, all, limits)
	c.Assert(err, qt.ErrorIs, artifactstore.ErrDirectoryLimit)
}

// blobNames returns the names the blobs among files are stored under, and the
// names their contents give them.
func blobNames(files map[string][]byte) (stored, computed []string) {
	for _, name := range slices.Sorted(maps.Keys(files)) {
		if strings.HasPrefix(name, "blobs/") {
			stored = append(stored, name)
			computed = append(computed, "blobs/sha256/"+digest.FromBytes(files[name]).Encoded())
		}
	}
	return stored, computed
}

// TestObjectStorageArtifactsLive runs the artifact push and pull against
// each provider's emulator: the layout, the digest checks and the
// conditional write that keeps a version from being written twice are
// decided by the service, which a fake cannot stand in for.
func TestObjectStorageArtifactsLive(t *testing.T) {
	t.Run("S3", func(t *testing.T) {
		c := qt.New(t)
		endpoint := requiredTestService(t, s3EndpointEnv)
		root := s3TestRoot(c, endpoint)
		exerciseObjectStore(c, root+"/app", s3Query(endpoint))
		exerciseSchemaReceipt(c, root+"/schema:v1"+s3Query(endpoint), "s3")
	})
	t.Run("Google Cloud Storage", func(t *testing.T) {
		c := qt.New(t)
		root := gcsTestRoot(c, requiredTestService(t, gcsEmulatorEnv))
		exerciseObjectStore(c, root+"/app", "")
		exerciseSchemaReceipt(c, root+"/schema:v1", "gs")
	})
	t.Run("Azure Blob Storage", func(t *testing.T) {
		c := qt.New(t)
		root := azureTestRoot(c, requiredTestService(t, azureConnectionEnv))
		exerciseObjectStore(c, root+"/app", "")
		exerciseSchemaReceipt(c, root+"/schema:v1", "azureblob")
	})
}

// exerciseSchemaReceipt verifies the store reported to scripts after a pull.
func exerciseSchemaReceipt(c *qt.C, ref, store string) {
	c.Helper()
	dir := c.TempDir()
	path := filepath.Join(dir, "input.sql")
	c.Assert(os.WriteFile(path, []byte("CREATE TABLE t(id int);"), 0o600), qt.IsNil)
	var output bytes.Buffer
	push := schemapush.NewSchemaPushCommand()
	push.SetOut(&output)
	push.SetArgs([]string{ref, "--schema-file", path, "--dialect", "postgres"})
	c.Assert(push.ExecuteContext(c.Context()), qt.IsNil)
	output.Reset()
	pull := schemapull.NewSchemaPullCommand()
	pull.SetOut(&output)
	pull.SetArgs([]string{ref, "--output", filepath.Join(dir, "schema.hcl"), "--format=json"})
	c.Assert(pull.ExecuteContext(c.Context()), qt.IsNil)
	var receipt struct {
		Source string `json:"source"`
	}
	c.Assert(json.Unmarshal(output.Bytes(), &receipt), qt.IsNil)
	c.Assert(receipt.Source, qt.Equals, store)
}

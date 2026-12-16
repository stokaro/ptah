//go:build integration

package integration_test

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	qt "github.com/frankban/quicktest"
	"google.golang.org/api/option"
	"google.golang.org/api/storage/v1"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

func TestDatasetSnapshotsLoadTheSameRows_HappyPath(t *testing.T) {
	c := qt.New(t)
	dbURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	s3Endpoint := requiredTestService(t, s3EndpointEnv)
	gcsHost := requiredTestService(t, gcsEmulatorEnv)
	azureConnection := requiredTestService(t, azureConnectionEnv)
	work := c.TempDir()
	data := makeDatasetSnapshot(c)
	local := filepath.Join(work, "dataset.zip")
	c.Assert(os.WriteFile(local, data, 0o600), qt.IsNil)

	s3Object := snapshotObjectPath(c, s3TestRoot(c, s3Endpoint)+s3Query(s3Endpoint))
	publishS3Snapshot(c, s3Endpoint, s3Object, data)
	gcsObject := snapshotObjectPath(c, gcsTestRoot(c, gcsHost))
	publishGCSSnapshot(c, gcsHost, gcsObject, data)
	azureObject := snapshotObjectPath(c, azureTestRoot(c, azureConnection))
	publishAzureSnapshot(c, azureConnection, azureObject, data)

	sources := []struct{ name, path string }{
		{"local", local}, {"S3", s3Object.String()}, {"GCS", gcsObject.String()}, {"Azure", azureObject.String()},
	}
	for _, source := range sources {
		t.Run(source.name, func(t *testing.T) {
			c := qt.New(t)
			tests := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(tests, "snapshot.yaml"), []byte(`
cases:
  - name: load a snapshot
    steps:
      - exec: CREATE TABLE widgets (id integer PRIMARY KEY)
      - dataset:
          snapshot: `+quoteDatasetSnapshotSource(source.path)+`
      - assert:
          query: SELECT count(*) FROM widgets WHERE id = 7
          scalar: "1"
      - name: profile
        exec: SELECT count(*) FROM widgets
        profile: true
`), 0o600), qt.IsNil)
			cmd := root.NewRootCommand()
			var out, diag bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&diag)
			cmd.SetArgs([]string{"migrations", "test", "--db-url", dbURL, "--dir", tests, "--profile", "--report", "json"})

			err := cmd.Execute()

			c.Assert(err, qt.IsNil, qt.Commentf("%s\n%s", out.String(), diag.String()))
			c.Assert(out.String(), qt.Contains, `"rows_loaded": 1`)
			c.Assert(out.String(), qt.Contains, `"snapshot_sha256":`)
		})
	}
}

func quoteDatasetSnapshotSource(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func makeDatasetSnapshot(c *qt.C) []byte {
	c.Helper()
	var data bytes.Buffer
	archive := zip.NewWriter(&data)
	manifest, err := archive.Create("dataset.yaml")
	c.Assert(err, qt.IsNil)
	_, err = manifest.Write([]byte("seed: 8\ntables:\n  - table: widgets\n    csv: widgets.csv\n"))
	c.Assert(err, qt.IsNil)
	csv, err := archive.Create("widgets.csv")
	c.Assert(err, qt.IsNil)
	_, err = csv.Write([]byte("id\n7\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(archive.Close(), qt.IsNil)
	return data.Bytes()
}

func snapshotObjectPath(c *qt.C, storageRoot string) artifactstore.Reference {
	c.Helper()
	path, query, hasQuery := strings.Cut(storageRoot, "?")
	path += "/dataset.zip"
	if hasQuery {
		path += "?" + query
	}
	ref, err := artifactstore.ParseRoot(path)
	c.Assert(err, qt.IsNil)
	return ref
}

func publishS3Snapshot(c *qt.C, endpoint string, ref artifactstore.Reference, snapshot []byte) {
	c.Helper()
	ctx := c.Context()
	cfg, err := config.LoadDefaultConfig(ctx)
	c.Assert(err, qt.IsNil)
	client := s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.BaseEndpoint = aws.String(endpoint)
		options.UsePathStyle = true
	})
	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(ref.Bucket()), Key: aws.String(ref.Path()), Body: bytes.NewReader(snapshot),
	})
	c.Assert(err, qt.IsNil)
}

func publishGCSSnapshot(c *qt.C, host string, ref artifactstore.Reference, snapshot []byte) {
	c.Helper()
	ctx := c.Context()
	client, err := storage.NewService(ctx, option.WithEndpoint("http://"+host+"/storage/v1/"), option.WithoutAuthentication())
	c.Assert(err, qt.IsNil)
	_, err = client.Objects.Insert(ref.Bucket(), &storage.Object{Name: ref.Path()}).
		Media(bytes.NewReader(snapshot)).Context(ctx).Do()
	c.Assert(err, qt.IsNil)
}

func publishAzureSnapshot(c *qt.C, connection string, ref artifactstore.Reference, snapshot []byte) {
	c.Helper()
	client, err := azblob.NewClientFromConnectionString(connection, nil)
	c.Assert(err, qt.IsNil)
	_, err = client.UploadBuffer(c.Context(), ref.Bucket(), ref.Path(), snapshot, nil)
	c.Assert(err, qt.IsNil)
}

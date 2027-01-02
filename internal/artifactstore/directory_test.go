package artifactstore_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/blobtest"
)

func isSQL(name string) bool { return strings.HasSuffix(name, ".sql") || name == "atlas.sum" }

var roomy = artifactstore.DirectoryLimits{Listed: 100, Files: 100, FileBytes: 1 << 10, TotalBytes: 1 << 20}

func readDirectory(c *qt.C, raw string, limits artifactstore.DirectoryLimits) (map[string][]byte, error) {
	c.Helper()
	ref, err := artifactstore.ParseDirectory(raw)
	c.Assert(err, qt.IsNil)
	return artifactstore.ReadDirectory(c.Context(), ref, isSQL, limits)
}

// The same files read the same through each provider's own protocol: several
// pages of listing, a nested file, a folder marker, and the objects outside the
// prefix and outside what the caller reads.
func TestReadDirectory_HappyPath(t *testing.T) {
	objects := map[string]string{
		"team/migrations/":                 "",
		"team/migrations/1_users & co.sql": "CREATE TABLE users (id INT);\n",
		"team/migrations/2_orders.sql":     "CREATE TABLE orders (id INT);\n",
		"team/migrations/archive/0.sql":    "SELECT 1;\n",
		"team/migrations/atlas.sum":        "h1:x\n",
		"team/migrations/README.md":        "not read",
		"team/migrations-old/1_users.sql":  "another directory",
	}
	for _, provider := range blobtest.Providers() {
		t.Run(string(provider), func(t *testing.T) {
			c := qt.New(t)
			server := blobtest.Start(c, provider, objects)

			files, err := readDirectory(c, server.Reference("team/migrations/"), roomy)

			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.DeepEquals, map[string][]byte{
				"1_users & co.sql": []byte("CREATE TABLE users (id INT);\n"),
				"2_orders.sql":     []byte("CREATE TABLE orders (id INT);\n"),
				"archive/0.sql":    []byte("SELECT 1;\n"),
				"atlas.sum":        []byte("h1:x\n"),
			})
			c.Assert(server.Read(), qt.DeepEquals, []string{
				"team/migrations/1_users & co.sql", "team/migrations/2_orders.sql", "team/migrations/archive/0.sql", "team/migrations/atlas.sum",
			})
		})
	}
}

func TestReadDirectory_WholeBucket_HappyPath(t *testing.T) {
	c := qt.New(t)
	server := blobtest.Start(c, blobtest.GCS, map[string]string{"1.sql": "SELECT 1;\n"})

	files, err := readDirectory(c, server.Reference(""), roomy)

	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.DeepEquals, map[string][]byte{"1.sql": []byte("SELECT 1;\n")})
}

// A limit is checked against the listing, so a directory over it costs no read.
func TestReadDirectory_Limits_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		limits artifactstore.DirectoryLimits
		want   string
	}{
		{
			name: "objects", limits: artifactstore.DirectoryLimits{Listed: 2, Files: 100, FileBytes: 100, TotalBytes: 100},
			want: `read directory s3://.*: directory limit exceeded: more than 2 objects are below the prefix`,
		},
		{
			name: "files", limits: artifactstore.DirectoryLimits{Listed: 100, Files: 1, FileBytes: 100, TotalBytes: 100},
			want: `read directory s3://.*: directory limit exceeded: more than 1 files`,
		},
		{
			name: "the size of a file", limits: artifactstore.DirectoryLimits{Listed: 100, Files: 100, FileBytes: 9, TotalBytes: 100},
			want: `read directory s3://.*: directory limit exceeded: 2.sql is 10 bytes, and a file may have 9`,
		},
		{
			name: "the size of all files", limits: artifactstore.DirectoryLimits{Listed: 100, Files: 100, FileBytes: 100, TotalBytes: 14},
			want: `read directory s3://.*: directory limit exceeded: the files are more than 14 bytes together`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := blobtest.Start(c, blobtest.S3, map[string]string{"m/1.sql": "12345", "m/2.sql": "1234567890", "m/notes": "x"})

			files, err := readDirectory(c, server.Reference("m"), test.limits)

			c.Assert(err, qt.ErrorIs, artifactstore.ErrDirectoryLimit)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(files, qt.IsNil)
			c.Assert(server.Read(), qt.HasLen, 0)
		})
	}
}

// An object can grow after it was listed, so the bytes that arrive count too.
func TestReadDirectory_TotalOfWhatWasRead_FailurePath(t *testing.T) {
	c := qt.New(t)
	server := blobtest.Start(c, blobtest.S3, map[string]string{"m/1.sql": "12345", "m/2.sql": "12345"})
	server.ListSize(1)

	files, err := readDirectory(c, server.Reference("m"), artifactstore.DirectoryLimits{Listed: 100, Files: 100, FileBytes: 100, TotalBytes: 9})

	c.Assert(err, qt.ErrorIs, artifactstore.ErrDirectoryLimit)
	c.Assert(err, qt.ErrorMatches, `read directory s3://.*: directory limit exceeded: the files are more than 9 bytes together`)
	c.Assert(files, qt.IsNil)
	c.Assert(server.Read(), qt.HasLen, 2)
}

// The objects of a directory have no checksum that Ptah asked for, which the
// AWS client would log for each of them on standard error.
func TestReadDirectory_LogsNothing(t *testing.T) {
	c := qt.New(t)
	captured, err := os.Create(filepath.Join(c.TempDir(), "stderr"))
	c.Assert(err, qt.IsNil)
	previous := os.Stderr
	c.Cleanup(func() { os.Stderr = previous; c.Check(captured.Close(), qt.IsNil) })
	os.Stderr = captured
	server := blobtest.Start(c, blobtest.S3, map[string]string{"m/1.sql": "SELECT 1;"})

	_, err = readDirectory(c, server.Reference("m"), roomy)

	c.Assert(err, qt.IsNil)
	written, err := os.ReadFile(captured.Name())
	c.Assert(err, qt.IsNil)
	c.Assert(string(written), qt.Equals, "")
}

// A bucket has no empty directory, so nothing below the prefix is a mistake in
// the prefix and not an empty history.
func TestReadDirectory_NothingBelowThePrefix_FailurePath(t *testing.T) {
	for _, provider := range blobtest.Providers() {
		t.Run(string(provider), func(t *testing.T) {
			c := qt.New(t)
			server := blobtest.Start(c, provider, map[string]string{"migrations/1.sql": "SELECT 1;\n"})

			files, err := readDirectory(c, server.Reference("migration"), roomy)

			c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
			c.Assert(err, qt.ErrorMatches, `read directory `+string(provider)+`://.*: no object is below the prefix: file does not exist`)
			c.Assert(files, qt.IsNil)
		})
	}
}

func TestParseDirectory_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "a tag", raw: "s3://bucket/app:v1", want: `.*names a tag or a digest, and a directory of files has neither`},
		{name: "a local path", raw: "file://migrations", want: `.*does not use one of the schemes s3://, gs://, azureblob://`},
		{name: "two slashes", raw: "s3://bucket/app//", want: `.*has the path segment "".*`},
		{name: "a parameter nothing reads", raw: "gs://bucket/app?profile=x", want: `.*carries the parameter "profile", which gs:// does not read.*`},
		{name: "credentials", raw: "s3://key:hunter2@bucket/app", want: `.*an object-storage reference carries no credentials.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := artifactstore.ParseDirectory(test.raw)
			c.Assert(err, qt.ErrorIs, artifactstore.ErrInvalidReference)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), "hunter2")
		})
	}
}

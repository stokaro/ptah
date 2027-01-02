package atlas_test

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/blobtest"
	"ptah.run/internal/cli/atlas"
)

const blobMigration = "20260101000000_users.sql"

// hashedMigrations is a migration directory with its atlas.sum, as the objects
// a sync of it puts below prefix.
func hashedMigrations(c *qt.C, prefix string) map[string]string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, blobMigration), []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	hashed := runTree(atlas.NewCompatCommand("atlas"), "migrate", "hash", "--dir", "file://"+filepath.ToSlash(dir))
	c.Assert(hashed.code, qt.Equals, 0, qt.Commentf("%s", hashed.stderr))
	objects := map[string]string{prefix + "README.md": "synced with the rest"}
	for _, name := range []string{blobMigration, "atlas.sum"} {
		contents, err := os.ReadFile(filepath.Join(dir, name))
		c.Assert(err, qt.IsNil)
		objects[prefix+name] = string(contents)
	}
	return objects
}

// blobProject writes the project of stokaro/ptah#8894 into the working
// directory, with reference as the url of the data source.
func blobProject(c *qt.C, reference string) {
	c.Helper()
	c.Chdir(c.TempDir())
	c.Assert(os.WriteFile("blob.hcl", []byte(`data "blob_dir" "m" {
  url = "`+reference+`"
}
env "p" {
  url = "sqlite://a.db"
  migration { dir = data.blob_dir.m.url }
}
env "other" {
  url = "sqlite://b.db"
}
`), 0o600), qt.IsNil)
}

// A plain directory in a bucket applies as a local one does, over each
// provider's own protocol and with nothing but the files it reads.
func TestCompatBlobDir_HappyPath(t *testing.T) {
	for _, provider := range blobtest.Providers() {
		t.Run(string(provider), func(t *testing.T) {
			c := qt.New(t)
			server := blobtest.Start(c, provider, hashedMigrations(c, "team/migrations/"))
			blobProject(c, server.Reference("team/migrations"))

			pending := runTree(atlas.NewCompatCommand("atlas"), "migrate", "status", "-c", "file://blob.hcl", "--env", "p")
			applied := runTree(atlas.NewCompatCommand("atlas"), "migrate", "apply", "-c", "file://blob.hcl", "--env", "p")
			status := runTree(atlas.NewCompatCommand("atlas"), "migrate", "status", "-c", "file://blob.hcl", "--env", "p")

			c.Assert(pending.code, qt.Equals, 0, qt.Commentf("%s", pending.stderr))
			c.Assert(pending.stdout, qt.Contains, "PENDING")
			c.Assert(applied.code, qt.Equals, 0, qt.Commentf("%s%s", applied.stdout, applied.stderr))
			c.Assert(applied.stdout, qt.Contains, "20260101000000")
			c.Assert(status.stdout, qt.Contains, "OK")
			c.Assert(server.Read(), qt.Not(qt.Contains), "team/migrations/README.md")
		})
	}
}

// Objects that are no migrations are an empty history, as in a local directory,
// and the run says so: a wrong prefix looks the same.
func TestCompatBlobDir_WarnsAboutAPrefixWithoutMigrations(t *testing.T) {
	c := qt.New(t)
	server := blobtest.Start(c, blobtest.S3, map[string]string{"m/README.md": "notes", "m/atlas.sum": "h1:x\n"})
	blobProject(c, server.Reference("m"))
	var log bytes.Buffer
	previous := slog.Default()
	c.Cleanup(func() { slog.SetDefault(previous) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))

	runTree(atlas.NewCompatCommand("atlas"), "migrate", "status", "-c", "file://blob.hcl", "--env", "p")

	c.Assert(log.String(), qt.Contains, `level=WARN msg="no object below the prefix is a migration file, so the directory reads as an empty history" directory="s3://`)
}

// A project file is read by every verb. One whose env does not use the
// directory asks the bucket for nothing.
func TestCompatBlobDir_IsReadOnlyWhereItIsUsed(t *testing.T) {
	c := qt.New(t)
	server := blobtest.Start(c, blobtest.S3, hashedMigrations(c, "m/"))
	blobProject(c, server.Reference("m"))

	got := runTree(atlas.NewCompatCommand("atlas"), "schema", "inspect", "-c", "file://blob.hcl", "--env", "other")

	c.Assert(got.code, qt.Equals, 0, qt.Commentf("%s", got.stderr))
	c.Assert(server.Requests(), qt.Equals, 0)
}

// The sum beside the files is checked as it is for a local directory, before
// the database is changed.
func TestCompatBlobDir_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		change func(map[string]string)
		prefix string
		args   []string
		want   string
	}{
		{
			name: "a file changed after the sum",
			change: func(objects map[string]string) {
				objects["m/"+blobMigration] = "CREATE TABLE admins (id INTEGER PRIMARY KEY);\n"
			},
			prefix: "m", args: []string{"migrate", "apply"}, want: "checksum mismatch",
		},
		{
			name:   "no sum",
			change: func(objects map[string]string) { delete(objects, "m/atlas.sum") },
			prefix: "m", args: []string{"migrate", "apply"}, want: "checksum file not found",
		},
		{
			name: "a prefix that holds nothing", change: func(map[string]string) {},
			prefix: "migration", args: []string{"migrate", "status"}, want: "no object is below the prefix",
		},
		{
			name: "a verb that writes the directory", change: func(map[string]string) {},
			prefix: "m", args: []string{"migrate", "new", "next"}, want: "came from a bucket, which Ptah reads and does not write back to",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			objects := hashedMigrations(c, "m/")
			test.change(objects)
			server := blobtest.Start(c, blobtest.S3, objects)
			blobProject(c, server.Reference(test.prefix))

			got := runTree(atlas.NewCompatCommand("atlas"), append(test.args, "-c", "file://blob.hcl", "--env", "p")...)

			c.Assert(got.code, qt.Equals, 1, qt.Commentf("%s", got.stdout))
			c.Assert(got.stdout+got.stderr, qt.Contains, test.want)
			_, err := os.Stat("a.db")
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// Strict mode gives the answer of the pinned community binary, which has no
// handler for the data source and refuses a file that declares one, whichever
// env is selected.
func TestCompatBlobDir_StrictRefusesTheDeclaration_FailurePath(t *testing.T) {
	c := qt.New(t)
	server := blobtest.Start(c, blobtest.S3, hashedMigrations(c, "m/"))
	blobProject(c, server.Reference("m"))

	got := runTree(atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.StrictCE()),
		"schema", "inspect", "-c", "file://blob.hcl", "--env", "other")

	c.Assert(got, qt.Equals, compatRun{stderr: "Error: missing data source handler for \"blob_dir\"\n", code: 1})
	c.Assert(server.Requests(), qt.Equals, 0)
}

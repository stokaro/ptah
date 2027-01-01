package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

func blobDirProject(url string) []byte {
	return []byte("data \"blob_dir\" \"m\" {\n  url = " + url + "\n}\nenv \"prod\" {\n  url = \"sqlite://a.db\"\n" +
		"  migration {\n    dir = data.blob_dir.m.url\n  }\n}\n")
}

// The directory is registered as read-only, and the bucket is not asked while
// the file is parsed: nothing here can answer for it.
func TestAtlasBlobDir_HappyPath(t *testing.T) {
	c := qt.New(t)

	cfg, err := projectconfig.ParseAtlas(blobDirProject(`"s3://bucket/app/migrations/?region=us-east-1"`), "atlas.hcl", "prod")

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.Migration.Dir, qt.Equals, "mem:///blob_dir/m")
	source, ok := cfg.MigrationDirectorySource(cfg.Migration.Dir)
	c.Assert(ok, qt.IsTrue)
	c.Assert(source.ReadOnly, qt.IsTrue)
	c.Assert(source.Path, qt.Equals, "s3://bucket/app/migrations?region=us-east-1")
}

func TestAtlasBlobDir_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		url  string
		opts projectconfig.AtlasLoadOptions
		want string
	}{
		{name: "a local directory", url: `"file://migrations"`, want: `data\.blob_dir\.m: reading the url: .*does not use one of the schemes s3://, gs://, azureblob://`},
		{name: "an artifact", url: `"s3://bucket/app:v1"`, want: `data\.blob_dir\.m: reading the url: .*names a tag or a digest, and a directory of files has neither`},
		{name: "credentials", url: `"s3://key:hunter2@bucket/app"`, want: `data\.blob_dir\.m: reading the url: .*carries no credentials.*`},
		{name: "a number", url: `7`, want: `.*"url" at atlas\.hcl:2.*`},
		{
			name: "community compatibility", url: `"s3://bucket/app"`, opts: projectconfig.AtlasLoadOptions{RejectBlobDir: true},
			want: `missing data source handler for "blob_dir"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.opts.EnvName = "prod"

			_, err := projectconfig.ParseAtlasWithOptions(blobDirProject(test.url), "atlas.hcl", test.opts)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), "hunter2")
		})
	}
}

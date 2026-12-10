package artifactstore_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/artifactstore"
)

func TestParseReference_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		raw          string
		wantString   string
		wantPath     string
		wantSelector string
	}{
		{
			name:         "an S3 tag with parameters in canonical order",
			raw:          "s3://bucket/teams/app:v1?region=us-east-1&endpoint=http://127.0.0.1:9000&use_path_style=true",
			wantString:   "s3://bucket/teams/app:v1?endpoint=http%3A%2F%2F127.0.0.1%3A9000&region=us-east-1&use_path_style=true",
			wantPath:     "teams/app",
			wantSelector: "v1",
		},
		{
			name:         "the canonical form parses back to itself",
			raw:          "s3://bucket/teams/app@sha256:" + sixtyFourHex + "?endpoint=http%3A%2F%2F127.0.0.1%3A9000",
			wantString:   "s3://bucket/teams/app@sha256:" + sixtyFourHex + "?endpoint=http%3A%2F%2F127.0.0.1%3A9000",
			wantPath:     "teams/app",
			wantSelector: "sha256:" + sixtyFourHex,
		},
		{
			name:         "a Google Cloud Storage repository with no selector",
			raw:          "gs://bucket/app",
			wantString:   "gs://bucket/app",
			wantPath:     "app",
			wantSelector: "",
		},
		{
			name:         "an Azure tag and digest, where the digest selects",
			raw:          "azureblob://container/app:prod@sha256:" + sixtyFourHex + "?storage_account=acct",
			wantString:   "azureblob://container/app:prod@sha256:" + sixtyFourHex + "?storage_account=acct",
			wantPath:     "app",
			wantSelector: "sha256:" + sixtyFourHex,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ref, err := artifactstore.ParseReference(test.raw)
			c.Assert(err, qt.IsNil)
			c.Assert(ref.String(), qt.Equals, test.wantString)
			c.Assert(ref.Path(), qt.Equals, test.wantPath)
			c.Assert(ref.Selector(), qt.Equals, test.wantSelector)
		})
	}
}

const sixtyFourHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestParseReference_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{name: "a parameter the scheme does not read", raw: "s3://bucket/app?storage_account=x", wantErr: `.*carries the parameter "storage_account", which s3:// does not read; it reads endpoint, profile, region, use_path_style`},
		{name: "a profile on Azure", raw: "azureblob://container/app?profile=dev", wantErr: `.*carries the parameter "profile", which azureblob:// does not read; it reads storage_account`},
		{
			name:    "a storage account that is not a host label",
			raw:     "azureblob://container/app?storage_account=127.0.0.1:1%2Fx",
			wantErr: `.*has storage_account="127.0.0.1:1/x"; an Azure storage account name is 3 to 24 lowercase letters and digits`,
		},
		{name: "a storage account too short", raw: "azureblob://container/app?storage_account=ab", wantErr: `.*3 to 24 lowercase letters and digits`},
		{name: "a parameter on Google Cloud Storage", raw: "gs://bucket/app?region=x", wantErr: `.*which gs:// does not read; it reads no parameters`},
		{name: "credentials in the reference", raw: "s3://key:secret@bucket/app", wantErr: `.*carries no credentials.*`},
		{name: "a bucket and no repository", raw: "s3://bucket", wantErr: `.*names a bucket and no repository path`},
		{name: "an escape in the key path", raw: "s3://bucket/te%2Fams/app", wantErr: `.*carries an escape.*`},
		{name: "a parent segment", raw: "s3://bucket/../app", wantErr: `.*has the path segment "\.\.".*`},
		{name: "a malformed tag", raw: "s3://bucket/app:-v1", wantErr: `.*has the tag "-v1", which is not a valid OCI tag`},
		{name: "a malformed digest", raw: "s3://bucket/app@sha256:12", wantErr: `.*has the digest "sha256:12".*`},
		{name: "a non-boolean path style", raw: "s3://bucket/app?use_path_style=maybe", wantErr: `.*use_path_style="maybe", which is not a boolean`},
		{name: "an endpoint without a scheme", raw: "s3://bucket/app?endpoint=ftp://127.0.0.1:9000", wantErr: `.*endpoint must be an http:// or https:// URL`},
		{name: "a repeated parameter", raw: "s3://bucket/app?region=a&region=b", wantErr: `.*must carry the parameter "region" once, with a value`},
		{name: "an unsupported scheme", raw: "ecr://bucket/app", wantErr: `.*does not use one of the schemes s3://, gs://, azureblob://`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ref, err := artifactstore.ParseReference(test.raw)
			c.Assert(err, qt.ErrorIs, artifactstore.ErrInvalidReference)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(ref, qt.Equals, artifactstore.Reference{})
		})
	}
}

// TestParseReference_RefusalRepeatsNoSecret holds every refusal to the rule
// that a value which may be a secret is not echoed. A reference copied from a
// cloud console carries a shared access signature in its query, and one
// written by hand can carry an access key in its authority.
func TestParseReference_RefusalRepeatsNoSecret(t *testing.T) {
	const endpointUserinfo = "key:SECRET"
	tests := []struct {
		name string
		raw  string
	}{
		{name: "an unknown parameter", raw: "azureblob://container/app?sv=2024-11-04&sig=SECRET"},
		{name: "an escape beside a signature", raw: "azureblob://container/te%2Fams/app?sig=SECRET"},
		{name: "surrounding space", raw: " azureblob://container/app?sig=SECRET"},
		{name: "credentials beside an escape", raw: "s3://key:SECRET@bucket/te%2Fams/app"},
		{name: "credentials in a reference that does not parse", raw: "s3://key:SECRET@bucket/app\x7f"},
		{name: "credentials in the endpoint", raw: "s3://bucket/app?endpoint=http://" + endpointUserinfo + "@127.0.0.1:9000"},
		{name: "a malformed tag beside a signature", raw: "azureblob://container/app:-v1?sig=SECRET"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := artifactstore.ParseReference(test.raw)
			c.Assert(err, qt.ErrorIs, artifactstore.ErrInvalidReference)
			c.Assert(err.Error(), qt.Not(qt.Contains), "SECRET")
		})
	}
}

func TestParseRoot_HappyPath(t *testing.T) {
	c := qt.New(t)
	root, err := artifactstore.ParseRoot("s3://bucket/registry?region=us-east-1")
	c.Assert(err, qt.IsNil)
	joined, err := root.Join("app")
	c.Assert(err, qt.IsNil)
	selected, err := joined.WithSelector("prod")
	c.Assert(err, qt.IsNil)
	c.Assert(selected.String(), qt.Equals, "s3://bucket/registry/app:prod?region=us-east-1")

	bucketRoot, err := artifactstore.ParseRoot("gs://bucket")
	c.Assert(err, qt.IsNil)
	joined, err = bucketRoot.Join("app")
	c.Assert(err, qt.IsNil)
	c.Assert(joined.String(), qt.Equals, "gs://bucket/app")
}

func TestParseRoot_FailurePath(t *testing.T) {
	c := qt.New(t)
	root, err := artifactstore.ParseRoot("s3://bucket/registry:v1")
	c.Assert(err, qt.ErrorIs, artifactstore.ErrInvalidReference)
	c.Assert(err, qt.ErrorMatches, `.*names a tag or a digest; a storage root names where repositories live.*`)
	c.Assert(root, qt.Equals, artifactstore.Reference{})
}

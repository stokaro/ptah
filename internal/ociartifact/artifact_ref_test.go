package ociartifact_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/ociartifact"
)

func TestIsArtifactRef(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want bool
	}{
		{name: "a registry reference", raw: "oci://ghcr.io/acme/schema:v1", want: true},
		{name: "a registry reference with padding", raw: "  oci://ghcr.io/acme/schema:v1", want: true},
		{name: "an S3 reference", raw: "s3://bucket/acme/schema:v1?region=us-east-1", want: true},
		{name: "a Google Cloud Storage reference", raw: "gs://bucket/acme/schema:v1", want: true},
		{name: "an Azure Blob Storage reference", raw: "azureblob://container/acme/schema:v1", want: true},
		{name: "a relative path", raw: "schema.hcl", want: false},
		{name: "a file URL", raw: "file://schema.hcl", want: false},
		{name: "an HTTPS URL", raw: "https://example.com/schema.hcl", want: false},
		{name: "a scheme Ptah has no store for", raw: "ftp://bucket/acme/schema:v1", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(ociartifact.IsArtifactRef(test.raw), qt.Equals, test.want)
		})
	}
}

func TestParseArtifactRef_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		wantString string
		wantObject bool
		wantKind   string
		wantTag    string
		wantDigest bool
	}{
		{
			name:       "a registry reference",
			raw:        "oci://ghcr.io/acme/schema:v1",
			wantString: "oci://ghcr.io/acme/schema:v1",
			wantKind:   "oci",
			wantTag:    "v1",
		},
		{
			name:       "a bucket reference with a tag",
			raw:        "gs://bucket/acme/schema:v1",
			wantString: "gs://bucket/acme/schema:v1",
			wantObject: true,
			wantKind:   "gs",
			wantTag:    "v1",
		},
		{
			name:       "a bucket reference with no selector reads latest",
			raw:        "s3://bucket/acme/schema?region=us-east-1",
			wantString: "s3://bucket/acme/schema:latest?region=us-east-1",
			wantObject: true,
			wantKind:   "s3",
			wantTag:    "latest",
		},
		{
			name:       "a bucket reference pinned by digest",
			raw:        "azureblob://container/acme/schema@sha256:" + sixtyFourHex,
			wantString: "azureblob://container/acme/schema@sha256:" + sixtyFourHex,
			wantObject: true,
			wantKind:   "azureblob",
			wantDigest: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ref, err := ociartifact.ParseArtifactRef(test.raw)
			c.Assert(err, qt.IsNil)
			c.Assert(ref.String(), qt.Equals, test.wantString)
			c.Assert(ref.IsObjectStorage(), qt.Equals, test.wantObject)
			c.Assert(ref.StoreKind(), qt.Equals, test.wantKind)
			c.Assert(ref.Tag(), qt.Equals, test.wantTag)
			c.Assert(ref.IsDigest(), qt.Equals, test.wantDigest)
		})
	}
}

func TestParseArtifactRef_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{name: "a path", raw: "schema.hcl", wantErr: `invalid OCI reference: expected oci:// prefix`},
		{name: "a padded registry reference", raw: " oci://ghcr.io/acme/schema:v1", wantErr: `invalid OCI reference: reference must not be empty or contain surrounding whitespace`},
		{name: "a bucket reference with no repository", raw: "gs://bucket", wantErr: `.*gs://bucket.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ref, err := ociartifact.ParseArtifactRef(test.raw)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(ref, qt.Equals, ociartifact.Reference{})
		})
	}
}

const sixtyFourHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

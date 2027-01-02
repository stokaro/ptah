package atlasregistry_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasregistry"
)

// An atlas.hcl repo block names the storage an atlas:// reference resolves
// beneath; PTAH_ATLAS_REGISTRY names it when the block does not.

func TestResolveIn_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		raw         string
		storage     atlasregistry.Storage
		wantLoc     string
		wantBackups []string
	}{
		{
			name:    "an S3 root keeps its parameters behind the tag",
			raw:     "atlas://app?tag=prod",
			storage: atlasregistry.Storage{URL: "s3://bucket/registry?region=us-east-1"},
			wantLoc: "s3://bucket/registry/app:prod?region=us-east-1",
		},
		{
			name:    "a version is the tag a bucket path takes",
			raw:     "atlas://team/app?version=20260101",
			storage: atlasregistry.Storage{URL: "gs://bucket"},
			wantLoc: "gs://bucket/team/app:20260101",
		},
		{
			name:    "an oci root maps onto the OCI push and pull",
			raw:     "atlas://app",
			storage: atlasregistry.Storage{URL: "oci://registry.example/acme/"},
			wantLoc: "oci://registry.example/acme/app:latest",
		},
		{
			name:    "an ecr root",
			raw:     "atlas://app?tag=prod",
			storage: atlasregistry.Storage{URL: "ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/team/"},
			wantLoc: "ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/team/app:prod",
		},
		{
			name: "an ecr root keeps its role behind the tag, and a registry alone is a root",
			raw:  "atlas://app",
			storage: atlasregistry.Storage{
				URL:     "ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com?role_arn=arn:aws:iam::210987654321:role/ci",
				Backups: []string{"ecr://123456789012.dkr.ecr.eu-west-1.amazonaws.com/mirror?role_arn=arn:aws:iam::210987654321:role/ci"},
			},
			wantLoc:     "ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/app:latest?role_arn=arn:aws:iam::210987654321:role/ci",
			wantBackups: []string{"ecr://123456789012.dkr.ecr.eu-west-1.amazonaws.com/mirror/app?role_arn=arn:aws:iam::210987654321:role/ci"},
		},
		{
			name: "backups resolve the same repository without a selector",
			raw:  "atlas://app?tag=prod",
			storage: atlasregistry.Storage{
				URL:     "s3://primary/registry?region=eu-west-1",
				Backups: []string{"azureblob://backup/atlas?storage_account=acct", "oci://registry.example/mirror"},
			},
			wantLoc:     "s3://primary/registry/app:prod?region=eu-west-1",
			wantBackups: []string{"azureblob://backup/atlas/app?storage_account=acct", "oci://registry.example/mirror/app"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(atlasregistry.NamespaceEnvVar, "")
			resolved, err := atlasregistry.ResolveIn(test.raw, test.storage)
			c.Assert(err, qt.IsNil)
			c.Assert(resolved.Location, qt.Equals, test.wantLoc)
			c.Assert(resolved.Backups, qt.DeepEquals, test.wantBackups)
		})
	}
}

func TestResolveIn_BackupsMirrorTheNamespaceWhenNoURLIsDeclared(t *testing.T) {
	c := qt.New(t)
	c.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")
	resolved, err := atlasregistry.ResolveIn("atlas://app?tag=prod", atlasregistry.Storage{Backups: []string{"gs://backup"}})
	c.Assert(err, qt.IsNil)
	c.Assert(resolved.Location, qt.Equals, "oci://ghcr.io/acme/app:prod")
	c.Assert(resolved.Backups, qt.DeepEquals, []string{"gs://backup/app"})
}

func TestResolveIn_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		namespace string
		storage   atlasregistry.Storage
		wantErr   string
	}{
		{
			name:      "a repo url beside PTAH_ATLAS_REGISTRY is refused, not ranked",
			namespace: "ghcr.io/acme",
			storage:   atlasregistry.Storage{URL: "s3://bucket/registry"},
			wantErr:   `atlas:// references resolve against one storage, and two are named: the atlas.hcl repo url s3://bucket/registry and PTAH_ATLAS_REGISTRY=ghcr.io/acme; unset PTAH_ATLAS_REGISTRY or remove the repo url`,
		},
		{
			name:    "an unsupported scheme",
			storage: atlasregistry.Storage{URL: "ftp://files.example/registry"},
			wantErr: `the repository storage "ftp://files.example/registry" uses the scheme "ftp", which Ptah does not support; the supported schemes are oci://, ecr://, s3://, gs:// and azureblob://`,
		},
		{
			name:    "an unsupported backup scheme",
			storage: atlasregistry.Storage{URL: "gs://bucket", Backups: []string{"file:///backups"}},
			wantErr: `the repository storage "file:///backups" uses the scheme "file", which Ptah does not support; .*`,
		},
		{
			name:    "credentials in an oci root",
			storage: atlasregistry.Storage{URL: "oci://deploy@ghcr.io/acme"},
			wantErr: `the repository storage oci://redacted@ghcr.io/acme carries credentials; .*`,
		},
		{
			name:    "credentials in an ecr root, which are not repeated",
			storage: atlasregistry.Storage{URL: "ecr://deploy@123456789012.dkr.ecr.us-east-1.amazonaws.com/acme"},
			wantErr: `the repository storage ecr://redacted@123456789012.dkr.ecr.us-east-1.amazonaws.com/acme: invalid ecr:// reference: it carries credentials; .*`,
		},
		{
			name:    "an ecr root with a tag",
			storage: atlasregistry.Storage{URL: "ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/acme:v1"},
			wantErr: `the repository storage ecr://.*`,
		},
		{
			name:    "an ecr root outside AWS",
			storage: atlasregistry.Storage{URL: "ecr://registry.example/acme"},
			wantErr: `the repository storage ecr://registry.example/acme: invalid ecr:// reference: "registry.example" is not the host of a private registry, .*`,
		},
		{
			name:    "a parameter the bucket scheme does not read",
			storage: atlasregistry.Storage{URL: "gs://bucket?region=us"},
			wantErr: `.*carries the parameter "region", which gs:// does not read.*`,
		},
		{
			name:    "a query on an oci root, whose value is not repeated",
			storage: atlasregistry.Storage{URL: "oci://ghcr.io/acme?token=SECRET"},
			wantErr: `the repository storage oci://ghcr.io/acme\?token=REDACTED carries a query or a fragment, .*`,
		},
		{
			name:    "a shared access signature on a bucket root, whose value is not repeated",
			storage: atlasregistry.Storage{URL: "azureblob://container/registry?sv=2024-11-04&sig=SECRET"},
			wantErr: `.*"azureblob://container/registry\?sv=REDACTED&sig=REDACTED" carries the parameter "s[vi]g?".*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(atlasregistry.NamespaceEnvVar, test.namespace)
			resolved, err := atlasregistry.ResolveIn("atlas://app", test.storage)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(resolved.Location, qt.Equals, "")
		})
	}
}

func TestValidateStorage_FailurePath(t *testing.T) {
	c := qt.New(t)
	err := atlasregistry.ValidateStorage(atlasregistry.Storage{URL: "https://bucket.example/registry"})
	c.Assert(err, qt.ErrorMatches, `the repository storage "https://bucket.example/registry" uses the scheme "https", which Ptah does not support; .*`)
}

func TestValidateStorage_HappyPath(t *testing.T) {
	c := qt.New(t)
	err := atlasregistry.ValidateStorage(atlasregistry.Storage{
		URL:     "azureblob://container/registry?storage_account=acct",
		Backups: []string{"s3://bucket/backup?region=us-east-1"},
	})
	c.Assert(err, qt.IsNil)
}

// An explicit location beneath a repo block's url is mirrored by its backups
// at the same path; one anywhere else has no backup.

func TestBackupsFor_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		location string
		storage  atlasregistry.Storage
		want     []string
	}{
		{
			name:     "an oci repository beneath the url",
			location: "oci://registry.example/acme/team/app:v1",
			storage:  atlasregistry.Storage{URL: "oci://registry.example/acme", Backups: []string{"s3://bucket/mirror?region=eu-west-1"}},
			want:     []string{"s3://bucket/mirror/team/app?region=eu-west-1"},
		},
		{
			name:     "a bucket repository beneath the url, pinned by digest",
			location: "gs://bucket/registry/app@sha256:" + strings.Repeat("a", 64),
			storage:  atlasregistry.Storage{URL: "gs://bucket/registry", Backups: []string{"oci://registry.example/acme", "azureblob://c/m?storage_account=acct"}},
			want:     []string{"oci://registry.example/acme/app", "azureblob://c/m/app?storage_account=acct"},
		},
		{
			name:     "a bucket root that names the whole bucket",
			location: "s3://bucket/app:v1?region=us-east-1",
			storage:  atlasregistry.Storage{URL: "s3://bucket?region=us-east-1", Backups: []string{"gs://backup"}},
			want:     []string{"gs://backup/app"},
		},
		{
			name:     "another registry",
			location: "oci://other.example/acme/app:v1",
			storage:  atlasregistry.Storage{URL: "oci://registry.example/acme", Backups: []string{"gs://backup"}},
		},
		{
			name:     "a sibling namespace sharing a prefix",
			location: "oci://registry.example/acme-prod/app:v1",
			storage:  atlasregistry.Storage{URL: "oci://registry.example/acme", Backups: []string{"gs://backup"}},
		},
		{
			name:     "the same bucket path on another endpoint",
			location: "s3://bucket/registry/app:v1?endpoint=http://minio.local:9000",
			storage:  atlasregistry.Storage{URL: "s3://bucket/registry", Backups: []string{"gs://backup"}},
		},
		{
			name:     "a block with no backup",
			location: "oci://registry.example/acme/app:v1",
			storage:  atlasregistry.Storage{URL: "oci://registry.example/acme"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(atlasregistry.NamespaceEnvVar, "")
			got, err := atlasregistry.BackupsFor(tt.location, tt.storage)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, tt.want)
		})
	}
}

func TestBackupsFor_MirrorsTheNamespaceWhenNoURLIsDeclared(t *testing.T) {
	c := qt.New(t)
	c.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")
	got, err := atlasregistry.BackupsFor("oci://ghcr.io/acme/app:prod", atlasregistry.Storage{Backups: []string{"gs://backup"}})
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{"gs://backup/app"})
}

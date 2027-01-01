package ociartifact_test

import (
	"io/fs"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/ecrtest"
	"ptah.run/internal/ociartifact"
)

const (
	ecrRepository = "acme/app"
	ecrReference  = "ecr://" + ecrtest.Host + "/" + ecrRepository + ":v1"
	ecrRole       = "arn:aws:iam::210987654321:role/reader"
)

func pushSQL(c *qt.C, client *ociartifact.Client, reference string) (ociartifact.PushResult, error) {
	c.Helper()
	return client.Push(c.Context(), reference,
		fstest.MapFS{"1.sql": &fstest.MapFile{Data: []byte("SELECT 1;\n")}},
		ociartifact.PushOptions{ArtifactType: releaseTestArtifactType})
}

func newClient(c *qt.C, opts ociartifact.ClientOptions) *ociartifact.Client {
	c.Helper()
	client, err := ociartifact.NewClient(opts)
	c.Assert(err, qt.IsNil)
	return client
}

// An ecr:// reference signs in with the AWS credential chain, and the artifact
// it writes is the one the oci:// reference of the same repository names.
func TestECRReference_SignsInWithTheAWSChain_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		query        string
		opts         ociartifact.ClientOptions
		wantIdentity string
		wantRoles    []string
	}{
		{name: "the ambient identity", wantIdentity: ecrtest.AccessKeyID},
		{name: "an assumed role", query: "?role_arn=" + ecrRole, wantIdentity: ecrtest.RoleAccessKeyID, wantRoles: []string{ecrRole}},
		// The permission for plain HTTP is for a local registry. Applied here it
		// would send the login in the clear.
		{name: "with plain HTTP permitted", opts: ociartifact.ClientOptions{PlainHTTP: true}, wantIdentity: ecrtest.AccessKeyID},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := ecrtest.Start(c, ecrRepository)
			client := newClient(c, test.opts)

			pushed, err := pushSQL(c, client, ecrReference+test.query)
			c.Assert(err, qt.IsNil)
			pulled, err := client.Pull(c.Context(), ecrReference+test.query,
				ociartifact.PullOptions{ExpectedArtifactTypes: []string{releaseTestArtifactType}})
			c.Assert(err, qt.IsNil)
			attached, err := client.Attach(c.Context(), pulled.Reference.String(),
				fstest.MapFS{"report.json": &fstest.MapFile{Data: []byte("{}")}},
				ociartifact.AttachmentOptions{ArtifactType: layoutReadBackArtifactType})
			c.Assert(err, qt.IsNil)

			digest := pushed.Descriptor.Digest.String()
			c.Assert(pulled.Descriptor.Digest.String(), qt.Equals, digest)
			contents, err := fs.ReadFile(pulled.FileSystem, "1.sql")
			c.Assert(err, qt.IsNil)
			c.Assert(string(contents), qt.Equals, "SELECT 1;\n")
			_, _, stored := server.Registry().Manifest(attached.Descriptor.Digest)
			c.Assert(stored, qt.IsTrue)
			c.Assert(pushed.Reference.String(), qt.Equals, ecrReference+test.query)
			c.Assert(pushed.Reference.PinnedString(digest), qt.Equals,
				"ecr://"+ecrtest.Host+"/"+ecrRepository+"@"+digest+test.query)
			// One login serves every repository this client opened.
			c.Assert(server.Identities(), qt.DeepEquals, []string{test.wantIdentity})
			c.Assert(server.Roles(), qt.DeepEquals, test.wantRoles)
			c.Assert(server.InsecureRequests(), qt.Equals, 0)
		})
	}
}

// The scheme decides how to sign in. An oci:// reference to the same host keeps
// the login chain, which has nothing here, and never asks AWS.
func TestOCIReferenceToECR_KeepsTheLoginChain_FailurePath(t *testing.T) {
	c := qt.New(t)
	server := ecrtest.Start(c, ecrRepository)

	_, err := pushSQL(c, newClient(c, ociartifact.ClientOptions{}), "oci://"+ecrtest.Host+"/"+ecrRepository+":v1")

	c.Assert(err, qt.ErrorMatches, `(?s)push oci://.*(401|basic credential not found).*`)
	c.Assert(server.Identities(), qt.HasLen, 0)
}

// A backup in ECR takes the selector of the primary and keeps its role.
func TestECRReference_Backup_HappyPath(t *testing.T) {
	c := qt.New(t)
	server := ecrtest.Start(c, ecrRepository)
	layout := ociartifact.LayoutScheme + c.TempDir() + "/store:v1"
	client := newClient(c, ociartifact.ClientOptions{
		Backups: []string{"ecr://" + ecrtest.Host + "/" + ecrRepository + "?role_arn=" + ecrRole},
	})

	pushed, err := pushSQL(c, client, layout)

	c.Assert(err, qt.IsNil)
	mirrored, ok := server.Registry().Written("v1")
	c.Assert(ok, qt.IsTrue)
	c.Assert(mirrored, qt.Equals, pushed.Descriptor.Digest)
	c.Assert(server.Roles(), qt.DeepEquals, []string{ecrRole})
}

func TestECRReference_FailurePath(t *testing.T) {
	t.Run("the API refuses the identity", func(t *testing.T) {
		c := qt.New(t)
		server := ecrtest.Start(c, ecrRepository)
		server.Refuse("User: arn:aws:iam::1:user/ci is not authorized to perform: ecr:GetAuthorizationToken")

		_, err := pushSQL(c, newClient(c, ociartifact.ClientOptions{}), ecrReference)

		c.Assert(err, qt.ErrorMatches, `(?s)push ecr://.*: sign in to `+ecrtest.Host+
			`: aws ecr login: the ECR API answered AccessDeniedException: User: .* is not authorized .*`)
		// The refusal is an answer, so it is asked for once per repository handle
		// and not again.
		c.Assert(server.Identities(), qt.HasLen, 1)
	})

	t.Run("a backup that names a tag", func(t *testing.T) {
		c := qt.New(t)
		ecrtest.Start(c, ecrRepository)
		client := newClient(c, ociartifact.ClientOptions{Backups: []string{ecrReference}})

		_, err := pushSQL(c, client, ociartifact.LayoutScheme+c.TempDir()+"/store:v1")

		c.Assert(err, qt.ErrorMatches, `backup ecr://.*names a tag.*`)
	})

	t.Run("credentials in the reference", func(t *testing.T) {
		c := qt.New(t)
		_, err := ociartifact.ParseRef("ecr://AWS:hunter2@" + ecrtest.Host + "/app:v1")
		c.Assert(err, qt.ErrorIs, ociartifact.ErrInvalidReference)
		c.Assert(err, qt.ErrorMatches, `.*it carries credentials; Ptah signs in to Amazon ECR with the AWS credential chain`)
	})
}

package oci_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/oci"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/ociregistrytest"
	"ptah.run/internal/ociverify"
)

const notarySignature = "application/vnd.cncf.notary.signature"

// isolateCredentials keeps a run away from the registry credentials of the
// machine.
func isolateCredentials(c *qt.C) {
	c.Helper()
	c.Setenv("DOCKER_CONFIG", c.TempDir())
	c.Setenv("PTAH_OCI_CONFIG", filepath.Join(c.TempDir(), "registries.json"))
	c.Setenv("PTAH_OCI_CREDENTIAL_STORE", "file")
}

// startRegistry serves an empty registry that answers the referrers API.
func startRegistry(c *qt.C) *ociregistrytest.Registry {
	c.Helper()
	isolateCredentials(c)
	registry := ociregistrytest.Start(c, "team/app")
	registry.EnableIndex()
	return registry
}

// publishMigration pushes an artifact that holds one migration and declares
// where it comes from.
func publishMigration(c *qt.C, reference, sql string) ociartifact.PushResult {
	c.Helper()
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: true})
	c.Assert(err, qt.IsNil)
	result, err := client.Push(c.Context(), reference,
		fstest.MapFS{"0001.sql": {Data: []byte(sql)}},
		ociartifact.PushOptions{
			ArtifactType: ociartifact.MigrationArtifactType,
			Annotations:  map[string]string{"org.opencontainers.image.source": "https://example.test/app"},
		})
	c.Assert(err, qt.IsNil)
	return result
}

// attach publishes one attachment of the artifact reference names.
func attach(c *qt.C, reference, artifactType string, policy ociartifact.ReferrerPolicy) ociartifact.PushResult {
	c.Helper()
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: true})
	c.Assert(err, qt.IsNil)
	result, err := client.Attach(c.Context(), reference,
		fstest.MapFS{"payload": {Data: []byte(artifactType)}},
		ociartifact.AttachmentOptions{ArtifactType: artifactType, Policy: policy})
	c.Assert(err, qt.IsNil)
	return result
}

// runVerb executes one oci verb and returns both streams and the error, which
// decides the exit status of the command.
func runVerb(c *qt.C, args ...string) (stdout, stderr string, err error) {
	c.Helper()
	var out, errOut bytes.Buffer
	cmd := oci.NewCommand()
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err = cmd.ExecuteContext(c.Context())
	return out.String(), errOut.String(), err
}

func writePolicy(c *qt.C, text string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "policy.yaml")
	c.Assert(os.WriteFile(path, []byte(text), 0o600), qt.IsNil)
	return path
}

// exportedLayout publishes a signed artifact into a registry and copies it into
// an image layout with its attachments.
func exportedLayout(c *qt.C) (registryRef, layoutRef string) {
	c.Helper()
	registry := startRegistry(c)
	registryRef = registry.Reference("v1")
	publishMigration(c, registryRef, "CREATE TABLE users (id INTEGER);\n")
	attach(c, registryRef, notarySignature, ociartifact.ReferrerPolicyAPI)
	layoutRef = ociartifact.LayoutScheme + filepath.Join(c.TempDir(), "layout") + ":v1"
	_, _, err := runVerb(c, "copy", "--plain-http", "--recursive", registryRef, layoutRef)
	c.Assert(err, qt.IsNil)
	return registryRef, layoutRef
}

func decodeDocument(c *qt.C, text string) map[string]any {
	c.Helper()
	var document map[string]any
	c.Assert(json.Unmarshal([]byte(text), &document), qt.IsNil)
	return document
}

// A layout answers what a registry holding the same artifact answers. Only the
// address differs: a layout reference has no digest form, so the document has
// no pinned_reference.
func TestLayoutVerbs_AnswerLikeARegistry(t *testing.T) {
	for _, verb := range []string{"inspect", "resolve"} {
		t.Run(verb, func(t *testing.T) {
			c := qt.New(t)
			registryRef, layoutRef := exportedLayout(c)

			fromRegistry, _, err := runVerb(c, verb, "--plain-http", "--format", "json", registryRef)
			c.Assert(err, qt.IsNil)
			fromLayout, _, err := runVerb(c, verb, "--format", "json", layoutRef)
			c.Assert(err, qt.IsNil)

			want, got := decodeDocument(c, fromRegistry), decodeDocument(c, fromLayout)
			c.Assert(got["reference"], qt.Equals, layoutRef)
			c.Assert(want["pinned_reference"], qt.IsNotNil)
			_, pinned := got["pinned_reference"]
			c.Assert(pinned, qt.IsFalse)
			delete(want, "reference")
			delete(want, "pinned_reference")
			delete(got, "reference")
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

// The text answer of resolve is what a pipeline captures. A layout reference
// cannot carry a digest, so the answer is the digest alone.
func TestResolve_ImageLayoutPrintsTheDigest(t *testing.T) {
	c := qt.New(t)
	layoutRef := ociartifact.LayoutScheme + filepath.Join(c.TempDir(), "layout") + ":v1"
	pushed := publishMigration(c, layoutRef, "SELECT 1;\n")

	out, _, err := runVerb(c, "resolve", layoutRef)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Equals, pushed.Descriptor.Digest.String()+"\n")
}

func TestTagAndTags_ImageLayout(t *testing.T) {
	c := qt.New(t)
	layout := ociartifact.LayoutScheme + filepath.Join(c.TempDir(), "layout")
	pushed := publishMigration(c, layout+":v1", "SELECT 1;\n")
	publishMigration(c, layout+":v2", "SELECT 2;\n")

	out, _, err := runVerb(c, "tag", layout+":v1", "production", "staging")
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Equals,
		"Digest: "+pushed.Descriptor.Digest.String()+"\nTags:   [production staging]\n")

	listed, _, err := runVerb(c, "tags", layout)
	c.Assert(err, qt.IsNil)
	c.Assert(listed, qt.Equals, "production\nstaging\nv1\nv2\n")

	resolved, _, err := runVerb(c, "resolve", layout+":production")
	c.Assert(err, qt.IsNil)
	c.Assert(resolved, qt.Equals, pushed.Descriptor.Digest.String()+"\n")
}

// A mistyped path or a transfer medium that is not mounted must not become an
// empty layout.
func TestLayoutVerbs_MissingDirectoryIsNotCreated(t *testing.T) {
	policy := writePolicy(qt.New(t), "version: 1\nrequire_signature: true\n")
	for _, test := range []struct {
		verb string
		args []string
	}{
		{verb: "inspect"},
		{verb: "resolve"},
		{verb: "tags"},
		{verb: "tag", args: []string{"production"}},
		{verb: "verify", args: []string{"--policy", policy}},
	} {
		t.Run(test.verb, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(c.TempDir(), "absent")

			_, _, err := runVerb(c, append([]string{test.verb, ociartifact.LayoutScheme + path + ":v1"}, test.args...)...)

			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
			_, statErr := os.Stat(path)
			c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

func TestVerify_ImageLayout_HappyPath(t *testing.T) {
	c := qt.New(t)
	_, layoutRef := exportedLayout(c)
	policy := writePolicy(c, `version: 1
artifact_types:
  - `+ociartifact.MigrationArtifactType+`
require_annotations:
  - org.opencontainers.image.source
require_signature: true
`)

	out, _, err := runVerb(c, "verify", layoutRef, "--policy", policy, "--format", "json")

	c.Assert(err, qt.IsNil)
	document := decodeDocument(c, out)
	c.Assert(document["reference"], qt.Equals, layoutRef)
	c.Assert(document["satisfied"], qt.DeepEquals,
		[]any{"artifact_types", "require_annotations", "require_signature"})
	c.Assert(document["findings"], qt.DeepEquals, make([]any, 0))
}

// A digest pin is a requirement on the reference, and a layout reference has no
// digest form. The refusal says so instead of asking for a pin that no layout
// reference can carry.
func TestVerify_ImageLayout_DigestPinIsRefused(t *testing.T) {
	c := qt.New(t)
	_, layoutRef := exportedLayout(c)
	policy := writePolicy(c, "version: 1\nrequire_digest_pin: true\nrequire_signature: true\n")

	out, _, err := runVerb(c, "verify", layoutRef, "--policy", policy)

	c.Assert(err, qt.ErrorIs, ociverify.ErrPolicyViolation)
	c.Assert(out, qt.Contains, "REFUSED  require_digest_pin: an OCI image layout selects by tag only")
	c.Assert(out, qt.Contains, "met      require_signature")
}

// The two verbs that read or repair a registry feature say what they need,
// instead of calling a valid layout reference malformed.
func TestRegistryVerbs_RefuseAnImageLayout(t *testing.T) {
	for _, test := range []struct {
		verb string
		want string
	}{
		{verb: "reindex", want: `repairing the referrers index needs a registry, and the reference names an OCI image layout on disk: oci-layout://.*`},
		{verb: "capabilities", want: `a capability report needs a registry, and the reference names an OCI image layout on disk: oci-layout://.*`},
	} {
		t.Run(test.verb, func(t *testing.T) {
			c := qt.New(t)
			layoutRef := ociartifact.LayoutScheme + filepath.Join(c.TempDir(), "layout") + ":v1"
			publishMigration(c, layoutRef, "SELECT 1;\n")

			out, _, err := runVerb(c, test.verb, layoutRef)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err, qt.ErrorIs, ociartifact.ErrRegistryRequired)
			c.Assert(out, qt.Equals, "")
		})
	}
}

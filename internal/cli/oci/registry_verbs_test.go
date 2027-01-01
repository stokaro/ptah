package oci_test

import (
	"encoding/json"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/opencontainers/go-digest"

	"ptah.run/internal/ociartifact"
	"ptah.run/internal/ociregistrytest"
	"ptah.run/internal/ociverify"
)

const signedPolicy = "version: 1\nrequire_digest_pin: true\nrequire_signature: true\n"

// A met policy is the exit status a pipeline continues on, in both formats.
func TestVerify_Registry_HappyPath(t *testing.T) {
	c := qt.New(t)
	registry := startRegistry(c)
	pushed := publishMigration(c, registry.Reference("v1"), "SELECT 1;\n")
	attach(c, registry.Reference("v1"), notarySignature, ociartifact.ReferrerPolicyAPI)
	pinned := registry.PinnedReference(pushed.Descriptor.Digest)
	policy := writePolicy(c, signedPolicy)

	text, _, err := runVerb(c, "verify", pinned, "--policy", policy, "--plain-http")
	c.Assert(err, qt.IsNil)
	c.Assert(text, qt.Equals, "Reference: "+pinned+"\n"+
		"Digest:    "+pushed.Descriptor.Digest.String()+"\n"+
		"  met      require_digest_pin\n"+
		"  met      require_signature\n")

	out, _, err := runVerb(c, "verify", pinned, "--policy", policy, "--plain-http", "--format", "json")
	c.Assert(err, qt.IsNil)
	document := decodeDocument(c, out)
	c.Assert(document["satisfied"], qt.DeepEquals, []any{"require_digest_pin", "require_signature"})
	c.Assert(document["findings"], qt.DeepEquals, make([]any, 0))
}

// An artifact the policy refuses fails the run, and every finding is printed
// first. A run that printed them and exited 0 would stop no pipeline.
func TestVerify_Registry_FailurePath(t *testing.T) {
	t.Run("text", func(t *testing.T) {
		c := qt.New(t)
		registry := startRegistry(c)
		publishMigration(c, registry.Reference("v1"), "SELECT 1;\n")
		policy := writePolicy(c, signedPolicy)

		out, _, err := runVerb(c, "verify", registry.Reference("v1"), "--policy", policy, "--plain-http")

		c.Assert(err, qt.ErrorIs, ociverify.ErrPolicyViolation)
		c.Assert(out, qt.Contains, "  REFUSED  require_digest_pin: the reference names a tag")
		c.Assert(out, qt.Contains, "  REFUSED  require_signature: no referrers found")
	})

	t.Run("json", func(t *testing.T) {
		c := qt.New(t)
		registry := startRegistry(c)
		publishMigration(c, registry.Reference("v1"), "SELECT 1;\n")
		policy := writePolicy(c, signedPolicy)

		out, _, err := runVerb(c, "verify", registry.Reference("v1"),
			"--policy", policy, "--plain-http", "--format", "json")

		c.Assert(err, qt.ErrorIs, ociverify.ErrPolicyViolation)
		var report ociverify.Report
		c.Assert(json.Unmarshal([]byte(out), &report), qt.IsNil)
		c.Assert(report.Satisfied, qt.HasLen, 0)
		c.Assert(report.Findings, qt.HasLen, 2)
		c.Assert(report.Findings[0].Requirement, qt.Equals, "require_digest_pin")
		c.Assert(report.Findings[1].Requirement, qt.Equals, "require_signature")
	})
}

// unindexedAttachment publishes an artifact with one attachment that only
// Ptah's durable tag lists, and returns the digests of both.
func unindexedAttachment(c *qt.C, registry *ociregistrytest.Registry) (subject, attachment digest.Digest) {
	c.Helper()
	pushed := publishMigration(c, registry.Reference("v1"), "SELECT 1;\n")
	attached := attach(c, registry.Reference("v1"), ociartifact.LintArtifactType, ociartifact.ReferrerPolicyTag)
	registry.ForgetReferrer(attached.Descriptor.Digest)
	return pushed.Descriptor.Digest, attached.Descriptor.Digest
}

func TestReindex_RepairsAnAttachment(t *testing.T) {
	c := qt.New(t)
	registry := startRegistry(c)
	subject, attachment := unindexedAttachment(c, registry)

	out, _, err := runVerb(c, "reindex", registry.Reference("v1"), "--plain-http")
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Equals, "Reference: "+registry.Reference("v1")+"\n"+
		"Subject:   "+subject.String()+"\n"+
		"Indexed:   0\n"+
		"Repaired:  1\n"+
		"  "+attachment.String()+"\n")

	// The second run finds the entry the first one restored.
	out, _, err = runVerb(c, "reindex", registry.Reference("v1"), "--plain-http", "--format", "json")
	c.Assert(err, qt.IsNil)
	c.Assert(decodeDocument(c, out), qt.DeepEquals, map[string]any{
		"reference": registry.Reference("v1"),
		"subject":   subject.String(),
		"indexed":   []any{attachment.String()},
	})
}

// A registry that accepts the republished manifest and still does not list it
// leaves the attachment invisible to other clients, so the run fails.
func TestReindex_FailsWhenAnAttachmentStaysUnrepaired(t *testing.T) {
	c := qt.New(t)
	registry := startRegistry(c)
	_, attachment := unindexedAttachment(c, registry)
	registry.NeverIndexReferrer(attachment)

	out, _, err := runVerb(c, "reindex", registry.Reference("v1"), "--plain-http")
	c.Assert(err, qt.ErrorMatches, `1 attachment\(s\) are still missing from the registry's referrers index`)
	c.Assert(out, qt.Contains, "Repaired:  0\nStill missing from the index: 1\n  "+attachment.String()+"\n")

	out, _, err = runVerb(c, "reindex", registry.Reference("v1"), "--plain-http", "--format", "json")
	c.Assert(err, qt.ErrorMatches, `1 attachment\(s\) are still missing .*`)
	c.Assert(decodeDocument(c, out)["unrepaired"], qt.DeepEquals, []any{attachment.String()})
}

func TestTag_Registry_MovesEveryAlias(t *testing.T) {
	c := qt.New(t)
	registry := startRegistry(c)
	pushed := publishMigration(c, registry.Reference("v2"), "SELECT 2;\n")
	publishMigration(c, registry.Reference("production"), "SELECT 1;\n")

	out, stderr, err := runVerb(c, "tag", registry.Reference("v2"), "staging", "production", "--plain-http")

	c.Assert(err, qt.IsNil)
	c.Assert(stderr, qt.Equals, "")
	c.Assert(out, qt.Equals,
		"Digest: "+pushed.Descriptor.Digest.String()+"\nTags:   [staging production]\n")
	for _, tag := range []string{"staging", "production"} {
		moved, ok := registry.Written(tag)
		c.Assert(ok, qt.IsTrue)
		c.Assert(moved, qt.Equals, pushed.Descriptor.Digest)
	}
}

// The aliases that moved before a refusal are named, because one of them may be
// the environment that now points at the new build.
func TestTag_Registry_NamesTheAliasesMovedBeforeAFailure(t *testing.T) {
	c := qt.New(t)
	registry := startRegistry(c)
	publishMigration(c, registry.Reference("v2"), "SELECT 2;\n")
	registry.RefuseTag("production")

	out, stderr, err := runVerb(c, "tag", registry.Reference("v2"), "staging", "production", "later", "--plain-http")

	var partial *ociartifact.PartialPushError
	c.Assert(errors.As(err, &partial), qt.IsTrue)
	c.Assert(partial.FailedTag, qt.Equals, "production")
	c.Assert(partial.AppliedTags, qt.DeepEquals, []string{"staging"})
	c.Assert(stderr, qt.Contains, "Applied before the failure: [staging]\n")
	c.Assert(out, qt.Equals, "")
	_, moved := registry.Written("later")
	c.Assert(moved, qt.IsFalse)
}

func TestTags_Registry(t *testing.T) {
	c := qt.New(t)
	registry := startRegistry(c)
	publishMigration(c, registry.Reference("v2"), "SELECT 2;\n")
	publishMigration(c, registry.Reference("production"), "SELECT 1;\n")

	text, _, err := runVerb(c, "tags", registry.Reference("v2"), "--plain-http")
	c.Assert(err, qt.IsNil)
	c.Assert(text, qt.Equals, "production\nv2\n")

	out, _, err := runVerb(c, "tags", registry.Reference("v2"), "--plain-http", "--format", "json")
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.JSONEquals, []string{"production", "v2"})
}

func TestCopy_Registry_KeepsTheDigest(t *testing.T) {
	c := qt.New(t)
	source := startRegistry(c)
	destination := startRegistry(c)
	pushed := publishMigration(c, source.Reference("v1"), "SELECT 1;\n")
	attached := attach(c, source.Reference("v1"), ociartifact.LintArtifactType, ociartifact.ReferrerPolicyAPI)

	out, _, err := runVerb(c, "copy", source.Reference("v1"), destination.Reference("v1"),
		"--tag", "production", "--recursive", "--plain-http")

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Equals, "Digest: "+pushed.Descriptor.Digest.String()+"\n")
	for _, tag := range []string{"v1", "production"} {
		copied, ok := destination.Written(tag)
		c.Assert(ok, qt.IsTrue)
		c.Assert(copied, qt.Equals, pushed.Descriptor.Digest)
	}
	_, _, carried := destination.Manifest(attached.Descriptor.Digest)
	c.Assert(carried, qt.IsTrue)
}

func TestCapabilities_Registry(t *testing.T) {
	t.Run("with the referrers API", func(t *testing.T) {
		c := qt.New(t)
		registry := startRegistry(c)
		publishMigration(c, registry.Reference("v1"), "SELECT 1;\n")

		out, _, err := runVerb(c, "capabilities", registry.Reference("v1"), "--plain-http")

		c.Assert(err, qt.IsNil)
		c.Assert(out, qt.Equals, "Reference:     "+registry.Reference("v1")+"\nReferrers API: true\n")
	})

	t.Run("without the referrers API", func(t *testing.T) {
		c := qt.New(t)
		isolateCredentials(c)
		registry := ociregistrytest.Start(c, "team/app")
		publishMigration(c, registry.Reference("v1"), "SELECT 1;\n")

		out, _, err := runVerb(c, "capabilities", registry.Reference("v1"), "--plain-http", "--format", "json")

		c.Assert(err, qt.IsNil)
		document := decodeDocument(c, out)
		c.Assert(document["reference"], qt.Equals, registry.Reference("v1"))
		c.Assert(document["referrers_api"], qt.Equals, false)
		c.Assert(document["detail"], qt.Matches, ".+")
	})
}

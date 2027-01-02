package atlasregistry_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasregistry"
)

// `atlas://` names a repository and a pointer with no registry host in it,
// because the vendor spelling assumes one hosted account. Ptah has none, so the
// reference resolves against a namespace the operator configures, and a run
// with none configured is refused rather than sent anywhere
// (stokaro/ptah#1210).

func TestResolve_MapsTheThreeDocumentedForms(t *testing.T) {
	tests := []struct {
		name          string
		raw           string
		wantOCI       string
		wantImmutable bool
	}{
		{name: "bare repository", raw: "atlas://app", wantOCI: "oci://ghcr.io/acme/app:latest"},
		{name: "tag", raw: "atlas://app?tag=production", wantOCI: "oci://ghcr.io/acme/app:production"},
		{
			name:          "version",
			raw:           "atlas://app?version=20260806123000",
			wantOCI:       "oci://ghcr.io/acme/app:20260806123000",
			wantImmutable: true,
		},
		{name: "nested repository", raw: "atlas://team/app?tag=stable", wantOCI: "oci://ghcr.io/acme/team/app:stable"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

			resolved, err := atlasregistry.Resolve(test.raw)

			c.Assert(err, qt.IsNil)
			c.Assert(resolved.Location, qt.Equals, test.wantOCI)
			c.Assert(resolved.Immutable, qt.Equals, test.wantImmutable)
		})
	}
}

// TestResolve_VersionIsImmutableAndTagIsNot is the contract the issue states:
// a tag moves, a version does not. Ptah spells the second as a write-once tag,
// and this is where the two are told apart.
func TestResolve_VersionIsImmutableAndTagIsNot(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

	tagged, tagErr := atlasregistry.Resolve("atlas://app?tag=v1")
	versioned, versionErr := atlasregistry.Resolve("atlas://app?version=v1")

	c.Assert(tagErr, qt.IsNil)
	c.Assert(versionErr, qt.IsNil)
	c.Assert(tagged.Location, qt.Equals, versioned.Location)
	c.Assert(tagged.Immutable, qt.IsFalse)
	c.Assert(versioned.Immutable, qt.IsTrue)
}

// TestResolve_FailsClosedWithoutANamespace is the rule that matters most: Ptah
// must never send an atlas:// reference to a hosted service as an implicit
// fallback, and a reference resolving to nothing would be worse than a refusal.
func TestResolve_FailsClosedWithoutANamespace(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "")

	_, err := atlasregistry.Resolve("atlas://app")

	c.Assert(err, qt.ErrorMatches, `atlas:// references require an OCI backing registry in Ptah: set PTAH_ATLAS_REGISTRY.*`)
	c.Assert(err.Error(), qt.Contains, "ghcr.io/acme")
	c.Assert(err.Error(), qt.Contains, "oci://")
}

// TestResolve_RefusesAnUndocumentedQueryParameter keeps the surface to what
// public documentation establishes. Ignoring an unknown parameter would resolve
// to a different artifact than the reference asked for and say nothing.
func TestResolve_RefusesAnUndocumentedQueryParameter(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

	_, err := atlasregistry.Resolve("atlas://app?channel=beta")

	c.Assert(err, qt.ErrorMatches, `.*query parameter "channel", which has no documented meaning here.*`)
}

// TestResolve_RefusesTagAndVersionTogether holds the one combination that names
// two different artifacts.
func TestResolve_RefusesTagAndVersionTogether(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

	_, err := atlasregistry.Resolve("atlas://app?tag=prod&version=20260806123000")

	c.Assert(err, qt.ErrorMatches, `.*names both tag "prod" and version "20260806123000".*`)
}

func TestResolve_RefusesAReferenceWithNoRepository(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

	_, err := atlasregistry.Resolve("atlas://")

	c.Assert(err, qt.ErrorMatches, `.*names no repository`)
}

// A refusal names the reference with its query values hidden, whichever
// check refused it first, so a token pasted into a reference does not reach a
// log.
func TestResolve_RefusalRepeatsNoQueryValue(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "a reference that does not parse", raw: "atlas://app?token=SECRET\x7f", want: `atlasregistry: parse "atlas://app\?token=REDACTED": net/url: invalid control character in URL`},
		{name: "a reference with no repository", raw: "atlas://?token=SECRET", want: `atlasregistry: "atlas://\?token=REDACTED" names no repository`},
		{name: "a reference with a fragment", raw: "atlas://app?token=SECRET#SECRET", want: `atlasregistry: "atlas://app\?token=REDACTED#REDACTED" carries a fragment, .*`},
		{name: "a parameter the grammar does not read", raw: "atlas://app?token=SECRET", want: `atlasregistry: "atlas://app\?token=REDACTED" carries the query parameter "token".*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")

			_, err := atlasregistry.Resolve(test.raw)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), "SECRET")
		})
	}
}

// TestResolve_TrimsNamespaceSlashes is the paper cut a configured value picks
// up from a copy-paste: a trailing slash must not produce a double one.
func TestResolve_TrimsNamespaceSlashes(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme/")

	resolved, err := atlasregistry.Resolve("atlas://app")

	c.Assert(err, qt.IsNil)
	c.Assert(resolved.Location, qt.Equals, "oci://ghcr.io/acme/app:latest")
}

func TestIsReference_KeysOnTheScheme(t *testing.T) {
	c := qt.New(t)

	c.Assert(atlasregistry.IsReference("atlas://app"), qt.IsTrue)
	c.Assert(atlasregistry.IsReference("  ATLAS://app  "), qt.IsTrue)
	c.Assert(atlasregistry.IsReference("oci://ghcr.io/acme/app"), qt.IsFalse)
	c.Assert(atlasregistry.IsReference("atlas.hcl"), qt.IsFalse)
}

// TestIsRegistryReference tells a location from a vendor reference, which is
// what decides whether a namespace still has to be composed onto it.
func TestIsRegistryReference(t *testing.T) {
	tests := []struct {
		name  string
		raw   string
		wantO bool
		wantA bool
	}{
		{name: "an oci reference", raw: "oci://ghcr.io/acme/migrations:prod", wantO: true},
		{name: "uppercase scheme", raw: "OCI://ghcr.io/acme/migrations", wantO: true},
		{name: "surrounding space", raw: "  oci://ghcr.io/acme/migrations  ", wantO: true},
		{name: "an ecr reference", raw: " ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/migrations", wantO: true},
		{name: "a vendor reference", raw: "atlas://migrations", wantA: true},
		{name: "a local path", raw: "./migrations"},
		{name: "a path that merely contains the word", raw: "./oci/migrations"},
		{name: "empty", raw: ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(atlasregistry.IsRegistryReference(test.raw), qt.Equals, test.wantO)
			// The two are exclusive: a reference cannot need composing and be
			// composed already.
			c.Assert(atlasregistry.IsReference(test.raw), qt.Equals, test.wantA)
		})
	}
}

// TestResolve_RefusesAnOCIReference is why the pull path branches rather than
// resolving everything.
//
// Resolve exists to compose a location from the configured namespace for a
// bare `atlas://` repository. An `oci://` reference already carries registry,
// repository and tag, and Resolve does not accept it at all -- so a caller
// that sent one through would get this refusal rather than a pull
// (stokaro/ptah#1215).
func TestResolve_RefusesAnOCIReference(t *testing.T) {
	c := qt.New(t)
	c.Setenv(atlasregistry.NamespaceEnvVar, "registry.example/team")

	_, err := atlasregistry.Resolve("oci://ghcr.io/acme/migrations:prod")

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "is not an atlas:// reference")
}

func TestResolve_RejectsInvalidSelectors(t *testing.T) {
	for _, tc := range []struct{ query, want string }{
		{"tag=", "tag is empty"}, {"version", "version is empty"}, {"tag=%20", "tag is empty"},
		{"tag=SECRET%zz", "cannot decode"}, {"tag=SECRET;x", "cannot decode"},
		{"tag=SECRET&tag=b", "tag is repeated"}, {"version=a&version=SECRET", "version is repeated"},
		{"tag=&version=SECRET", "tag is empty"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")
			_, err := atlasregistry.Resolve("atlas://app?" + tc.query)
			c.Assert(err, qt.ErrorMatches, ".*"+tc.want+".*")
			c.Assert(err.Error(), qt.Not(qt.Contains), "SECRET")
		})
	}
}

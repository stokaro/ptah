package atlasregistry

// White-box testing required: the refusal is a package-internal guard between
// url.Parse and the OCI reference, and no exported call reports which URL
// component made a reference unusable.

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// unusedPartRow is one authored reference and the component that makes it
// ambiguous.
type unusedPartRow struct {
	name string
	raw  string
	want string
}

func TestResolveRefusesComponentsItWouldOtherwiseDiscard(t *testing.T) {
	rows := []unusedPartRow{{
		// Without this the run pulls app:latest and executes migrations from
		// an artifact the author did not name.
		name: "fragment",
		raw:  "atlas://app#staging",
		want: "carries a fragment",
	}, {
		name: "user information",
		raw:  "atlas://someone@app",
		want: "carries user information",
	}}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(NamespaceEnvVar, "registry.example/acme")

			_, err := Resolve(row.raw)

			c.Assert(err, qt.ErrorMatches, ".*"+row.want+".*")
		})
	}
}

// Each refusal reaches a log, so no password travels with it, whatever
// characters it holds and whichever setting it was written into. The host and
// the setting stay, so the mistake can be found.
func TestResolveDoesNotEchoCredentialsItRefuses(t *testing.T) {
	const carries = "the repository storage oci://redacted@ghcr.io/acme carries credentials; .*"
	const two = `atlas:// references resolve against one storage, and two are named: the atlas.hcl repo url %s and PTAH_ATLAS_REGISTRY=%s; .*`
	tests := []struct {
		name      string
		reference string
		url       string
		namespace string
		want      string
	}{
		{name: "a plain password", reference: "atlas://bob:" + "hunter2@app", namespace: "registry.example/acme",
			want: `atlasregistry: "atlas://redacted@app" carries user information, .*`},
		{name: "a percent sign in a reference", reference: "atlas://bob:" + "hunt%er2@app", namespace: "registry.example/acme",
			want: `atlasregistry: "atlas://redacted@app" carries user information, .*`},
		{name: "a slash and a hash in a reference", reference: "atlas://bob:" + "hunt/e#r2@app?tag=v1", namespace: "registry.example/acme",
			want: `atlasregistry: "atlas://redacted@app\?tag=.*" carries user information, .*`},
		{name: "a plain password in a repo url", reference: "atlas://app", url: "oci://bob:" + "hunter2@ghcr.io/acme", want: carries},
		{name: "a percent sign in a repo url", reference: "atlas://app", url: "oci://bob:" + "hunt%er2@ghcr.io/acme", want: carries},
		{name: "a space in a repo url", reference: "atlas://app", url: "oci://bob:" + "hunt er2@ghcr.io/acme", want: carries},
		{name: "a slash in a repo url", reference: "atlas://app", url: "oci://bob:" + "hunt/er2@ghcr.io/acme", want: carries},
		{name: "a hash and an at sign in a repo url", reference: "atlas://app", url: "oci://bob:" + "hunt#e@r2@ghcr.io/acme", want: carries},
		{name: "a user without a password", reference: "atlas://app", url: "oci://hunter2@ghcr.io/acme", want: carries},
		{name: "another scheme", reference: "atlas://app", url: "https://bob:" + "hunt%er2@ghcr.io/acme",
			want: `the repository storage "https://redacted@ghcr.io/acme" uses the scheme "https", which Ptah does not support; .*`},
		{name: "no scheme", reference: "atlas://app", url: "bob:hunt%er2@ghcr.io/acme",
			want: `the repository storage "redacted@ghcr.io/acme" names no scheme; .*`},
		{name: "a namespace", reference: "atlas://app", namespace: "bob:hunt%er2@ghcr.io/acme", want: carries},
		{name: "a namespace with a slash in the password", reference: "atlas://app", namespace: "bob:hunt/er2@ghcr.io/acme", want: carries},
		{name: "two storages", reference: "atlas://app", url: "oci://ghcr.io/acme", namespace: "bob:hunter2@ghcr.io/other",
			want: fmt.Sprintf(two, "oci://ghcr.io/acme", "redacted@ghcr.io/other")},
		{name: "two storages with a slash in the password", reference: "atlas://app", url: "oci://bob:" + "hunt/er2@ghcr.io/acme", namespace: "bob:hunt/er2@ghcr.io/other",
			want: fmt.Sprintf(two, "oci://redacted@ghcr.io/acme", "redacted@ghcr.io/other")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(NamespaceEnvVar, test.namespace)

			_, err := ResolveIn(test.reference, Storage{URL: test.url})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), "hunt")
			c.Assert(err.Error(), qt.Not(qt.Contains), "er2")
		})
	}
}

// A port and a digest are no user info, so a refusal of either says what is
// wrong with it.
func TestResolveReadsAPortAndADigestAsTheyAre(t *testing.T) {
	c := qt.New(t)
	t.Setenv(NamespaceEnvVar, "")

	mirrored, err := ResolveIn("atlas://app", Storage{URL: "oci://localhost:5000/acme"})
	c.Assert(err, qt.IsNil)
	c.Assert(mirrored.Location, qt.Equals, "oci://localhost:5000/acme/app:latest")

	pinned := "oci://localhost:5000/acme@sha256:" + strings.Repeat("ab", 32)
	_, err = ResolveIn("atlas://app", Storage{URL: pinned})
	c.Assert(err, qt.ErrorMatches, "the repository storage "+pinned+" does not name an OCI namespace: .*")
}

func TestResolveAcceptsTheDocumentedForms(t *testing.T) {
	c := qt.New(t)
	t.Setenv(NamespaceEnvVar, "registry.example/acme")

	bare, err := Resolve("atlas://app")
	c.Assert(err, qt.IsNil)
	c.Assert(bare.Location, qt.Equals, "oci://registry.example/acme/app:latest")

	tagged, err := Resolve("atlas://app?tag=v1")
	c.Assert(err, qt.IsNil)
	c.Assert(tagged.Location, qt.Equals, "oci://registry.example/acme/app:v1")
}

package ociartifact_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/ociartifact"
)

func TestLayoutPath(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
		path string
		tag  string
	}{
		{name: "no tag takes the default", raw: "oci-layout:///tmp/bundle", path: "/tmp/bundle", tag: "latest"},
		{name: "an explicit tag", raw: "oci-layout:///tmp/bundle:v1", path: "/tmp/bundle", tag: "v1"},
		{name: "a trailing separator after the tag", raw: "oci-layout:///tmp/bundle:v1//", path: "/tmp/bundle", tag: "v1"},
		{name: "a relative directory", raw: "oci-layout://bundle:v1", path: "bundle", tag: "v1"},
		{name: "padding is trimmed", raw: "  oci-layout:///tmp/bundle  ", path: "/tmp/bundle", tag: "latest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)

			path, tag, err := ociartifact.LayoutPath(tc.raw)

			c.Assert(err, qt.IsNil)
			c.Assert(path, qt.Equals, tc.path)
			c.Assert(tag, qt.Equals, tc.tag)
		})
	}
}

func TestLayoutPath_FailurePath(t *testing.T) {
	t.Run("a registry reference is not a layout", func(t *testing.T) {
		c := qt.New(t)

		_, _, err := ociartifact.LayoutPath("oci://registry.invalid/acme/db:latest")

		c.Assert(err, qt.ErrorMatches, `.*is not an oci-layout:// reference`)
	})

	t.Run("a scheme naming no directory", func(t *testing.T) {
		c := qt.New(t)

		_, _, err := ociartifact.LayoutPath("oci-layout://")

		c.Assert(err, qt.ErrorMatches, `oci-layout:// reference names no directory`)
	})
}

// TestCopyArtifact_AcrossImageLayouts is the air-gap workflow end to end, and
// it needs no registry: export into a directory, carry it, import from it. The
// assertion that matters is the digest, because the whole point of carrying an
// artifact rather than rebuilding it is that what arrives is the same bytes.
func TestCopyArtifact_AcrossImageLayouts(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	source := filepath.Join(c.TB.TempDir(), "source")
	destination := filepath.Join(c.TB.TempDir(), "destination")

	store, tag, err := ociartifact.OpenLayout("oci-layout://" + source + ":v1")
	c.Assert(err, qt.IsNil)
	pushed, err := ociartifact.PushTo(ctx, store, fstest.MapFS{
		"migrations/0001.sql": {Data: []byte("CREATE TABLE users (id INTEGER);\n")},
	}, ociartifact.PushOptions{
		ArtifactType: ociartifact.MigrationArtifactType,
		Tags:         []string{tag},
	})
	c.Assert(err, qt.IsNil)

	client, err := ociartifact.NewClient(ociartifact.ClientOptions{})
	c.Assert(err, qt.IsNil)
	copied, err := client.CopyArtifact(ctx,
		"oci-layout://"+source+":v1",
		"oci-layout://"+destination+":v1",
		ociartifact.ArtifactCopyOptions{})

	c.Assert(err, qt.IsNil)
	c.Assert(copied.Digest, qt.Equals, pushed.Descriptor.Digest,
		qt.Commentf("an artifact carried across the gap must be the same artifact, not an equal one"))

	arrived, arrivedTag, err := ociartifact.OpenLayout("oci-layout://" + destination + ":v1")
	c.Assert(err, qt.IsNil)
	artifact, err := ociartifact.PullFrom(ctx, arrived, arrivedTag, ociartifact.PullOptions{
		ExpectedArtifactTypes: []string{ociartifact.MigrationArtifactType},
	})
	c.Assert(err, qt.IsNil)
	contents, err := fs.ReadFile(artifact.FileSystem, "migrations/0001.sql")
	c.Assert(err, qt.IsNil)
	c.Assert(string(contents), qt.Equals, "CREATE TABLE users (id INTEGER);\n")
}

// TestCopyArtifact_LayoutDestinationIsCreated keeps the export half from
// demanding by hand what the command is about to do anyway.
func TestCopyArtifact_LayoutDestinationIsCreated(t *testing.T) {
	c := qt.New(t)
	absent := filepath.Join(c.TB.TempDir(), "not-yet")

	target, tag, err := ociartifact.OpenLayout("oci-layout://" + absent)

	c.Assert(err, qt.IsNil)
	c.Assert(target, qt.IsNotNil)
	c.Assert(tag, qt.Equals, "latest")
}

// layoutReads are the operations that only read a layout, and the attachment,
// whose subject has to be there already.
func layoutReads(c *qt.C) map[string]func(reference string) error {
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{})
	c.Assert(err, qt.IsNil)
	ctx := c.Context()
	destination := ociartifact.LayoutScheme + filepath.Join(c.TempDir(), "destination") + ":v1"
	return map[string]func(string) error{
		"copy": func(reference string) error {
			_, err := client.CopyArtifact(ctx, reference, destination, ociartifact.ArtifactCopyOptions{})
			return err
		},
		"recursive copy": func(reference string) error {
			_, err := client.CopyArtifact(ctx, reference, destination, ociartifact.ArtifactCopyOptions{Recursive: true})
			return err
		},
		"pull": func(reference string) error {
			_, err := client.Pull(ctx, reference, ociartifact.PullOptions{})
			return err
		},
		"referrers": func(reference string) error {
			_, err := client.Referrers(ctx, reference, "")
			return err
		},
		"discover referrers": func(reference string) error {
			_, _, err := client.DiscoverReferrers(ctx, reference, "")
			return err
		},
		"attach": func(reference string) error {
			_, err := client.Attach(ctx, reference, fstest.MapFS{"evidence.json": {Data: []byte("{}")}},
				ociartifact.AttachmentOptions{ArtifactType: evidenceArtifactType})
			return err
		},
	}
}

// A mistyped path and a transfer medium that is not mounted look like this. An
// empty layout left behind reads as one that lost its content.
func TestLayoutRead_FailurePath_LeavesAMissingDirectoryMissing(t *testing.T) {
	for name, read := range layoutReads(qt.New(t)) {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			parent := c.TempDir()
			missing := filepath.Join(parent, "typo", "deep")

			err := read(ociartifact.LayoutScheme + missing + ":v1")

			c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
			c.Assert(err.Error(), qt.Contains, missing)
			entries, err := os.ReadDir(parent)
			c.Assert(err, qt.IsNil)
			c.Assert(entries, qt.HasLen, 0)
		})
	}
}

// A directory that holds something else is named as it is and stays as it is.
func TestLayoutRead_FailurePath_LeavesAnotherDirectoryAlone(t *testing.T) {
	for name, read := range layoutReads(qt.New(t)) {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("notes"), 0o600), qt.IsNil)

			err := read(ociartifact.LayoutScheme + dir + ":v1")

			c.Assert(err, qt.ErrorMatches, `(?s).*open the OCI image layout .*: invalid OCI Image Layout: .*`)
			c.Assert(err.Error(), qt.Contains, dir)
			entries, err := os.ReadDir(dir)
			c.Assert(err, qt.IsNil)
			c.Assert(entries, qt.HasLen, 1)
		})
	}
}

// OpenLayoutForRead returns the type an endpoint has in both directions, so the
// refusal of a write is part of its contract.
func TestOpenLayoutForRead_FailurePath_RefusesWrites(t *testing.T) {
	c := qt.New(t)
	layout, tag, err := ociartifact.OpenLayoutForRead(c.Context(), pushLayoutSubject(c, c.Context()))
	c.Assert(err, qt.IsNil)
	c.Assert(tag, qt.Equals, "v1")
	subject, err := layout.Resolve(c.Context(), tag)
	c.Assert(err, qt.IsNil)

	c.Assert(layout.Tag(c.Context(), subject, "other"), qt.ErrorMatches, `the OCI image layout is open for reading only`)
	c.Assert(layout.Push(c.Context(), subject, strings.NewReader("")), qt.ErrorMatches,
		`the OCI image layout is open for reading only`)
}

func TestOpenLayout_RefusesDigestBeforeCreatingAnything(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	raw := "oci-layout://" + filepath.ToSlash(filepath.Join(dir, "bundle")) + "@sha256:" + strings.Repeat("a", 64)
	_, _, err := ociartifact.OpenLayout(raw)
	c.Assert(err, qt.ErrorMatches, ".*selects by tag.*")
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 0)
}

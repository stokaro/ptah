package ociartifact_test

import (
	"context"
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/ociartifact"
)

// unopenableBackup is a gs:// backup on a machine without Application
// Default Credentials: opening it fails before any request.
func unopenableBackup(c *qt.C) string {
	c.Helper()
	c.Setenv("STORAGE_EMULATOR_HOST", "")
	c.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(c.TempDir(), "missing.json"))
	return "gs://backups/app"
}

func TestClientBackups_HappyPath(t *testing.T) {
	t.Run("a backup that cannot be opened does not fail a pull its primary serves", func(t *testing.T) {
		c := qt.New(t)
		ctx := context.Background()
		primary := ociartifact.LayoutScheme + c.TempDir() + "/store:prod"
		pushed, err := ociartifact.Push(ctx, primary,
			fstest.MapFS{"a.json": &fstest.MapFile{Data: []byte("{}")}},
			ociartifact.PushOptions{ArtifactType: releaseTestArtifactType})
		c.Assert(err, qt.IsNil)
		client, err := ociartifact.NewClient(ociartifact.ClientOptions{Backups: []string{unopenableBackup(c)}})
		c.Assert(err, qt.IsNil)

		pulled, err := client.Pull(ctx, primary, ociartifact.PullOptions{})
		c.Assert(err, qt.IsNil)
		c.Assert(pulled.Descriptor.Digest, qt.Equals, pushed.Descriptor.Digest)
		c.Assert(pulled.Backup, qt.Equals, "")
	})
}

func TestClientBackups_FailurePath(t *testing.T) {
	t.Run("a push opens every backup before it writes the primary", func(t *testing.T) {
		c := qt.New(t)
		ctx := context.Background()
		primary := ociartifact.LayoutScheme + c.TempDir() + "/store:prod"
		client, err := ociartifact.NewClient(ociartifact.ClientOptions{Backups: []string{unopenableBackup(c)}})
		c.Assert(err, qt.IsNil)

		_, err = client.Push(ctx, primary,
			fstest.MapFS{"a.json": &fstest.MapFile{Data: []byte("{}")}},
			ociartifact.PushOptions{ArtifactType: releaseTestArtifactType})
		c.Assert(err, qt.ErrorMatches, `backup gs://backups/app:prod: .*find Google Application Default Credentials.*`)
		_, err = ociartifact.Pull(ctx, primary, ociartifact.PullOptions{})
		c.Assert(err, qt.IsNotNil)
	})
}

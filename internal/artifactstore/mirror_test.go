package artifactstore_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
	"testing"

	qt "github.com/frankban/quicktest"
	"oras.land/oras-go/v2/errdef"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/ociartifact"
)

func newMirror(primary, backup *fakeBucket) *artifactstore.Mirror {
	return artifactstore.NewMirror(
		artifactstore.Store{Name: "primary", Target: artifactstore.NewTarget(primary, "app")},
		artifactstore.Store{Name: "backup", Target: artifactstore.NewTarget(backup, "app")},
	)
}

// errOutage is what a stopped store answers: the dial is refused.
var errOutage = &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}

func TestMirror_HappyPath(t *testing.T) {
	t.Run("a push writes the same objects to the primary and the backup", func(t *testing.T) {
		c := qt.New(t)
		primary, backup := newFakeBucket(), newFakeBucket()

		_, err := ociartifact.PushTo(context.Background(), newMirror(primary, backup), migrationFiles("CREATE TABLE t (id INT);"),
			ociartifact.PushOptions{ArtifactType: testArtifactType, Tags: []string{"prod"}, WriteOnceTags: []string{"v1"}})
		c.Assert(err, qt.IsNil)
		c.Assert(backup.keys(), qt.DeepEquals, primary.keys())
		c.Assert(primary.keys(), qt.Contains, "app/tags/v1")
	})

	t.Run("a pull reads from the backup when the primary is unavailable", func(t *testing.T) {
		c := qt.New(t)
		primary, backup := newFakeBucket(), newFakeBucket()
		pushed, err := ociartifact.PushTo(context.Background(), newMirror(primary, backup), migrationFiles("CREATE TABLE t (id INT);"),
			ociartifact.PushOptions{ArtifactType: testArtifactType, Tags: []string{"prod"}})
		c.Assert(err, qt.IsNil)
		primary.fail(errOutage)
		mirror := newMirror(primary, backup)

		pulled, err := ociartifact.PullFrom(context.Background(), mirror, "prod", ociartifact.PullOptions{})
		c.Assert(err, qt.IsNil)
		c.Assert(pulled.Descriptor.Digest, qt.Equals, pushed.Descriptor.Digest)
		name, backupServed := mirror.ServedBy()
		c.Assert(name, qt.Equals, "backup")
		c.Assert(backupServed, qt.IsTrue)
	})

	t.Run("a pull the primary answers names the primary", func(t *testing.T) {
		c := qt.New(t)
		primary, backup := newFakeBucket(), newFakeBucket()
		_, err := ociartifact.PushTo(context.Background(), newMirror(primary, backup), migrationFiles("CREATE TABLE t (id INT);"),
			ociartifact.PushOptions{ArtifactType: testArtifactType, Tags: []string{"prod"}})
		c.Assert(err, qt.IsNil)
		backup.fail(errOutage)
		mirror := newMirror(primary, backup)

		_, err = ociartifact.PullFrom(context.Background(), mirror, "prod", ociartifact.PullOptions{})
		c.Assert(err, qt.IsNil)
		name, backupServed := mirror.ServedBy()
		c.Assert(name, qt.Equals, "primary")
		c.Assert(backupServed, qt.IsFalse)
	})

	t.Run("a pull reads from the backup when the primary answers a server error", func(t *testing.T) {
		c := qt.New(t)
		primary, backup := newFakeBucket(), newFakeBucket()
		_, err := ociartifact.PushTo(context.Background(), newMirror(primary, backup), migrationFiles("CREATE TABLE t (id INT);"),
			ociartifact.PushOptions{ArtifactType: testArtifactType, Tags: []string{"prod"}})
		c.Assert(err, qt.IsNil)
		primary.fail(fmt.Errorf("503 Slow Down: %w", artifactstore.ErrUnavailable))

		_, err = ociartifact.PullFrom(context.Background(), newMirror(primary, backup), "prod", ociartifact.PullOptions{})
		c.Assert(err, qt.IsNil)
	})
}

func TestMirror_FailurePath(t *testing.T) {
	t.Run("a primary that answers not found ends the pull", func(t *testing.T) {
		c := qt.New(t)
		primary, backup := newFakeBucket(), newFakeBucket()
		_, err := ociartifact.PushTo(context.Background(), artifactstore.NewTarget(backup, "app"), migrationFiles("CREATE TABLE t (id INT);"),
			ociartifact.PushOptions{ArtifactType: testArtifactType, Tags: []string{"prod"}})
		c.Assert(err, qt.IsNil)

		_, err = ociartifact.PullFrom(context.Background(), newMirror(primary, backup), "prod", ociartifact.PullOptions{})
		c.Assert(err, qt.ErrorIs, errdef.ErrNotFound)
	})

	t.Run("a primary that refuses access ends the pull", func(t *testing.T) {
		c := qt.New(t)
		primary, backup := newFakeBucket(), newFakeBucket()
		_, err := ociartifact.PushTo(context.Background(), newMirror(primary, backup), migrationFiles("CREATE TABLE t (id INT);"),
			ociartifact.PushOptions{ArtifactType: testArtifactType, Tags: []string{"prod"}})
		c.Assert(err, qt.IsNil)
		denied := errors.New("403 AccessDenied")
		primary.fail(denied)

		_, err = ociartifact.PullFrom(context.Background(), newMirror(primary, backup), "prod", ociartifact.PullOptions{})
		c.Assert(err, qt.ErrorIs, denied)
	})

	t.Run("a backup write that fails fails the push", func(t *testing.T) {
		c := qt.New(t)
		primary, backup := newFakeBucket(), newFakeBucket()
		backup.fail(errOutage)

		_, err := ociartifact.PushTo(context.Background(), newMirror(primary, backup), migrationFiles("CREATE TABLE t (id INT);"),
			ociartifact.PushOptions{ArtifactType: testArtifactType, Tags: []string{"prod"}})
		c.Assert(err, qt.ErrorIs, syscall.ECONNREFUSED)
		c.Assert(err, qt.ErrorMatches, `(?s).*backup: .*`)
	})

	t.Run("a version a backup holds for other content is refused before any tag moves", func(t *testing.T) {
		c := qt.New(t)
		primary, backup := newFakeBucket(), newFakeBucket()
		_, err := ociartifact.PushTo(context.Background(), artifactstore.NewTarget(backup, "app"), migrationFiles("CREATE TABLE other (id INT);"),
			ociartifact.PushOptions{ArtifactType: testArtifactType, WriteOnceTags: []string{"v1"}})
		c.Assert(err, qt.IsNil)

		_, err = ociartifact.PushTo(context.Background(), newMirror(primary, backup), migrationFiles("CREATE TABLE t (id INT);"),
			ociartifact.PushOptions{ArtifactType: testArtifactType, Tags: []string{"prod"}, WriteOnceTags: []string{"v1"}})
		c.Assert(err, qt.ErrorIs, ociartifact.ErrTagConflict)
		c.Assert(primary.keys(), qt.Not(qt.Contains), "app/tags/v1")
		c.Assert(primary.keys(), qt.Not(qt.Contains), "app/tags/prod")
	})

	t.Run("a pull fails when every store is unavailable", func(t *testing.T) {
		c := qt.New(t)
		primary, backup := newFakeBucket(), newFakeBucket()
		primary.fail(errOutage)
		backup.fail(errOutage)

		_, err := ociartifact.PullFrom(context.Background(), newMirror(primary, backup), "prod", ociartifact.PullOptions{})
		c.Assert(err, qt.ErrorMatches, `(?s).*primary: .*backup: .*`)
	})
}

func TestIsUnavailable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "a refused dial", err: errOutage, want: true},
		{name: "a server error", err: fmt.Errorf("wrapped: %w", artifactstore.ErrUnavailable), want: true},
		{name: "a deadline", err: context.DeadlineExceeded, want: true},
		{name: "a canceled run", err: context.Canceled, want: false},
		{name: "not found", err: errdef.ErrNotFound, want: false},
		{name: "a digest mismatch", err: artifactstore.ErrDigestMismatch, want: false},
		{name: "an access refusal", err: errors.New("403 AccessDenied"), want: false},
		{name: "no error", err: nil, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(artifactstore.IsUnavailable(test.err), qt.Equals, test.want)
		})
	}
}

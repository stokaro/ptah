package artifactstore_test

import (
	"context"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/errdef"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/ociartifact"
)

const testArtifactType = "application/vnd.ptah.test.v1"

func migrationFiles(body string) fstest.MapFS {
	return fstest.MapFS{"1_init.sql": {Data: []byte(body)}}
}

func pushFiles(target *artifactstore.Target, body string, tags, writeOnce []string) (ociartifact.PushResult, error) {
	return ociartifact.PushTo(context.Background(), target, migrationFiles(body), ociartifact.PushOptions{
		ArtifactType:  testArtifactType,
		Tags:          tags,
		WriteOnceTags: writeOnce,
	})
}

func TestTarget_HappyPath(t *testing.T) {
	t.Run("lays a pushed artifact out under the repository path", func(t *testing.T) {
		c := qt.New(t)
		bucket := newFakeBucket()
		target := artifactstore.NewTarget(bucket, "teams/app")

		pushed, err := pushFiles(target, "CREATE TABLE t (id INT);", []string{"v1"}, nil)
		c.Assert(err, qt.IsNil)

		manifestKey := "teams/app/blobs/sha256/" + pushed.Descriptor.Digest.Encoded()
		c.Assert(bucket.keys(), qt.Contains, manifestKey)
		c.Assert(bucket.keys(), qt.Contains, "teams/app/tags/v1")
		layerKey := "teams/app/blobs/sha256/" + digest.FromString("CREATE TABLE t (id INT);").Encoded()
		c.Assert(bucket.keys(), qt.Contains, layerKey)
	})

	t.Run("pulls back the bytes it pushed by tag and by digest", func(t *testing.T) {
		c := qt.New(t)
		target := artifactstore.NewTarget(newFakeBucket(), "app")
		pushed, err := pushFiles(target, "CREATE TABLE t (id INT);", []string{"v1"}, nil)
		c.Assert(err, qt.IsNil)

		byTag, err := ociartifact.PullFrom(context.Background(), target, "v1", ociartifact.PullOptions{})
		c.Assert(err, qt.IsNil)
		c.Assert(byTag.Descriptor.Digest, qt.Equals, pushed.Descriptor.Digest)
		body, err := fs.ReadFile(byTag.FileSystem, "1_init.sql")
		c.Assert(err, qt.IsNil)
		c.Assert(string(body), qt.Equals, "CREATE TABLE t (id INT);")

		byDigest, err := ociartifact.PullFrom(context.Background(), target, pushed.Descriptor.Digest.String(), ociartifact.PullOptions{})
		c.Assert(err, qt.IsNil)
		c.Assert(byDigest.Descriptor.Digest, qt.Equals, pushed.Descriptor.Digest)
	})

	t.Run("a second push of the same version and the same content is accepted", func(t *testing.T) {
		c := qt.New(t)
		target := artifactstore.NewTarget(newFakeBucket(), "app")
		pushed, err := pushFiles(target, "CREATE TABLE t (id INT);", nil, []string{"v1"})
		c.Assert(err, qt.IsNil)

		held, err := target.TagOnce(context.Background(), pushed.Descriptor, "v1")
		c.Assert(err, qt.IsNil)
		c.Assert(held.Digest, qt.Equals, pushed.Descriptor.Digest)
	})
}

func TestTarget_FailurePath(t *testing.T) {
	t.Run("a second push of other content under a version is refused", func(t *testing.T) {
		c := qt.New(t)
		target := artifactstore.NewTarget(newFakeBucket(), "app")
		first, err := pushFiles(target, "CREATE TABLE a (id INT);", nil, []string{"v1"})
		c.Assert(err, qt.IsNil)

		_, err = pushFiles(target, "CREATE TABLE b (id INT);", nil, []string{"v1"})
		c.Assert(err, qt.ErrorIs, ociartifact.ErrTagConflict)

		held, err := target.Resolve(context.Background(), "v1")
		c.Assert(err, qt.IsNil)
		c.Assert(held.Digest, qt.Equals, first.Descriptor.Digest)
	})

	t.Run("the conditional tag write answers what the tag already holds", func(t *testing.T) {
		c := qt.New(t)
		target := artifactstore.NewTarget(newFakeBucket(), "app")
		first, err := pushFiles(target, "CREATE TABLE a (id INT);", nil, []string{"v1"})
		c.Assert(err, qt.IsNil)
		second, err := pushFiles(target, "CREATE TABLE b (id INT);", []string{"other"}, nil)
		c.Assert(err, qt.IsNil)

		held, err := target.TagOnce(context.Background(), second.Descriptor, "v1")
		c.Assert(err, qt.IsNil)
		c.Assert(held.Digest, qt.Equals, first.Descriptor.Digest)
	})

	t.Run("a blob whose content does not match its digest is refused on read", func(t *testing.T) {
		c := qt.New(t)
		bucket := newFakeBucket()
		target := artifactstore.NewTarget(bucket, "app")
		pushed, err := pushFiles(target, "CREATE TABLE t (id INT);", []string{"v1"}, nil)
		c.Assert(err, qt.IsNil)
		layer := digest.FromString("CREATE TABLE t (id INT);")
		bucket.set("app/blobs/sha256/"+layer.Encoded(), []byte("DROP TABLE t; -- id"))

		_, err = ociartifact.PullFrom(context.Background(), target, "v1", ociartifact.PullOptions{})
		c.Assert(err, qt.ErrorIs, artifactstore.ErrDigestMismatch)

		manifest := pushed.Descriptor
		bucket.set("app/blobs/sha256/"+manifest.Digest.Encoded(), []byte(`{"mediaType":"x"}`))
		_, err = target.Fetch(context.Background(), manifest)
		c.Assert(err, qt.ErrorIs, artifactstore.ErrDigestMismatch)
	})

	t.Run("content that does not match the descriptor is not written", func(t *testing.T) {
		c := qt.New(t)
		bucket := newFakeBucket()
		target := artifactstore.NewTarget(bucket, "app")
		desc := ocispec.Descriptor{MediaType: "x", Digest: digest.FromString("expected"), Size: int64(len("expected"))}

		err := target.Push(context.Background(), desc, strings.NewReader("tampered"))
		c.Assert(err, qt.ErrorIs, artifactstore.ErrDigestMismatch)
		c.Assert(bucket.keys(), qt.HasLen, 0)
	})

	t.Run("an absent tag is not found", func(t *testing.T) {
		c := qt.New(t)
		target := artifactstore.NewTarget(newFakeBucket(), "app")
		_, err := target.Resolve(context.Background(), "v9")
		c.Assert(err, qt.ErrorIs, errdef.ErrNotFound)
	})
}

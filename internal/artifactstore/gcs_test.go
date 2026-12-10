package artifactstore_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	qt "github.com/frankban/quicktest"
	"oras.land/oras-go/v2/errdef"

	"ptah.run/internal/artifactstore"
	"ptah.run/internal/ociartifact"
)

// fakeGCS answers the part of the Google Cloud Storage JSON API the backend
// sends: media uploads, objects.get with alt=media, and objects.get for
// metadata. It evaluates ifGenerationMatch=0 as the service does, so a test
// can tell a conditional write from a plain one.
type fakeGCS struct {
	mu          sync.Mutex
	objects     map[string][]byte
	conditional []string
	status      int
}

func startFakeGCS(c *qt.C) *fakeGCS {
	c.Helper()
	fake := &fakeGCS{objects: make(map[string][]byte)}
	server := httptest.NewServer(fake)
	c.Cleanup(server.Close)
	c.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(server.URL, "http://"))
	return fake
}

func (f *fakeGCS) fail(status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status = status
}

func (f *fakeGCS) conditionalWrites() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.conditional...)
}

func (f *fakeGCS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.status != 0 {
		http.Error(w, `{"error":{"message":"backend error"}}`, f.status)
		return
	}
	const uploadPrefix, objectPrefix = "/upload/storage/v1/b/bucket/o", "/storage/v1/b/bucket/o/"
	switch {
	case r.Method == http.MethodPost && r.URL.Path == uploadPrefix && r.URL.Query().Get("uploadType") == "media":
		name := r.URL.Query().Get("name")
		if r.URL.Query().Get("ifGenerationMatch") == "0" {
			f.conditional = append(f.conditional, name)
			if _, exists := f.objects[name]; exists {
				http.Error(w, `{"error":{"code":412,"message":"conditionNotMet"}}`, http.StatusPreconditionFailed)
				return
			}
		}
		body, _ := io.ReadAll(r.Body)
		f.objects[name] = body
		writeObjectResource(w, name)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.EscapedPath(), objectPrefix):
		name, err := url.PathUnescape(strings.TrimPrefix(r.URL.EscapedPath(), objectPrefix))
		data, exists := f.objects[name]
		if err != nil || !exists {
			http.Error(w, `{"error":{"code":404,"message":"No such object"}}`, http.StatusNotFound)
			return
		}
		if r.URL.Query().Get("alt") == "media" {
			_, _ = w.Write(data)
			return
		}
		writeObjectResource(w, name)
	default:
		http.Error(w, `{"error":{"message":"unexpected request"}}`, http.StatusBadRequest)
	}
}

// writeObjectResource answers with the object resource the JSON API returns
// for name.
func writeObjectResource(w http.ResponseWriter, name string) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(struct {
		Name string `json:"name"`
	}{Name: name})
}

func openGCSTarget(c *qt.C) *artifactstore.Target {
	c.Helper()
	ref, err := artifactstore.ParseReference("gs://bucket/teams/app")
	c.Assert(err, qt.IsNil)
	target, err := artifactstore.Open(context.Background(), ref)
	c.Assert(err, qt.IsNil)
	return target
}

func TestGCS_HappyPath(t *testing.T) {
	c := qt.New(t)
	fake := startFakeGCS(c)
	target := openGCSTarget(c)

	pushed, err := pushFiles(target, "CREATE TABLE t (id INT);", []string{"v1", "prod"}, []string{"v1"})
	c.Assert(err, qt.IsNil)
	c.Assert(fake.conditionalWrites(), qt.Contains, "teams/app/tags/v1")
	c.Assert(fake.conditionalWrites(), qt.Not(qt.Contains), "teams/app/tags/prod")

	pulled, err := ociartifact.PullFrom(context.Background(), target, "prod", ociartifact.PullOptions{})
	c.Assert(err, qt.IsNil)
	c.Assert(pulled.Descriptor.Digest, qt.Equals, pushed.Descriptor.Digest)
	exists, err := target.Exists(context.Background(), pushed.Descriptor)
	c.Assert(err, qt.IsNil)
	c.Assert(exists, qt.IsTrue)
}

func TestGCS_FailurePath(t *testing.T) {
	t.Run("a version the bucket holds for other content is refused", func(t *testing.T) {
		c := qt.New(t)
		startFakeGCS(c)
		target := openGCSTarget(c)
		first, err := pushFiles(target, "CREATE TABLE t (id INT);", []string{"v1"}, []string{"v1"})
		c.Assert(err, qt.IsNil)
		other, err := pushFiles(target, "CREATE TABLE u (id INT);", []string{"next"}, nil)
		c.Assert(err, qt.IsNil)

		held, err := target.TagOnce(context.Background(), other.Descriptor, "v1")
		c.Assert(err, qt.IsNil)
		c.Assert(held.Digest, qt.Equals, first.Descriptor.Digest)
		_, err = pushFiles(target, "CREATE TABLE u (id INT);", []string{"v1"}, []string{"v1"})
		c.Assert(err, qt.ErrorIs, ociartifact.ErrTagConflict)
	})

	t.Run("an absent tag is not found", func(t *testing.T) {
		c := qt.New(t)
		startFakeGCS(c)
		_, err := openGCSTarget(c).Resolve(context.Background(), "missing")
		c.Assert(err, qt.ErrorIs, errdef.ErrNotFound)
	})

	t.Run("a server error is an outage a backup may serve", func(t *testing.T) {
		c := qt.New(t)
		fake := startFakeGCS(c)
		fake.fail(http.StatusServiceUnavailable)
		_, err := openGCSTarget(c).Resolve(context.Background(), "v1")
		c.Assert(artifactstore.IsUnavailable(err), qt.IsTrue)
		c.Assert(err, qt.ErrorMatches, `.*Google Cloud Storage answered 503 Service Unavailable: backend error.*`)
	})

	t.Run("access denied is not an outage", func(t *testing.T) {
		c := qt.New(t)
		fake := startFakeGCS(c)
		fake.fail(http.StatusForbidden)
		_, err := openGCSTarget(c).Resolve(context.Background(), "v1")
		c.Assert(artifactstore.IsUnavailable(err), qt.IsFalse)
		c.Assert(err, qt.ErrorMatches, `.*Google Cloud Storage answered 403 Forbidden.*`)
	})
}

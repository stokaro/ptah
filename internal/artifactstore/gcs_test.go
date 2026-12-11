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
	"time"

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
	// status answers every request; next answers the next requests, one
	// status each, before the fake serves normally again.
	status   int
	next     []int
	noBucket bool
	requests int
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

func (f *fakeGCS) failNext(statuses ...int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next = append(f.next, statuses...)
}

// dropBucket makes every request answer as the service does for a bucket
// that does not exist.
func (f *fakeGCS) dropBucket() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.noBucket = true
}

func (f *fakeGCS) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

func (f *fakeGCS) conditionalWrites() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.conditional...)
}

func (f *fakeGCS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests++
	if f.noBucket {
		http.Error(w, `{"error":{"code":404,"message":"The specified bucket does not exist."}}`, http.StatusNotFound)
		return
	}
	if len(f.next) > 0 {
		status := f.next[0]
		f.next = f.next[1:]
		http.Error(w, `{"error":{"message":"backend error"}}`, status)
		return
	}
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

func TestGCS_RetriesAnUnavailableService(t *testing.T) {
	tests := []struct {
		name     string
		statuses []int
	}{
		{name: "a server error", statuses: []int{http.StatusServiceUnavailable}},
		{name: "throttling", statuses: []int{http.StatusTooManyRequests}},
		{name: "a request timeout then a server error", statuses: []int{http.StatusRequestTimeout, http.StatusBadGateway}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fake := startFakeGCS(c)
			target := openGCSTarget(c)
			pushed, err := pushFiles(target, "CREATE TABLE t (id INT);", []string{"prod"}, nil)
			c.Assert(err, qt.IsNil)
			fake.failNext(test.statuses...)
			before := fake.requestCount()

			resolved, err := target.Resolve(context.Background(), "prod")
			c.Assert(err, qt.IsNil)
			c.Assert(resolved.Digest, qt.Equals, pushed.Descriptor.Digest)
			c.Assert(fake.requestCount()-before, qt.Equals, len(test.statuses)+1)
		})
	}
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

	t.Run("a server error three times is an outage a backup may serve", func(t *testing.T) {
		c := qt.New(t)
		fake := startFakeGCS(c)
		fake.fail(http.StatusServiceUnavailable)
		_, err := openGCSTarget(c).Resolve(context.Background(), "v1")
		c.Assert(artifactstore.IsUnavailable(err), qt.IsTrue)
		c.Assert(err, qt.ErrorMatches, `.*Google Cloud Storage answered 503 Service Unavailable: backend error.*`)
		c.Assert(fake.requestCount(), qt.Equals, 3)
	})

	t.Run("access denied is not an outage and is not sent again", func(t *testing.T) {
		c := qt.New(t)
		fake := startFakeGCS(c)
		fake.fail(http.StatusForbidden)
		_, err := openGCSTarget(c).Resolve(context.Background(), "v1")
		c.Assert(artifactstore.IsUnavailable(err), qt.IsFalse)
		c.Assert(err, qt.ErrorMatches, `.*Google Cloud Storage answered 403 Forbidden.*`)
		c.Assert(fake.requestCount(), qt.Equals, 1)
	})

	t.Run("a bucket that does not exist is not a missing tag", func(t *testing.T) {
		c := qt.New(t)
		fake := startFakeGCS(c)
		fake.dropBucket()
		_, err := openGCSTarget(c).Resolve(context.Background(), "v1")
		c.Assert(err, qt.Not(qt.ErrorIs), errdef.ErrNotFound)
		c.Assert(err, qt.ErrorMatches, `.*Google Cloud Storage answered 404 Not Found: The specified bucket does not exist\..*`)
	})

	t.Run("a run that ends during the backoff sends nothing more", func(t *testing.T) {
		c := qt.New(t)
		fake := startFakeGCS(c)
		fake.fail(http.StatusServiceUnavailable)
		// Shorter than the first backoff, longer than a local request.
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		_, err := openGCSTarget(c).Resolve(ctx, "v1")
		c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
		c.Assert(err, qt.ErrorMatches, `(?s).*Google Cloud Storage answered 503.*`)
		c.Assert(fake.requestCount(), qt.Equals, 1)
	})
}

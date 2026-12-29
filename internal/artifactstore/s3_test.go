package artifactstore_test

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/errdef"

	"ptah.run/internal/artifactstore"
)

// fakeS3 answers every request with one status and S3 error code, and
// records the access key each request was signed with.
type fakeS3 struct {
	status int
	code   string

	mu   sync.Mutex
	keys []string
}

func startFakeS3(c *qt.C, status int, code string) (*fakeS3, string) {
	c.Helper()
	fake := &fakeS3{status: status, code: code}
	server := httptest.NewServer(fake)
	c.Cleanup(server.Close)
	return fake, server.URL
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	// "AWS4-HMAC-SHA256 Credential=<key>/<date>/..." names the access key.
	_, credential, _ := strings.Cut(r.Header.Get("Authorization"), "Credential=")
	key, _, _ := strings.Cut(credential, "/")
	f.keys = append(f.keys, key)
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(f.status)
	_, _ = w.Write([]byte("<Error><Code>" + f.code + "</Code><Message>refused</Message></Error>"))
}

func (f *fakeS3) signedWith() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.keys...)
}

// closedAddress returns a loopback address nothing listens on.
func closedAddress(c *qt.C) string {
	c.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	address := listener.Addr().String()
	c.Assert(listener.Close(), qt.IsNil)
	return address
}

// isolateAWS leaves the AWS SDK only what the test sets: no variables, no
// files and no instance metadata endpoint that answers.
func isolateAWS(c *qt.C) {
	c.Helper()
	dir := c.TempDir()
	for _, name := range []string{
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_DEFAULT_PROFILE",
		"AWS_REGION", "AWS_DEFAULT_REGION", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN",
		"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_EC2_METADATA_DISABLED",
	} {
		c.Setenv(name, "")
	}
	c.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "config"))
	c.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	c.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", "http://"+closedAddress(c))
	c.Setenv("AWS_MAX_ATTEMPTS", "1")
}

func openS3Target(c *qt.C, raw string) *artifactstore.Target {
	c.Helper()
	ref, err := artifactstore.ParseReference(raw)
	c.Assert(err, qt.IsNil)
	target, err := artifactstore.Open(context.Background(), ref)
	c.Assert(err, qt.IsNil)
	return target
}

func blobDescriptor(data []byte) ocispec.Descriptor {
	return ocispec.Descriptor{MediaType: ocispec.MediaTypeImageLayer, Digest: digest.FromBytes(data), Size: int64(len(data))}
}

func TestS3_HappyPath(t *testing.T) {
	t.Run("the profile parameter selects the shared configuration profile", func(t *testing.T) {
		c := qt.New(t)
		isolateAWS(c)
		credentials := filepath.Join(c.TempDir(), "credentials")
		c.Assert(os.WriteFile(credentials, []byte(
			"[default]\naws_access_key_id = AKIADEFAULT\naws_secret_access_key = default-secret\n\n"+
				"[deploy]\naws_access_key_id = AKIADEPLOY\naws_secret_access_key = deploy-secret\n",
		), 0o600), qt.IsNil)
		c.Setenv("AWS_SHARED_CREDENTIALS_FILE", credentials)
		fake, endpoint := startFakeS3(c, http.StatusNotFound, "NoSuchKey")

		target := openS3Target(c, "s3://bucket/app?profile=deploy&use_path_style=true&endpoint="+endpoint)
		exists, err := target.Exists(context.Background(), blobDescriptor([]byte("x")))
		c.Assert(err, qt.IsNil)
		c.Assert(exists, qt.IsFalse)
		c.Assert(fake.signedWith(), qt.DeepEquals, []string{"AKIADEPLOY"})
	})

	t.Run("a conditional write that raced another is resolved as present", func(t *testing.T) {
		c := qt.New(t)
		isolateAWS(c)
		c.Setenv("AWS_ACCESS_KEY_ID", "AKIATEST")
		c.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
		_, endpoint := startFakeS3(c, http.StatusConflict, "ConditionalRequestConflict")

		target := openS3Target(c, "s3://bucket/app?use_path_style=true&endpoint="+endpoint)
		data := []byte("layer")
		err := target.Push(context.Background(), blobDescriptor(data), bytes.NewReader(data))
		c.Assert(err, qt.ErrorIs, errdef.ErrAlreadyExists)
	})
}

func TestS3_FailurePath(t *testing.T) {
	t.Run("a credential chain that finds nothing is a refusal, not an outage", func(t *testing.T) {
		c := qt.New(t)
		isolateAWS(c)

		// The bucket's endpoint refuses connections too, so only the
		// credential failure tells this apart from an outage.
		target := openS3Target(c, "s3://bucket/app?use_path_style=true&endpoint=http://"+closedAddress(c))
		_, err := target.Resolve(context.Background(), "prod")
		c.Assert(err, qt.ErrorMatches, `(?s).*obtaining the credentials for the store failed.*`)
		c.Assert(artifactstore.IsUnavailable(err), qt.IsFalse)
	})

	t.Run("a 403 on a read names the list permission", func(t *testing.T) {
		c := qt.New(t)
		isolateAWS(c)
		c.Setenv("AWS_ACCESS_KEY_ID", "AKIATEST")
		c.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
		_, endpoint := startFakeS3(c, http.StatusForbidden, "AccessDenied")

		target := openS3Target(c, "s3://bucket/app?use_path_style=true&endpoint="+endpoint)
		_, err := target.Exists(context.Background(), blobDescriptor([]byte("x")))
		c.Assert(err, qt.ErrorMatches, `(?s).*403.*S3 answers 403 rather than 404 for a key that does not exist `+
			`when the credential lacks s3:ListBucket on the bucket.*`)
		c.Assert(artifactstore.IsUnavailable(err), qt.IsFalse)
	})

	t.Run("a profile the configuration does not hold is refused at open", func(t *testing.T) {
		c := qt.New(t)
		isolateAWS(c)
		ref, err := artifactstore.ParseReference("s3://bucket/app?profile=missing")
		c.Assert(err, qt.IsNil)
		target, err := artifactstore.Open(context.Background(), ref)
		c.Assert(err, qt.ErrorMatches, `.*load the AWS configuration: failed to get shared config profile, missing`)
		c.Assert(target, qt.IsNil)
	})
}

func TestS3PreservesMissingRoleErrors(t *testing.T) {
	c := qt.New(t)
	isolateAWS(c)
	metadata := httptest.NewServer(http.NotFoundHandler())
	c.Cleanup(metadata.Close)
	c.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", metadata.URL)
	store := openS3Target(c, "s3://bucket/app?use_path_style=true&endpoint=http://"+closedAddress(c))
	data := []byte("body")
	desc := blobDescriptor(data)

	_, resolveErr := store.Resolve(c.Context(), "prod")
	_, existsErr := store.Exists(c.Context(), desc)
	pushErr := store.Push(c.Context(), desc, bytes.NewReader(data))

	for _, err := range []error{resolveErr, existsErr, pushErr} {
		c.Assert(err, qt.ErrorMatches, `(?s).*obtaining the credentials for the store failed.*`)
		c.Assert(err, qt.Not(qt.ErrorIs), errdef.ErrNotFound)
		c.Assert(err, qt.Not(qt.ErrorIs), errdef.ErrAlreadyExists)
		c.Assert(err, qt.Not(qt.ErrorIs), artifactstore.ErrObjectNotFound)
		c.Assert(artifactstore.IsUnavailable(err), qt.IsFalse)
	}
}

package artifactstore_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"syscall"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	qt "github.com/frankban/quicktest"
	"golang.org/x/oauth2"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote/errcode"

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
		name, cause := mirror.ServedBy()
		c.Assert(name, qt.Equals, "backup")
		c.Assert(cause, qt.ErrorIs, syscall.ECONNREFUSED)
		c.Assert(cause, qt.ErrorMatches, `primary: .*connection refused`)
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
		name, cause := mirror.ServedBy()
		c.Assert(name, qt.Equals, "primary")
		c.Assert(cause, qt.IsNil)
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

// refusals are the transport errors a store answers about its configuration.
// Each is shaped the way net/http and the provider SDKs return it, so a
// classification that reads *url.Error or net.Error as an outage sees them as
// one.
var refusals = []struct {
	name string
	err  error
}{
	{
		name: "a certificate signed by an unknown authority",
		err:  &url.Error{Op: "Get", URL: "https://store.example/app", Err: x509.UnknownAuthorityError{}},
	},
	{
		name: "a certificate that does not verify",
		err: &url.Error{Op: "Get", URL: "https://store.example/app", Err: &tls.CertificateVerificationError{
			Err: x509.HostnameError{Host: "store.example"},
		}},
	},
	{
		name: "a revoked Google token",
		err: &url.Error{Op: "Get", URL: "https://storage.googleapis.com/app", Err: &oauth2.RetrieveError{
			ErrorCode: "invalid_grant", Response: &http.Response{StatusCode: http.StatusBadRequest},
		}},
	},
	{
		name: "an Azure credential the identity service refuses",
		err:  &url.Error{Op: "Get", URL: "https://account.blob.core.windows.net/app", Err: &azidentity.AuthenticationFailedError{}},
	},
	{
		name: "a host name that does not resolve",
		err: &url.Error{Op: "Get", URL: "https://no-such-bucket.example/app", Err: &net.OpError{
			Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "no-such-bucket.example", IsNotFound: true},
		}},
	},
	{
		name: "a name lookup whose answer has no usable address",
		err: &url.Error{Op: "Get", URL: "https://store.example/app", Err: &net.OpError{
			Op: "dial", Net: "tcp4", Err: &net.DNSError{Err: "no suitable address found", Name: "store.example"},
		}},
	},
	{
		name: "a proxy that does not accept the connection",
		err: &url.Error{Op: "Get", URL: "https://store.example/app", Err: &net.OpError{
			Op: "proxyconnect", Net: "tcp", Err: &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)},
		}},
	},
	{
		name: "a refusal inside a server error",
		err:  fmt.Errorf("%w: %w", artifactstore.ErrUnavailable, &url.Error{Op: "Get", URL: "https://store.example", Err: x509.UnknownAuthorityError{}}),
	},
}

func TestMirror_RefusalEndsThePull(t *testing.T) {
	for _, test := range refusals {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			primary, backup := newFakeBucket(), newFakeBucket()
			_, err := ociartifact.PushTo(context.Background(), newMirror(primary, backup), migrationFiles("CREATE TABLE t (id INT);"),
				ociartifact.PushOptions{ArtifactType: testArtifactType, Tags: []string{"prod"}})
			c.Assert(err, qt.IsNil)
			primary.fail(test.err)
			readsBefore := backup.readCount()

			_, err = ociartifact.PullFrom(context.Background(), newMirror(primary, backup), "prod", ociartifact.PullOptions{})
			c.Assert(err, qt.ErrorIs, test.err)
			c.Assert(backup.readCount(), qt.Equals, readsBefore)
		})
	}
}

func TestIsUnavailable_Refusals(t *testing.T) {
	for _, test := range refusals {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(artifactstore.IsUnavailable(test.err), qt.IsFalse)
		})
	}
}

func TestIsUnavailable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "a refused dial", err: &url.Error{Op: "Get", URL: "http://127.0.0.1:1/app", Err: errOutage}, want: true},
		{
			name: "a connection the server closed before the request was on it",
			err:  &url.Error{Op: "Get", URL: "http://127.0.0.1:1/app", Err: errors.New("http: server closed idle connection")},
			want: true,
		},
		{
			name: "a reset read",
			err:  &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)},
			want: true,
		},
		{
			name: "an aborted read",
			err:  &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNABORTED)},
			want: true,
		},
		{name: "a read that timed out", err: &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}, want: true},
		{
			name: "a resolver that failed for now",
			err:  &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "server misbehaving", IsTemporary: true}},
			want: true,
		},
		{
			name: "a resolver that timed out",
			err:  &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "i/o timeout", IsTimeout: true}},
			want: true,
		},
		{name: "a resolver that failed for now, outside a dial", err: &net.DNSError{Err: "server misbehaving", IsTemporary: true}, want: true},
		{name: "a request timeout", err: &url.Error{Op: "Get", URL: "http://store.example", Err: context.DeadlineExceeded}, want: true},
		{name: "a connection the server closed before it answered", err: &url.Error{Op: "Get", URL: "http://store.example", Err: io.EOF}, want: true},
		{name: "a body that ended", err: fmt.Errorf("read body: %w", io.EOF), want: false},
		{name: "a response cut short", err: fmt.Errorf("read body: %w", io.ErrUnexpectedEOF), want: true},
		{name: "a server error", err: fmt.Errorf("wrapped: %w", artifactstore.ErrUnavailable), want: true},
		{name: "a registry server error", err: &errcode.ErrorResponse{StatusCode: http.StatusServiceUnavailable}, want: true},
		{name: "a registry timeout", err: &errcode.ErrorResponse{StatusCode: http.StatusRequestTimeout}, want: true},
		{name: "a registry access refusal", err: &errcode.ErrorResponse{StatusCode: http.StatusForbidden}, want: false},
		{name: "a write on a closed connection", err: &net.OpError{Op: "write", Net: "tcp", Err: net.ErrClosed}, want: false},
		{name: "a canceled run", err: context.Canceled, want: false},
		{name: "not found", err: errdef.ErrNotFound, want: false},
		{name: "a digest mismatch", err: artifactstore.ErrDigestMismatch, want: false},
		{name: "no error", err: nil, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(artifactstore.IsUnavailable(test.err), qt.Equals, test.want)
		})
	}
}

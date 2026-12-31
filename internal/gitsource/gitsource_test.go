package gitsource_test

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/gitsource"
	"ptah.run/internal/gitsource/gitsourcetest"
)

func TestParseReference_HappyPath(t *testing.T) {
	tests := []struct {
		name, raw, dial string
	}{
		{name: "https", raw: "git+https://git.example.com/acme/app.git", dial: "https://git.example.com/acme/app.git"},
		{name: "https with a port", raw: "git+https://git.example.com:8443/app.git", dial: "https://git.example.com:8443/app.git"},
		{name: "ssh with a user", raw: "git+ssh://git@git.example.com/acme/app.git", dial: "ssh://git@git.example.com/acme/app.git"},
		{name: "https in another letter case", raw: "GIT+HTTPS://git.example.com/acme/App.git", dial: "https://git.example.com/acme/App.git"},
		{name: "ssh in another letter case", raw: "Git+SSH://git@git.example.com/acme/App.git", dial: "ssh://git@git.example.com/acme/App.git"},
		{name: "an IDNA form", raw: "git+https://xn--github-qyd.com/acme/app.git", dial: "https://xn--github-qyd.com/acme/app.git"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reference, err := gitsource.ParseReference(test.raw)
			c.Assert(err, qt.IsNil)
			c.Assert(reference.Raw, qt.Equals, test.raw)
			c.Assert(reference.URL.String(), qt.Equals, test.dial)
			c.Assert(gitsource.IsReference(test.raw), qt.IsTrue)
		})
	}
}

func TestParseReference_FailurePath(t *testing.T) {
	tests := []struct {
		name, raw, says string
	}{
		{name: "another scheme", raw: "git+http://git.example.com/app.git", says: `.*neither git\+https:// nor git\+ssh://`},
		{name: "a credential in an https URL", raw: "git+https://deploy:secret@git.example.com/app.git", // #nosec G101 -- the URL the test requires refused
			says: `.*put the credential in PTAH_GIT_USERNAME and PTAH_GIT_PASSWORD.*`},
		{name: "a password in an ssh URL", raw: "git+ssh://git:secret@git.example.com/app.git", // #nosec G101 -- the URL the test requires refused
			says: `.*SSH authenticates with a key.*`},
		{name: "no host", raw: "git+https:///app.git", says: `.*no host`},
		{name: "U+0130 in the host", raw: "git+https://gİthub.com/acme/app.git",
			says: `invalid Git reference "git\+https://g%C4%B0thub.com/acme/app.git": the host has a byte outside printable ASCII; write it in its xn-- form`},
		{name: "U+0130 percent-escaped in the host", raw: "git+https://g%C4%B0thub.com/acme/app.git", says: `.*the host has a byte outside printable ASCII.*`},
		{name: "U+0130 in an ssh host", raw: "git+ssh://git@gİthub.com/acme/app.git", says: `.*the host has a byte outside printable ASCII.*`},
		{name: "no repository", raw: "git+https://git.example.com/", says: `.*no repository path`},
		{name: "a query", raw: "git+https://git.example.com/app.git?ref=main", says: `.*no query or fragment.*`},
		{name: "a fragment", raw: "git+https://git.example.com/app.git#db/schema.hcl", says: `.*no query or fragment.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reference, err := gitsource.ParseReference(test.raw)
			c.Assert(err, qt.ErrorIs, gitsource.ErrReference)
			c.Assert(err, qt.ErrorMatches, test.says)
			c.Assert(reference, qt.DeepEquals, gitsource.Reference{})
		})
	}
}

func TestParseReference_RefusalKeepsTheCredentialOut(t *testing.T) {
	tests := []struct {
		name, raw, shows string
	}{
		{name: "a password in an https URL", raw: "git+https://deploy:s3cret@git.example.com/app.git", // #nosec G101 -- this row's value is what the test looks for
			shows: "git+https://git.example.com/app.git"},
		{name: "a token as the https user", raw: "git+https://s3cret@git.example.com/app.git", // #nosec G101 -- this row's value is what the test looks for
			shows: "git+https://git.example.com/app.git"},
		{name: "a password in an ssh URL", raw: "git+ssh://git:s3cret@git.example.com/app.git", // #nosec G101 -- this row's value is what the test looks for
			shows: "git+ssh://git@git.example.com/app.git"},
		{name: "another scheme", raw: "git+http://deploy:s3cret@git.example.com/app.git", // #nosec G101 -- this row's value is what the test looks for
			shows: "git+http://git.example.com/app.git"},
		{name: "no repository", raw: "git+https://deploy:s3cret@git.example.com/", // #nosec G101 -- this row's value is what the test looks for
			shows: "git+https://git.example.com/"},
		{name: "a query", raw: "git+ssh://git:s3cret@git.example.com/app.git?ref=main", // #nosec G101 -- this row's value is what the test looks for
			shows: "git+ssh://git@git.example.com/app.git?ref=main"},
		{name: "a URL net/url refuses", raw: "git+https://deploy:s3cr#et@git.example.com/app.git", // #nosec G101 -- this row's value is what the test looks for
			shows: "git+https://deploy:***@git.example.com/app.git"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := gitsource.ParseReference(test.raw)
			c.Assert(err, qt.ErrorIs, gitsource.ErrReference)
			c.Assert(err.Error(), qt.Contains, test.shows)
			c.Assert(err.Error(), qt.Not(qt.Contains), "s3cr")
		})
	}
}

func TestIsReference_FailurePath(t *testing.T) {
	for _, raw := range []string{"oci://registry.example.com/schema:1", "https://git.example.com/app.git", "git@git.example.com:app.git"} {
		t.Run(raw, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(gitsource.IsReference(raw), qt.IsFalse)
		})
	}
}

// What Fetch refuses before it dials anything: the transport is never used,
// so none is given.
func TestFetch_FailurePath(t *testing.T) {
	reference, err := gitsource.ParseReference("git+https://git.example.com/app.git")
	qt.New(t).Assert(err, qt.IsNil)
	commit := "0123456789abcdef0123456789abcdef01234567"
	tests := []struct {
		name    string
		ref     gitsource.Ref
		path    string
		kind    gitsource.Kind
		is      error
		matches string
	}{
		{name: "no ref", path: "db/schema.hcl", is: gitsource.ErrRef, matches: `.*name a branch, a tag or a commit`},
		{name: "a branch and a tag", ref: gitsource.Ref{Branch: "main", Tag: "v1"}, path: "db/schema.hcl", is: gitsource.ErrRef, matches: `.*not both`},
		{name: "a short commit", ref: gitsource.Ref{Commit: "0123abcd"}, path: "db/schema.hcl", is: gitsource.ErrRef, matches: `.*full 40-character lowercase id`},
		{name: "an uppercase commit", ref: gitsource.Ref{Commit: "0123456789ABCDEF0123456789ABCDEF01234567"}, path: "db/schema.hcl", is: gitsource.ErrRef, matches: `.*full 40-character lowercase id`},
		{name: "a branch that is no ref name", ref: gitsource.Ref{Branch: "main..x"}, path: "db/schema.hcl", is: gitsource.ErrRef, matches: `.*is not a ref name`},
		{name: "no path", ref: gitsource.Ref{Branch: "main"}, is: gitsource.ErrSelection, matches: `.*no path given`},
		{name: "a parent element", ref: gitsource.Ref{Commit: commit}, path: "../schema.hcl", is: gitsource.ErrSelection, matches: `.*element "\.\."`},
		{name: "an absolute path", ref: gitsource.Ref{Branch: "main"}, path: "/db/schema.hcl", is: gitsource.ErrSelection, matches: `.*empty element`},
		{name: "the root as a file", ref: gitsource.Ref{Branch: "main"}, path: ".", kind: gitsource.File, is: gitsource.ErrSelection, matches: `.*element "\."`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, err := gitsource.Fetch(context.Background(), gitsource.Options{Reference: reference, Ref: test.ref, Path: test.path, Kind: test.kind})
			c.Assert(err, qt.ErrorIs, test.is)
			c.Assert(err, qt.ErrorMatches, test.matches)
			c.Assert(result, qt.DeepEquals, gitsource.Result{})
		})
	}
}

func TestDial_FailurePath(t *testing.T) {
	https, err := gitsource.ParseReference("git+https://git.example.com/app.git")
	qt.New(t).Assert(err, qt.IsNil)
	ssh, err := gitsource.ParseReference("git+ssh://git@git.example.com/app.git")
	qt.New(t).Assert(err, qt.IsNil)
	tests := []struct {
		name        string
		reference   gitsource.Reference
		credentials gitsource.Credentials
		trust       gitsource.Trust
		is          error
		matches     string
	}{
		{name: "an SSH key for HTTPS", reference: https, credentials: gitsource.Credentials{SSHKey: []byte("key")},
			is: gitsource.ErrReference, matches: `.*is HTTPS, and PTAH_GIT_SSH_KEY_FILE is set`},
		{name: "known hosts for HTTPS", reference: https, trust: gitsource.Trust{KnownHostsFile: "known_hosts"},
			is: gitsource.ErrReference, matches: `.*known hosts are for SSH`},
		{name: "a password for SSH", reference: ssh, credentials: gitsource.Credentials{Password: "secret"},
			is: gitsource.ErrReference, matches: `.*is SSH, and PTAH_GIT_USERNAME or PTAH_GIT_PASSWORD is set`},
		{name: "a CA file for SSH", reference: ssh, trust: gitsource.Trust{CAFile: "ca.pem"},
			is: gitsource.ErrReference, matches: `.*a CA file is for HTTPS`},
		{name: "SSH without known hosts", reference: ssh, credentials: gitsource.Credentials{SSHKey: []byte("key")},
			is: gitsource.ErrNoKnownHosts, matches: `.*give the server's host keys with --known-hosts-file`},
		{name: "SSH without a key", reference: ssh, trust: gitsource.Trust{KnownHostsFile: "known_hosts"},
			is: gitsource.ErrReference, matches: `.*needs a key; name its file in PTAH_GIT_SSH_KEY_FILE`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			transport, auth, err := gitsource.Dial(test.reference, test.credentials, test.trust)
			c.Assert(err, qt.ErrorIs, test.is)
			c.Assert(err, qt.ErrorMatches, test.matches)
			c.Assert(transport, qt.IsNil)
			c.Assert(auth, qt.IsNil)
		})
	}
}

func TestCredentialsFromEnvironment_HappyPath(t *testing.T) {
	c := qt.New(t)
	environment := map[string]string{
		gitsource.UsernameEnv: "deploy", gitsource.PasswordEnv: "token", gitsource.SSHKeyFileEnv: "/keys/deploy",
	}
	credentials, err := gitsource.CredentialsFromEnvironment(
		func(name string) string { return environment[name] },
		func(name string) ([]byte, error) { return []byte("key of " + name), nil },
	)
	c.Assert(err, qt.IsNil)
	c.Assert(credentials, qt.DeepEquals, gitsource.Credentials{Username: "deploy", Password: "token", SSHKey: []byte("key of /keys/deploy")})
}

func TestCredentialsFromEnvironment_FailurePath(t *testing.T) {
	c := qt.New(t)
	missing := errors.New("no such file")
	credentials, err := gitsource.CredentialsFromEnvironment(
		func(name string) string { return map[string]string{gitsource.SSHKeyFileEnv: "/keys/gone"}[name] },
		func(string) ([]byte, error) { return nil, missing },
	)
	c.Assert(err, qt.ErrorIs, missing)
	c.Assert(err, qt.ErrorMatches, `read PTAH_GIT_SSH_KEY_FILE: .*`)
	c.Assert(credentials, qt.DeepEquals, gitsource.Credentials{})
}

func TestFetchCancelsSSHHandshake(t *testing.T) {
	c := qt.New(t)
	server := gitsourcetest.ServeSSH(c, c.TempDir())
	key, err := os.ReadFile(server.KeyFile)
	c.Assert(err, qt.IsNil)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	defer listener.Close()
	ref, err := gitsource.ParseReference("git+ssh://git@" + listener.Addr().String() + "/app.git")
	c.Assert(err, qt.IsNil)
	tr, auth, err := gitsource.Dial(ref, gitsource.Credentials{SSHKey: key}, gitsource.Trust{KnownHostsFile: server.KnownHostsFile})
	c.Assert(err, qt.IsNil)
	ctx, cancel := context.WithCancel(c.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, fetchErr := gitsource.Fetch(ctx, gitsource.Options{Reference: ref, Transport: tr, Auth: auth, Ref: gitsource.Ref{Branch: "main"}, Path: "schema.sql", Kind: gitsource.File})
		done <- fetchErr
	}()
	c.Assert(listener.(*net.TCPListener).SetDeadline(time.Now().Add(5*time.Second)), qt.IsNil)
	conn, err := listener.Accept()
	c.Assert(err, qt.IsNil)
	defer conn.Close()
	stop := time.AfterFunc(5*time.Second, func() { _ = conn.Close() })
	defer stop.Stop()
	c.Assert(conn.SetReadDeadline(time.Now().Add(5*time.Second)), qt.IsNil)
	var greeting [4]byte
	_, err = conn.Read(greeting[:])
	c.Assert(err, qt.IsNil)

	cancel()

	c.Assert(<-done, qt.ErrorIs, context.Canceled)
}

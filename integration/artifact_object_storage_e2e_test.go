//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/exeext"
)

// objectStorageBinaries are the shipped programs, built once per test.
type objectStorageBinaries struct {
	ptah   string
	compat string
}

func buildObjectStorageBinaries(c *qt.C, ctx context.Context, repoRoot string) objectStorageBinaries {
	c.Helper()
	bin := c.TempDir()
	binaries := objectStorageBinaries{
		ptah:   filepath.Join(bin, "ptah"+exeext.Suffix),
		compat: filepath.Join(bin, "ptah-compat"+exeext.Suffix),
	}
	buildPtah(c, ctx, repoRoot, binaries.ptah)
	buildPtahCompat(c, ctx, repoRoot, binaries.compat)
	return binaries
}

// runInDir runs binary in dir with the process environment plus extra, and
// returns its combined output.
func runInDir(ctx context.Context, dir, binary string, extra []string, args ...string) (string, error) {
	// #nosec G204 -- the binary is built by the test and the arguments are its own.
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), extra...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// runInDirStreams is [runInDir] keeping standard output and standard error
// apart, for a command whose output is a document and whose warnings are not.
func runInDirStreams(ctx context.Context, dir, binary string, extra []string, args ...string) (stdout, stderr string, err error) {
	// #nosec G204 -- the binary is built by the test and the arguments are its own.
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), extra...)
	var out, diagnostics strings.Builder
	cmd.Stdout, cmd.Stderr = &out, &diagnostics
	err = cmd.Run()
	return out.String(), diagnostics.String(), err
}

// tcpProxy forwards connections to an upstream address until Close, after
// which its address refuses connections the way a stopped server's does.
type tcpProxy struct {
	listener net.Listener
	upstream string
	mu       sync.Mutex
	conns    []net.Conn
	closed   bool
	wg       sync.WaitGroup
	accepted atomic.Int64
}

func startTCPProxy(c *qt.C, upstream string) *tcpProxy {
	c.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	c.Assert(err, qt.IsNil)
	proxy := &tcpProxy{listener: listener, upstream: upstream}
	proxy.wg.Go(proxy.accept)
	c.Cleanup(proxy.Close)
	return proxy
}

func (p *tcpProxy) accept() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.accepted.Add(1)
		p.wg.Go(func() { p.forward(client) })
	}
}

func (p *tcpProxy) forward(client net.Conn) {
	server, err := net.DialTimeout("tcp", p.upstream, 10*time.Second)
	if err != nil {
		_ = client.Close()
		return
	}
	p.track(client, server)
	done := make(chan struct{}, 2)
	pipe := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src)
		done <- struct{}{}
	}
	go pipe(server, client)
	go pipe(client, server)
	<-done
	_ = client.Close()
	_ = server.Close()
	<-done
}

// track records conns for Close, and closes them at once when Close has
// already run, so a connection accepted during Close does not outlive it.
func (p *tcpProxy) track(conns ...net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		for _, conn := range conns {
			_ = conn.Close()
		}
		return
	}
	p.conns = append(p.conns, conns...)
}

// Close stops accepting, cuts every open connection and waits for the
// forwarding goroutines. Closing twice is a no-op.
func (p *tcpProxy) Close() {
	err := p.listener.Close()
	p.mu.Lock()
	p.closed = true
	for _, conn := range p.conns {
		_ = conn.Close()
	}
	p.conns = nil
	p.mu.Unlock()
	if errors.Is(err, net.ErrClosed) {
		return
	}
	p.wg.Wait()
}

func (p *tcpProxy) URL() string { return "http://" + p.listener.Addr().String() }

// Accepted is the number of connections the proxy has accepted.
func (p *tcpProxy) Accepted() int64 { return p.accepted.Load() }

// endpointHost is the host:port an http:// endpoint names.
func endpointHost(c *qt.C, endpoint string) string {
	parsed, err := url.Parse(endpoint)
	c.Assert(err, qt.IsNil)
	return parsed.Host
}

func writeAtlasProject(c *qt.C, dir, body string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(body), 0o600), qt.IsNil)
}

// repoProject is an atlas.hcl whose env "prod" reads atlas://app?tag=<tag>
// from the repo block's storage into a SQLite file.
func repoProject(database, tag, repoURL string, backups ...string) string {
	quoted := make([]string, 0, len(backups))
	for _, backup := range backups {
		quoted = append(quoted, `"`+backup+`"`)
	}
	return `env "prod" {
  url = "sqlite://` + filepath.ToSlash(database) + `"
  migration {
    dir = "atlas://app?tag=` + tag + `"
    repo {
      name   = "app"
      url    = "` + repoURL + `"
      backup = [` + strings.Join(quoted, ", ") + `]
    }
  }
}
`
}

// TestObjectStorageNativePushPullE2E publishes a migration directory with
// the shipped ptah binary to each provider's emulator and reads it back,
// so the reference grammar, the flags and each credential chain are the
// ones a user runs.
func TestObjectStorageNativePushPullE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	s3Endpoint := requiredTestService(t, s3EndpointEnv)
	gcsHost := requiredTestService(t, gcsEmulatorEnv)
	azureConnection := requiredTestService(t, azureConnectionEnv)
	binaries := buildObjectStorageBinaries(c, ctx, e2eRepoRoot(t))

	// Each root also sets the variables its provider's credential chain
	// reads, which the binaries inherit.
	tests := []struct {
		name      string
		reference string
		kind      string
	}{
		{name: "S3", reference: s3TestRoot(c, s3Endpoint) + "/app:prod" + s3Query(s3Endpoint), kind: "s3"},
		{name: "Google Cloud Storage", reference: gcsTestRoot(c, gcsHost) + "/app:prod", kind: "gs"},
		{name: "Azure Blob Storage", reference: azureTestRoot(c, azureConnection) + "/app:prod", kind: "azureblob"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reference := test.reference
			work := c.TempDir()
			migrations := writeNativeMigrationDirectory(c, "CREATE TABLE users (id INTEGER PRIMARY KEY);")

			pushed, err := runInDir(ctx, work, binaries.ptah, nil,
				"migrations", "push", reference,
				"--migrations-dir", migrations, "--dir-format", "ptah",
				"--version", "20260101000000", "--format", "reference")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", pushed))
			c.Assert(pushed, qt.Matches, `(?s).*app@sha256:[0-9a-f]{64}.*\n`)

			out := filepath.Join(work, "pulled")
			pulled, diagnostics, err := runInDirStreams(ctx, work, binaries.ptah, nil,
				"migrations", "pull", reference, "--out", out, "--json")
			c.Assert(err, qt.IsNil, qt.Commentf("%s%s", pulled, diagnostics))
			var receipt struct {
				Source string `json:"source"`
			}
			c.Assert(json.Unmarshal([]byte(pulled), &receipt), qt.IsNil, qt.Commentf("%s", pulled))
			c.Assert(receipt.Source, qt.Equals, test.kind)
			body, err := os.ReadFile(filepath.Join(out, "1775000000_step.up.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(body), qt.Equals, "CREATE TABLE users (id INTEGER PRIMARY KEY);\n")

			// A version is written once: the same version over other content
			// is refused by the store's conditional write.
			other := writeNativeMigrationDirectory(c, "CREATE TABLE accounts (id INTEGER PRIMARY KEY);")
			again, err := runInDir(ctx, work, binaries.ptah, nil,
				"migrations", "push", reference,
				"--migrations-dir", other, "--dir-format", "ptah", "--version", "20260101000000")
			c.Assert(err, qt.IsNotNil)
			c.Assert(again, qt.Contains, "OCI write-once tag already exists")
		})
	}
}

// TestObjectStorageAtlasRepoE2E applies an atlas:// migration directory
// through ptah-compat from the storage an atlas.hcl repo block names, and
// reads from the backup when the primary stops answering mid-test.
func TestObjectStorageAtlasRepoE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	endpoint := requiredTestService(t, s3EndpointEnv)
	binaries := buildObjectStorageBinaries(c, ctx, e2eRepoRoot(t))
	c.Setenv("PTAH_ATLAS_REGISTRY", "")

	proxy := startTCPProxy(c, endpointHost(c, endpoint))
	primary := s3TestRoot(c, endpoint) + s3Query(proxy.URL())
	backup := s3TestRoot(c, endpoint) + s3Query(endpoint)
	backupOnly := strings.Replace(backup, "/registry?", "/registry/app:backup-only?", 1)
	work := c.TempDir()

	migrations := writeCompatMigrationDirectory(c, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	pushed, err := runInDir(ctx, work, binaries.ptah, nil,
		"migrations", "push", strings.Replace(primary, "/registry?", "/registry/app:prod?", 1),
		"--migrations-dir", migrations, "--dir-format", "ptah",
		"--backup", strings.Replace(backup, "/registry?", "/registry/app?", 1))
	c.Assert(err, qt.IsNil, qt.Commentf("%s", pushed))
	onlyBackup, err := runInDir(ctx, work, binaries.ptah, nil,
		"migrations", "push", backupOnly, "--migrations-dir", migrations, "--dir-format", "ptah")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", onlyBackup))

	t.Run("applies from the repo url", func(t *testing.T) {
		c := qt.New(t)
		database := filepath.Join(c.TempDir(), "primary.db")
		writeAtlasProject(c, work, repoProject(database, "prod", primary, backup))
		out, err := runInDir(ctx, work, binaries.compat, nil, "migrate", "apply", "--env", "prod")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(revisionTableVersions(c, database), qt.DeepEquals, []string{"1775000000"})
	})

	t.Run("a tag the primary does not hold is not read from a backup", func(t *testing.T) {
		c := qt.New(t)
		database := filepath.Join(c.TempDir(), "absent.db")
		writeAtlasProject(c, work, repoProject(database, "backup-only", primary, backup))
		out, err := runInDir(ctx, work, binaries.compat, nil, "migrate", "apply", "--env", "prod")
		c.Assert(err, qt.IsNotNil)
		c.Assert(out, qt.Contains, `tag "backup-only": not found`)
	})

	t.Run("PTAH_ATLAS_REGISTRY beside a repo url is refused", func(t *testing.T) {
		c := qt.New(t)
		database := filepath.Join(c.TempDir(), "ambiguous.db")
		writeAtlasProject(c, work, repoProject(database, "prod", primary, backup))
		out, err := runInDir(ctx, work, binaries.compat, []string{"PTAH_ATLAS_REGISTRY=registry.example/acme"},
			"migrate", "apply", "--env", "prod")
		c.Assert(err, qt.IsNotNil)
		c.Assert(out, qt.Contains, "atlas:// references resolve against one storage, and two are named")
	})

	t.Run("an unsupported scheme is refused", func(t *testing.T) {
		c := qt.New(t)
		database := filepath.Join(c.TempDir(), "unsupported.db")
		writeAtlasProject(c, work, repoProject(database, "prod", "ecr://123456789012.dkr.ecr.us-east-1.amazonaws.com/registry"))
		out, err := runInDir(ctx, work, binaries.compat, nil, "migrate", "apply", "--env", "prod")
		c.Assert(err, qt.IsNotNil)
		c.Assert(out, qt.Contains, `uses the scheme "ecr", which Ptah does not support`)
	})

	// A certificate nothing trusts is an answer about the configuration. The
	// backup holds the artifact and sits behind a proxy that counts its
	// connections, so a pull that fell back would succeed and be counted.
	t.Run("a primary whose certificate does not verify is not replaced by a backup", func(t *testing.T) {
		c := qt.New(t)
		untrusted := httptest.NewTLSServer(http.NotFoundHandler())
		c.Cleanup(untrusted.Close)
		backupProxy := startTCPProxy(c, endpointHost(c, endpoint))
		refusing := strings.Replace(primary, s3Query(proxy.URL()), s3Query(untrusted.URL), 1)
		counted := strings.Replace(backup, s3Query(endpoint), s3Query(backupProxy.URL()), 1)
		database := filepath.Join(c.TempDir(), "refused.db")
		writeAtlasProject(c, work, repoProject(database, "prod", refusing, counted))

		out, err := runInDir(ctx, work, binaries.compat, nil, "migrate", "apply", "--env", "prod")
		c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "certificate")
		c.Assert(out, qt.Not(qt.Contains), "was read from the backup")
		c.Assert(backupProxy.Accepted(), qt.Equals, int64(0))
	})

	t.Run("reads from the backup when the primary stops answering", func(t *testing.T) {
		c := qt.New(t)
		proxy.Close()
		database := filepath.Join(c.TempDir(), "fallback.db")
		writeAtlasProject(c, work, repoProject(database, "prod", primary, backup))
		out, err := runInDir(ctx, work, binaries.compat, nil, "migrate", "apply", "--env", "prod")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		c.Assert(revisionTableVersions(c, database), qt.DeepEquals, []string{"1775000000"})
		// The compatibility surface prints no receipt, so the warning is how
		// the operator learns the backup served.
		c.Assert(out, qt.Matches, `(?s).*warning: .*registry/app:prod.* was read from the backup .*registry/app:prod.*`+
			`, because the primary did not serve it: .*connection refused.*`)
	})

	t.Run("fails when the primary stops answering and no backup is declared", func(t *testing.T) {
		c := qt.New(t)
		database := filepath.Join(c.TempDir(), "nobackup.db")
		writeAtlasProject(c, work, repoProject(database, "prod", primary))
		out, err := runInDir(ctx, work, binaries.compat, nil, "migrate", "apply", "--env", "prod")
		c.Assert(err, qt.IsNotNil)
		c.Assert(out, qt.Contains, "connection refused")
	})
}

// TestOCIRepoURLE2E maps an oci:// repo url onto the registry push and pull:
// the atlas:// reference resolves beneath it with no PTAH_ATLAS_REGISTRY.
func TestOCIRepoURLE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	registry := requiredOCIRegistry(t)
	binaries := buildObjectStorageBinaries(c, ctx, e2eRepoRoot(t))
	namespace := "oci://" + registry + "/" + uniqueBucketName(c)
	work := c.TempDir()

	migrations := writeCompatMigrationDirectory(c, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	pushed, err := runInDir(ctx, work, binaries.ptah, nil,
		"migrations", "push", namespace+"/app:prod",
		"--migrations-dir", migrations, "--dir-format", "ptah", "--plain-http")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", pushed))

	database := filepath.Join(c.TempDir(), "oci.db")
	writeAtlasProject(c, work, repoProject(database, "prod", namespace))
	out, err := runInDir(ctx, work, binaries.compat, []string{"PTAH_ATLAS_REGISTRY=", "PTAH_ATLAS_REGISTRY_PLAIN_HTTP=1"},
		"migrate", "apply", "--env", "prod")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(revisionTableVersions(c, database), qt.DeepEquals, []string{"1775000000"})
}

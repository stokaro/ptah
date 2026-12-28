package gitsource

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/go-git/go-git/v5/plumbing/format/pktline"
	"github.com/go-git/go-git/v5/plumbing/protocol/packp"
	"github.com/go-git/go-git/v5/plumbing/transport"
	gitssh "github.com/go-git/go-git/v5/plumbing/transport/ssh"
	"golang.org/x/crypto/ssh"
	"golang.org/x/net/proxy"
)

// go-git opens the SSH connection in NewUploadPackSession, before the
// caller can pass a context. Own the socket through the handshake and
// both upload-pack exchanges so an interrupt can close a blocked read.
type sshTransport struct {
	transport.Transport
	address string
}

func sshAddress(ref Reference) string {
	host, port := ref.URL.Hostname(), ref.URL.Port()
	if config := gitssh.DefaultSSHConfig; config != nil {
		if alias := config.Get(host, "Hostname"); alias != "" {
			if p := config.Get(host, "Port"); p != "" {
				port = p
			}
			host = alias
		}
	}
	if port == "" {
		port = "22"
	}
	return net.JoinHostPort(host, port)
}

type uploadSession interface {
	io.Closer
	AdvertisedReferencesContext(context.Context) (*packp.AdvRefs, error)
	UploadPack(context.Context, *packp.UploadPackRequest) (*packp.UploadPackResponse, error)
}

func (f *fetcher) openSession(ctx context.Context) (uploadSession, error) {
	t, ok := f.options.Transport.(*sshTransport)
	if !ok {
		return f.options.Transport.NewUploadPackSession(f.endpoint, f.options.Auth)
	}
	auth, ok := f.options.Auth.(gitssh.AuthMethod)
	if !ok {
		return nil, fmt.Errorf("SSH needs a Git SSH auth method")
	}
	config, err := auth.ClientConfig()
	if err != nil {
		return nil, err
	}
	limit := 30 * time.Second
	dialCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	conn, err := proxy.Dial(dialCtx, "tcp", t.address)
	if err != nil {
		return nil, err
	}
	// Keep cancellation active during packet reads too. The handshake
	// deadline is separate so it does not limit the pack transfer.
	s := &sshUpload{conn: conn, stop: context.AfterFunc(ctx, func() { _ = conn.Close() })}
	deadline, _ := dialCtx.Deadline()
	if err = conn.SetDeadline(deadline); err == nil {
		err = s.start(t.address, config, f.endpoint.Path)
	}
	if err == nil {
		err = conn.SetDeadline(time.Time{})
	}
	if err != nil {
		_ = s.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("start SSH upload-pack (limit %s): %w", limit, err)
	}
	return s, nil
}

type sshUpload struct {
	conn net.Conn
	stop func() bool
	in   io.WriteCloser
	out  io.Reader
}

func (s *sshUpload) Close() error {
	s.stop()
	return s.conn.Close()
}

func (s *sshUpload) start(address string, config *ssh.ClientConfig, path string) error {
	conn, channels, requests, err := ssh.NewClientConn(s.conn, address, config)
	if err != nil {
		return err
	}
	client := ssh.NewClient(conn, channels, requests)
	session, err := client.NewSession()
	if err != nil {
		return err
	}
	s.in, err = session.StdinPipe()
	if err != nil {
		return err
	}
	s.out, err = session.StdoutPipe()
	if err != nil {
		return err
	}
	// A repository path is one single-quoted shell argument. An embedded
	// apostrophe closes the quote, writes a literal and opens it again.
	quoted := strings.ReplaceAll(path, "'", `'\''`)
	return session.Start(transport.UploadPackServiceName + " '" + quoted + "'")
}

func (s *sshUpload) AdvertisedReferencesContext(ctx context.Context) (*packp.AdvRefs, error) {
	refs := packp.NewAdvRefs()
	if err := refs.Decode(s.out); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if refs.IsEmpty() {
		return nil, transport.ErrEmptyRemoteRepository
	}
	transport.FilterUnsupportedCapabilities(refs.Capabilities)
	return refs, nil
}

// Fetch requests one shallow pack with no common objects. go-git encodes
// the wants and depth and decodes the shallow update, acknowledgments and pack.
func (s *sshUpload) UploadPack(ctx context.Context, req *packp.UploadPackRequest) (*packp.UploadPackResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := req.Validate(); err != nil {
		return nil, err
	}
	if err := req.UploadRequest.Encode(s.in); err != nil {
		return nil, err
	}
	if err := req.UploadHaves.Encode(s.in, true); err != nil {
		return nil, err
	}
	if err := pktline.NewEncoder(s.in).Encodef("done\n"); err != nil {
		return nil, err
	}
	if err := s.in.Close(); err != nil {
		return nil, err
	}
	res := packp.NewUploadPackResponse(req)
	if err := res.Decode(io.NopCloser(s.out)); err != nil {
		return nil, err
	}
	return res, nil
}

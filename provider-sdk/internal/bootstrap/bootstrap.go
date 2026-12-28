// Package bootstrap holds the experimental provider bootstrap: the go-plugin
// handshake, the binding of the provider service, and the host side of a
// launch, which starts an executable pinned by its checksum with an explicit
// environment and dispenses the raw gRPC client of its provider service.
//
// The runtime's Start and Serve use it, and so does the conformance suite, so
// the suite reaches a provider executable through the same launch a host
// makes. It negotiates nothing: what a caller sends in Describe and how it
// validates the replies belong to the caller.
package bootstrap

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/go-plugin"
	"google.golang.org/grpc"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

const (
	// ServiceName is the go-plugin name of the provider service.
	ServiceName = "ptah-provider"
	// ParentEnvironment names the variable that carries the host's process
	// ID, which the provider watches so that it exits when its host dies.
	ParentEnvironment = "PTAH_PROVIDER_PARENT_PID"
)

// Handshake is the go-plugin handshake of the experimental bootstrap. The
// cookie identifies the launch protocol; it authenticates nothing.
var Handshake = plugin.HandshakeConfig{
	ProtocolVersion:  1,
	MagicCookieKey:   "PTAH_PROVIDER_BOOTSTRAP",
	MagicCookieValue: "ptah-provider-experimental-1",
}

var (
	// ErrBootstrap reports a process that did not start or a transport that
	// was not established.
	ErrBootstrap = errors.New("provider bootstrap failed")
	// ErrService reports a process that started without the provider
	// service.
	ErrService = errors.New("provider service was not available")
	// ErrServiceType reports a provider service that is not the generated
	// client of the protocol.
	ErrServiceType = errors.New("invalid provider service")
)

// Binding is the go-plugin binding of the provider service. A provider's
// binding names the service it registers; a host's binding has none and only
// dials.
type Binding struct {
	plugin.NetRPCUnsupportedPlugin
	Service protocol.ProviderServer
}

// GRPCServer registers the provider service.
func (b *Binding) GRPCServer(_ *plugin.GRPCBroker, server *grpc.Server) error {
	protocol.RegisterProviderServer(server, b.Service)
	return nil
}

// GRPCClient returns the generated client of the provider service.
func (*Binding) GRPCClient(_ context.Context, _ *plugin.GRPCBroker, conn *grpc.ClientConn) (any, error) {
	return protocol.NewProviderClient(conn), nil
}

// ErrEnvironment reports an environment entry that is malformed, repeated
// or reserved for the bootstrap.
var ErrEnvironment = errors.New("invalid or reserved provider environment entry")

// ValidateEnvironment refuses an entry that is not NAME=value, that contains
// NUL or a line break, that repeats a name in any letter case, or whose name
// the bootstrap reserves: PLUGIN_ and PTAH_PROVIDER_ in front.
func ValidateEnvironment(entries []string) error {
	names := make(map[string]bool, len(entries))
	for _, entry := range entries {
		name, _, ok := strings.Cut(entry, "=")
		name = strings.ToUpper(name)
		if !ok || name == "" || strings.ContainsAny(entry, "\x00\r\n") || strings.HasPrefix(name, "PLUGIN_") || strings.HasPrefix(name, "PTAH_PROVIDER_") || names[name] {
			return ErrEnvironment
		}
		names[name] = true
	}
	return nil
}

// Options select the executable a host launches. The caller has validated
// them: the path is absolute, the checksum is a SHA-256 digest or nil for an
// explicitly unpinned launch, the arguments hold no NUL, the directory is
// absolute or empty, and the environment holds no reserved name.
type Options struct {
	Executable string
	// Args follow the executable's path in its argv, in order. No shell reads
	// them.
	Args        []string
	Checksum    []byte
	Environment []string
	// Directory is the working directory the provider starts in. Empty is the
	// host's working directory.
	Directory string
	// Timeout bounds the bootstrap; it must be positive.
	Timeout time.Duration
	// DialOptions are the gRPC options the host dials the provider with.
	DialOptions []grpc.DialOption
}

// Process is one launched provider executable. Kill ends it; repeated kills
// are harmless.
type Process struct {
	client     *plugin.Client
	provider   protocol.ProviderClient
	stopCancel func() bool
	cancel     context.CancelFunc
	killOnce   sync.Once
}

// Start launches the executable and dispenses its provider service. ctx
// bounds the launch: until Keep is called, the process ends when ctx ends.
// The provider's standard output and standard error are discarded, because
// they may contain credentials.
//
// Without a directory the provider starts in the host's working directory,
// which the contract promises a provider that receives no address base
// directory: a relative file address, such as duckdb://./app.db, then
// resolves for the provider as it does for the host.
func Start(ctx context.Context, options Options) (*Process, error) {
	directory := options.Directory
	if directory == "" {
		host, err := os.Getwd()
		if err != nil {
			return nil, ErrBootstrap
		}
		directory = host
	}
	life, cancelLife := context.WithCancel(context.Background())
	stopCancel := context.AfterFunc(ctx, cancelLife)
	command := exec.CommandContext(life, options.Executable, options.Args...) // #nosec G204 -- the caller explicitly authorizes this absolute executable path and its arguments
	command.Dir = directory
	command.Env = append(slices.Clone(options.Environment), ParentEnvironment+"="+strconv.Itoa(os.Getpid()))
	launched := &Process{stopCancel: stopCancel, cancel: cancelLife}
	var pin *plugin.SecureConfig
	if options.Checksum != nil {
		pin = &plugin.SecureConfig{Checksum: options.Checksum, Hash: sha256.New()}
	}
	launched.client = plugin.NewClient(&plugin.ClientConfig{
		HandshakeConfig: Handshake,
		Plugins:         map[string]plugin.Plugin{ServiceName: &Binding{}},
		Cmd:             command, AllowedProtocols: []plugin.Protocol{plugin.ProtocolGRPC},
		SecureConfig: pin,
		AutoMTLS:     true, SkipHostEnv: true, StartTimeout: options.Timeout,
		Logger: hclog.NewNullLogger(), SyncStdout: io.Discard, SyncStderr: io.Discard,
		GRPCDialOptions: options.DialOptions,
	})
	connection, err := launched.client.Client()
	if err != nil {
		launched.Kill()
		return nil, ErrBootstrap
	}
	dispensed, err := connection.Dispense(ServiceName)
	if err != nil {
		launched.Kill()
		return nil, ErrService
	}
	service, ok := dispensed.(protocol.ProviderClient)
	if !ok {
		launched.Kill()
		return nil, ErrServiceType
	}
	launched.provider = service
	return launched, nil
}

// Provider returns the raw gRPC client of the provider service. It validates
// nothing.
func (p *Process) Provider() protocol.ProviderClient { return p.provider }

// Keep ends the bound of the context Start was given: from now on the process
// ends only with Kill. It reports false when that context had already ended
// the process.
func (p *Process) Keep() bool { return p.stopCancel() }

// Exited reports whether the process has exited.
func (p *Process) Exited() bool { return p.client.Exited() }

// Kill ends the process. Ending it never proves that a database operation
// rolled back.
func (p *Process) Kill() {
	p.killOnce.Do(func() {
		stopProcess(p.client.Kill, p.cancel)
	})
}

// The transport waits for a shutdown reply. Canceling the command context
// ends the process and unblocks that wait even if the provider stops serving.
func stopProcess(shutdown func(), cancel context.CancelFunc) {
	const grace = 2 * time.Second
	timer := time.AfterFunc(grace, cancel)
	defer timer.Stop()
	defer cancel()
	shutdown()
}

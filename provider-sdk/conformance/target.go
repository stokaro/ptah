package conformance

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"ptah.run/provider-sdk/internal/bootstrap"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/runtime"
)

// startupTimeout bounds the bootstrap of an executable. A provider built
// with the race detector starts slower than a host's default allows.
const startupTimeout = 30 * time.Second

// Target is the provider under test. Each check that needs a fresh
// negotiation connects again: an executable starts again, an in-process
// server serves a new negotiation.
type Target struct {
	kind    string
	connect func(ctx context.Context) (*link, error)
}

// link is one connection to the provider: a process for an executable, a
// server for the others.
type link struct {
	client protocol.ProviderClient
	close  func()
	// exited reports whether the process ended. It is nil for a target
	// that has no process.
	exited func() bool
	// endedIn is the call during which the process was seen to end. One
	// goroutine at a time calls a link.
	endedIn string
}

// Executable is the provider executable at path, which must be absolute,
// started the way a host starts it: by the bootstrap, with the checksum
// pinned and nothing in its environment but environment, entries of the
// form NAME=value. sha256 is the executable's lowercase hexadecimal SHA-256
// digest. It is [ExecutableWith] with no arguments and the test's working
// directory.
func Executable(path, sha256 string, environment ...string) Target {
	return ExecutableWith(path, sha256, Launch{Environment: environment})
}

// Launch is how [ExecutableWith] starts a provider executable, as a host's
// manifest entry describes it. The zero value starts it with no arguments,
// no environment and in the test's working directory.
type Launch struct {
	// Args follow the executable's path in its argv, in order. An argument
	// holding NUL is refused.
	Args []string
	// WorkingDirectory is the absolute directory the provider starts in.
	// Empty is the test's working directory. The suite sends no address base
	// directory, so a relative file address in a live run resolves against
	// this directory; give the live address as an absolute one. A host
	// refuses a working directory to a provider that does not list
	// provider.AddressBaseFeature; the suite does not.
	WorkingDirectory string
	// Environment holds entries of the form NAME=value, and nothing else is
	// in the provider's environment.
	Environment []string
}

// ExecutableWith is the provider executable at path, which must be absolute,
// started by the bootstrap with the checksum pinned, as launch describes.
// sha256 is the executable's lowercase hexadecimal SHA-256 digest.
func ExecutableWith(path, sha256 string, launch Launch) Target {
	return Target{kind: "executable", connect: func(ctx context.Context) (*link, error) {
		checksum, err := hex.DecodeString(sha256)
		if err != nil || len(checksum) != 32 {
			return nil, fmt.Errorf("the executable's checksum is not a SHA-256 digest")
		}
		if !filepath.IsAbs(path) {
			return nil, fmt.Errorf("the executable's path is not absolute")
		}
		if slices.ContainsFunc(launch.Args, func(argument string) bool { return strings.ContainsRune(argument, 0) }) {
			return nil, fmt.Errorf("a launch argument holds NUL")
		}
		if directory := launch.WorkingDirectory; directory != "" && (!filepath.IsAbs(directory) || strings.ContainsRune(directory, 0)) {
			return nil, fmt.Errorf("the working directory is not an absolute path")
		}
		if err := bootstrap.ValidateEnvironment(launch.Environment); err != nil {
			return nil, err
		}
		started, err := bootstrap.Start(ctx, bootstrap.Options{
			Executable: path, Args: launch.Args, Checksum: checksum, Environment: launch.Environment, Directory: launch.WorkingDirectory, Timeout: startupTimeout,
			DialOptions: []grpc.DialOption{grpc.WithDisableRetry(),
				grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(runtime.LargeMessageBytes), grpc.MaxCallSendMsgSize(runtime.LargeMessageBytes))},
		})
		if err != nil {
			return nil, fmt.Errorf("the executable did not start through the bootstrap: %w", err)
		}
		if !started.Keep() {
			started.Kill()
			return nil, ctx.Err()
		}
		return &link{client: started.Provider(), close: started.Kill, exited: started.Exited}, nil
	}}
}

// InProcess is server served in the test process by runtime.ServeInMemory,
// through the checks Serve applies. The suite reaches the provider's
// services as a host reaches them, without building the executable; the
// bootstrap itself is outside what it checks.
func InProcess(server runtime.Server) Target {
	return Target{kind: "in-process", connect: func(context.Context) (*link, error) {
		client, stop, err := runtime.ServeInMemory(server)
		if err != nil {
			return nil, err
		}
		return &link{client: client, close: stop}, nil
	}}
}

// Wire serves a provider that implements the wire service itself, such as
// a test double of one written in another language, with no SDK server in
// front of it: what the server sends is what the suite receives. newServer
// returns the server of one connection; the suite calls it for each
// connection it makes, as each start of an executable is a new process with
// a negotiation of its own, and may call it from several goroutines at once.
func Wire(newServer func() protocol.ProviderServer) Target {
	return Target{kind: "wire", connect: func(context.Context) (*link, error) {
		served := grpc.NewServer(grpc.MaxRecvMsgSize(runtime.LargeMessageBytes), grpc.MaxSendMsgSize(runtime.LargeMessageBytes))
		protocol.RegisterProviderServer(served, newServer())
		listener := bufconn.Listen(1 << 20)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = served.Serve(listener)
		}()
		connection, err := grpc.NewClient("passthrough:///ptah-conformance-wire",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
			grpc.WithDisableRetry(),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(runtime.LargeMessageBytes), grpc.MaxCallSendMsgSize(runtime.LargeMessageBytes)))
		if err != nil {
			served.Stop()
			<-done
			return nil, err
		}
		stop := sync.OnceFunc(func() {
			_ = connection.Close()
			served.Stop()
			<-done
		})
		return &link{client: protocol.NewProviderClient(connection), close: stop}, nil
	}}
}

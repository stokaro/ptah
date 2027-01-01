package runtime

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"ptah.run/provider-sdk/internal/bootstrap"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// ErrStartup identifies failure to start the process or establish transport.
// Protocol negotiation failures instead wrap provider.ErrProtocol.
var ErrStartup = errors.New("provider startup failed")

// Options selects an explicitly trusted executable. A checksum detects changes
// to those trusted bytes; it does not establish publisher authenticity. Relative
// executable paths and inherited host environments are refused by construction.
type Options struct {
	Executable       string
	SHA256           string
	ProviderID       string
	RequiredFeatures []string
	// AllowUnpinned permits an empty SHA256 for an explicitly trusted
	// executable path. A nonempty SHA256 must still be a valid digest and
	// match the executable before launch.
	AllowUnpinned bool
	// Environment is an explicit allowlist of name=value entries. It must not
	// include credentials; connection credentials belong to Open requests.
	Environment []string
	// Args are passed to the executable in order after its path, with no
	// shell, so nothing in them is expanded. The exception is a batch file on
	// Windows: a .bat or .cmd executable runs under cmd.exe, which parses its
	// arguments by its own rules. Other users of the machine can read the
	// arguments in its process list, so they must not carry credentials. An
	// argument holding NUL is refused. A checksum pins the executable's bytes
	// alone, never a file an argument names.
	Args []string
	// WorkingDirectory is the absolute directory the provider starts in.
	// Empty starts it in AddressBaseDirectory, or without one in the host's
	// working directory. The host must list provider.AddressBaseFeature in
	// HostFeatures to set it, and Start refuses a provider that does not list
	// the feature after Describe, before any address reaches it: such a
	// provider would resolve a relative file address against its own
	// directory and open another file.
	WorkingDirectory string
	// AddressBaseDirectory is the absolute directory the host resolves its own
	// relative paths against, as provider.CheckAddressBaseDirectory accepts
	// it. Empty is the host's working directory when Start is called. When
	// both sides list provider.AddressBaseFeature, the client sends it in every
	// OpenRequest, DatabaseContextRequest and ProvisionDevRequest, so resolving
	// an address during planning and opening it later select one database.
	// Without a WorkingDirectory the provider also starts in it, so a provider
	// that does not list the feature resolves a relative address against it
	// too.
	AddressBaseDirectory string
	// HostFeatures are the two-way features the host acts on, from
	// provider.TwoWayFeatures. The provider uses an addition to an existing
	// message only when its feature is listed here and in its description.
	// Empty requests the base messages of this contract major.
	HostFeatures []string
	// StartupTimeout defaults to ten seconds. Negative values are invalid.
	StartupTimeout time.Duration
}

// Client owns one subprocess and its negotiated services. Calls can be
// concurrent. Close ends the subprocess and invalidates every session handle.
// A client is never reconnected or retried automatically.
type Client struct {
	process     *bootstrap.Process
	rpc         protocol.ProviderClient
	description *protocol.Description
	// addressBase is Options.AddressBaseDirectory, or the host's working
	// directory when Start ran; see withAddressBase. It is empty when the
	// host's directory could not be sent, and the provider then runs in it.
	addressBase string
	closeOnce   sync.Once
}

// Start validates the executable and checksum, authenticates the local
// transport, and negotiates the contract before any database call. ctx bounds
// startup only; the returned client must be closed explicitly.
func Start(ctx context.Context, options Options) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	checksum, err := validateOptions(options)
	if err != nil {
		return nil, err
	}
	base, err := addressBase(options)
	if err != nil {
		return nil, err
	}
	for _, directory := range []string{options.WorkingDirectory, options.AddressBaseDirectory} {
		if directory == "" {
			continue
		}
		if info, err := os.Stat(directory); err != nil || !info.IsDir() {
			return nil, fmt.Errorf("%w: the provider's working directory and the address base directory must be existing directories", ErrStartup)
		}
	}
	timeout := options.StartupTimeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	startup, cancelStartup := context.WithTimeout(ctx, timeout)
	defer cancelStartup()
	exchange := &negotiatedTransport{}
	process, err := bootstrap.Start(startup, bootstrap.Options{
		Executable: options.Executable, Args: options.Args, Checksum: checksum, Environment: options.Environment,
		Directory: cmp.Or(options.WorkingDirectory, options.AddressBaseDirectory), Timeout: timeout, DialOptions: dialOptions(exchange),
	})
	switch {
	case errors.Is(err, bootstrap.ErrService), errors.Is(err, bootstrap.ErrServiceType):
		return nil, fmt.Errorf("%w: %w", provider.ErrProtocol, err)
	case err != nil:
		return nil, startupError(startup)
	}
	client := &Client{process: process, rpc: process.Provider(), addressBase: base}
	description, err := client.rpc.Describe(startup, &protocol.DescribeRequest{Revision: provider.Revision, RequiredFeatures: options.RequiredFeatures,
		HostContract: provider.Contract(), HostFeatures: options.HostFeatures})
	if err != nil {
		err = client.describeRefusal(startup, options, err)
		client.Close()
		return nil, err
	}
	description, err = negotiate(description, options)
	if err != nil {
		client.Close()
		return nil, err
	}
	if description.GetProviderId() != options.ProviderID {
		client.Close()
		return nil, fmt.Errorf("%w: executable provider identity differs from the trusted manifest", provider.ErrProtocol)
	}
	if options.WorkingDirectory != "" && !slices.Contains(description.GetFeatures(), provider.AddressBaseFeature) {
		client.Close()
		return nil, fmt.Errorf("%w: the provider does not list %s, so it cannot start in a working directory of its own: "+
			"it would resolve a relative file address against that directory instead of the host's", provider.ErrProtocol, provider.AddressBaseFeature)
	}
	client.description = proto.CloneOf(description)
	exchange.negotiated(client.description)
	if !process.Keep() || startup.Err() != nil {
		client.Close()
		return nil, startupError(startup)
	}
	return client, nil
}

// dialOptions are the options a host dials its provider with: no retries,
// replies up to LargeMessageBytes, and requests up to MaxMessageBytes until
// exchange negotiates more.
func dialOptions(exchange *negotiatedTransport) []grpc.DialOption {
	return []grpc.DialOption{grpc.WithDisableRetry(), grpc.WithChainUnaryInterceptor(exchange.intercept),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(LargeMessageBytes), grpc.MaxCallSendMsgSize(MaxMessageBytes))}
}

// negotiate checks a provider's description against this host: the contract
// version first, so an incompatible provider is named by version, then the
// description itself. It returns the description without the two-way
// features the host did not list.
func negotiate(description *protocol.Description, options Options) (*protocol.Description, error) {
	if err := provider.CheckContract(provider.Contract(), provider.MinimumContract(description)); err != nil {
		return nil, err
	}
	negotiated := provider.NegotiatedDescription(description, options.HostFeatures)
	if err := provider.ValidateDescription(negotiated, options.RequiredFeatures); err != nil {
		return nil, err
	}
	return negotiated, nil
}

// startupError is the error of a process that did not complete the bootstrap.
// What the process wrote stays unread, because it may hold a credential, so
// the error says how the operator can read it.
func startupError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fmt.Errorf("%w: verify the executable, checksum, and bootstrap contract; if they are right, run the executable from a shell: "+
		"a provider that refuses its own description prints the reason and exits", ErrStartup)
}

// Description returns a private copy of the negotiated identity and services.
func (c *Client) Description() *protocol.Description {
	return proto.CloneOf(c.description)
}

// Close terminates the subprocess. Callers close their sessions first when
// possible. Repeated closes are harmless; termination never proves rollback.
func (c *Client) Close() {
	c.closeOnce.Do(func() { c.process.Kill() })
}

// Open starts a session after negotiation. It returns no usable handle on an
// error, an empty handle, or an engine mismatch. A request for trusted dev
// SQL that the engine did not negotiate is refused before it is sent.
func (c *Client) Open(ctx context.Context, request *protocol.OpenRequest) (*protocol.Session, error) {
	request = proto.CloneOf(request)
	if request != nil {
		base, err := c.withAddressBase(request.GetAddressBaseDirectory())
		if err != nil {
			return nil, err
		}
		request.AddressBaseDirectory = base
	}
	if err := provider.ValidateOpenRequest(c.description, request); err != nil {
		return nil, err
	}
	expected, err := c.addressContext(ctx, request)
	if err != nil {
		return nil, err
	}
	call, cancel := context.WithTimeout(ctx, CallTimeout)
	defer cancel()
	result, err := c.rpc.Open(call, request)
	if err != nil {
		return nil, remoteError(call, c.description, "open session", err)
	}
	if err := provider.ValidateSessionContext(c.description, request.GetEngine(), expected, result); err != nil {
		if result.GetId() != "" {
			return nil, errors.Join(err, c.CloseSession(context.WithoutCancel(ctx), result.GetId()))
		}
		return nil, err
	}
	return proto.CloneOf(result), nil
}

// CloseSession releases the named session. It never opens a replacement.
func (c *Client) CloseSession(ctx context.Context, id string) error {
	call, cancel := context.WithTimeout(ctx, CallTimeout)
	defer cancel()
	_, err := c.rpc.Close(call, &protocol.CloseRequest{SessionId: id})
	if err != nil {
		return remoteError(call, c.description, "close session", err)
	}
	return nil
}

// Inspect returns only a complete, validated snapshot. A transport failure
// yields an error and no schema, even if the database could be empty. The
// caller's context alone bounds the read, which grows with the database.
func (c *Client) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	request = proto.CloneOf(request)
	if request.GetSessionId() == "" {
		return nil, fmt.Errorf("%w: inspection session is missing", provider.ErrProtocol)
	}
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	result, err := c.rpc.Inspect(call, proto.CloneOf(request))
	if err != nil {
		return nil, remoteError(call, c.description, "inspect", err)
	}
	if err := call.Err(); err != nil {
		return nil, err
	}
	if _, err := provider.InspectionValues(c.description, request, result); err != nil {
		return nil, err
	}
	return result, nil
}

// Render validates the complete batch and exposes no prefix on failure.
func (c *Client) Render(ctx context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	return callOffline(ctx, c.description, provider.CloneSharingModels(request), "render", provider.ValidateRenderRequest, provider.ValidateRenderedBatchReply, c.rpc.Render)
}

// Execute sends a validated batch once. Any lost or invalid reply is an unknown
// outcome. A request canceled before dispatch sends nothing. Request IDs do not
// enable replay, and this method performs no application-level retries.
//
// A request with a statement timeout is bounded by CallTimeout and that
// timeout for each unit, so the provider's stop at the timeout reaches the
// caller as a confirmed outcome rather than a lost reply. A request without
// one is bounded by the caller's context alone: a batch may create hundreds
// of tables, and a unit may build an index over a large table. A caller's
// earlier deadline applies either way. A stop at the timeout returns an
// error matching provider.ErrStatementTimeout.
//
// Under provider.MigrationSplitFeature, a NOT_APPLIED reply in a caller
// transaction may set transaction_aborted: the engine aborted the
// transaction for a conflict and applied nothing. Any other use of the flag
// is an unknown outcome and returns no result.
//
// Under provider.ErrorReasonsFeature, a result other than APPLIED may carry
// the provider's reason in its diagnostic, and the returned
// provider.ExecutionError carries it in Reason and in its text. A malformed
// reason reads as a sentence of the SDK's own, and a reason the description
// does not list is removed from the returned result.
func (c *Client) Execute(ctx context.Context, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	request = proto.CloneOf(request)
	if request.GetTransactionId() != "" {
		if err := c.requireTransactions(); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := provider.ValidateExecuteRequest(c.description, request); err != nil {
		return nil, err
	}
	call, cancel := withinBound(ctx, executeTimeout(request))
	defer cancel()
	result, err := c.rpc.Execute(call, request)
	if err != nil {
		return nil, errors.Join(&provider.ExecutionError{Outcome: protocol.Execution_UNKNOWN}, remoteError(call, c.description, "execute", err))
	}
	result = negotiatedExecution(c.description, result)
	if err := provider.ValidateExecutionAbort(c.description, request, result); err != nil {
		// The flag invites a retry, so a reply that misuses it is exposed to
		// no caller.
		return nil, errors.Join(err, &provider.ExecutionError{Outcome: protocol.Execution_UNKNOWN})
	}
	if err := provider.CheckExecuted(request, result); err != nil {
		return result, err
	}
	return result, nil
}

// executeTimeout is CallTimeout plus the statement timeout of every unit of a
// request that sets one, saturating rather than wrapping, and zero, no bound,
// for a request that sets none.
func executeTimeout(request *protocol.ExecuteRequest) time.Duration {
	limit := time.Duration(request.GetStatementTimeoutNanoseconds())
	units := time.Duration(len(request.GetUnits()))
	if limit <= 0 {
		return 0
	}
	if limit > (math.MaxInt64-CallTimeout)/units {
		return math.MaxInt64
	}
	return CallTimeout + limit*units
}

// addressBase returns the directory the client sends as the address base:
// Options.AddressBaseDirectory, or the host's working directory. os.Getwd
// returns $PWD as the shell wrote it, which may not be clean, such as //tmp;
// the directory's path without symbolic links names the same directory and is
// sent instead. A working directory that is unavailable, or that
// provider.CheckAddressBaseDirectory still refuses, is not sent; a provider
// started in it resolves a relative address against it without a base, and a
// provider that is to start elsewhere is refused.
func addressBase(options Options) (string, error) {
	if options.AddressBaseDirectory != "" {
		return options.AddressBaseDirectory, nil
	}
	host, err := os.Getwd()
	if err == nil && provider.CheckAddressBaseDirectory(host) != nil {
		host, err = filepath.EvalSymlinks(host)
	}
	if err == nil {
		err = provider.CheckAddressBaseDirectory(host)
	}
	switch {
	case err == nil:
		return host, nil
	case options.WorkingDirectory != "":
		return "", fmt.Errorf("%w: the host's working directory cannot be sent as the address base directory (%w), "+
			"so the provider cannot start in a working directory of its own", ErrStartup, err)
	default:
		return "", nil
	}
}

// withAddressBase returns the address base directory of a request that names
// requested. When both sides list provider.AddressBaseFeature it is the
// client's base, and a request that names another one is refused: every
// request of one client resolves against one directory. Otherwise requested
// is returned for the request validator to refuse when it is set.
func (c *Client) withAddressBase(requested string) (string, error) {
	if !slices.Contains(c.description.GetFeatures(), provider.AddressBaseFeature) {
		return requested, nil
	}
	if requested != "" && requested != c.addressBase {
		return "", fmt.Errorf("%w: the request names an address base directory other than the client's", provider.ErrProtocol)
	}
	return c.addressBase, nil
}

func validateOptions(options Options) ([]byte, error) {
	if !filepath.IsAbs(options.Executable) || options.ProviderID == "" || options.StartupTimeout < 0 {
		return nil, fmt.Errorf("%w: absolute executable, provider identity, and nonnegative startup timeout are required", provider.ErrProtocol)
	}
	if slices.ContainsFunc(options.Args, func(argument string) bool { return strings.ContainsRune(argument, 0) }) {
		return nil, fmt.Errorf("%w: a launch argument must not contain NUL", provider.ErrProtocol)
	}
	if directory := options.WorkingDirectory; directory != "" && (!filepath.IsAbs(directory) || strings.ContainsRune(directory, 0)) {
		return nil, fmt.Errorf("%w: the working directory must be an absolute path", provider.ErrProtocol)
	}
	if directory := options.AddressBaseDirectory; directory != "" {
		if err := provider.CheckAddressBaseDirectory(directory); err != nil {
			return nil, fmt.Errorf("%w: %w", provider.ErrProtocol, err)
		}
	}
	if options.WorkingDirectory != "" && !slices.Contains(options.HostFeatures, provider.AddressBaseFeature) {
		return nil, fmt.Errorf("%w: a working directory requires the host feature %s", provider.ErrProtocol, provider.AddressBaseFeature)
	}
	if err := bootstrap.ValidateEnvironment(options.Environment); err != nil {
		return nil, fmt.Errorf("%w: %w", provider.ErrProtocol, err)
	}
	if err := provider.ValidateHostFeatures(options.HostFeatures); err != nil {
		return nil, err
	}
	if options.AllowUnpinned && options.SHA256 == "" {
		return nil, nil
	}
	checksum, err := hex.DecodeString(options.SHA256)
	if err != nil || len(checksum) != sha256.Size {
		return nil, fmt.Errorf("%w: a SHA-256 checksum is required", provider.ErrProtocol)
	}

	return checksum, nil
}

// AnalyzeSQL accepts only complete owner-defined boundaries and safety facts.
// The caller's context alone bounds the analysis, which grows with the SQL.
func (c *Client) AnalyzeSQL(ctx context.Context, request *protocol.AnalyzeSQLRequest) (*protocol.SQLAnalysis, error) {
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	result, err := c.rpc.AnalyzeSQL(call, request)
	if err != nil {
		return nil, remoteError(call, c.description, "SQL analysis", err)
	}
	if err := provider.ValidateSQLAnalysis(request, result); err != nil {
		return nil, err
	}
	return result, nil
}

// describeRefusal is the error of a provider that refused Describe with cause.
// A provider of another contract major is named by version. Any other refusal
// shows its code alone, because no reason is negotiated yet. So a provider
// that refused a host for a required feature is described once more without
// the requirements, and the host names the feature it lacks itself.
func (c *Client) describeRefusal(ctx context.Context, options Options, cause error) error {
	if refusal := revisionRefusal(cause); refusal != nil {
		return refusal
	}
	if status.Code(cause) == codes.FailedPrecondition && len(options.RequiredFeatures) != 0 {
		description, err := c.rpc.Describe(ctx, &protocol.DescribeRequest{Revision: provider.Revision, HostContract: provider.Contract(), HostFeatures: options.HostFeatures})
		if err == nil {
			_, err = negotiate(description, options)
			if err != nil {
				return err
			}
		}
	}
	return remoteError(ctx, nil, "negotiate", cause)
}

// incompatibleRevision opens the refusal a provider sends a host of another
// contract revision. Every SDK of a revision sends it, an earlier one without
// the text after it.
const incompatibleRevision = "incompatible provider protocol revision"

// lintRuleNamesRevision is the contract revision from which a lint rule is
// identified by name and not by code. A provider of an earlier one needs its
// rules renamed beside the rebuild.
const lintRuleNamesRevision = 26

// otherRevision is the refusal a server of this SDK sends a host that asks
// for revision. Its detail is the contract the provider speaks, which the
// host compares with its own.
func otherRevision(revision uint32) error {
	refusal := status.New(codes.FailedPrecondition, fmt.Sprintf("%s: this provider speaks contract %s and the host asked for revision %d",
		incompatibleRevision, provider.ContractString(provider.Contract()), revision))
	stated, err := refusal.WithDetails(provider.Contract())
	if err != nil {
		return refusal.Err()
	}
	return stated.Err()
}

// revisionRefusal says what to do when the provider refused the handshake
// for another contract revision, and returns nil for any other refusal. A
// provider that states its contract is older or newer than this host, and
// each needs another remedy. One built with an SDK that states none tells the
// host only that the revisions differ.
func revisionRefusal(cause error) error {
	refused := status.Convert(cause)
	if refused.Code() != codes.FailedPrecondition || !strings.Contains(refused.Message(), incompatibleRevision) {
		return nil
	}
	host := provider.ContractString(provider.Contract())
	lintRules := fmt.Sprintf(" (revision %d identifies lint rules by name, category/name)", lintRuleNamesRevision)
	stated := statedContract(refused)
	switch {
	case stated.GetMajor() > provider.Revision:
		return fmt.Errorf("%w: the provider speaks contract %s, which is newer than this host's contract %s; "+
			"upgrade Ptah, or select an older release of the provider, built for contract %d",
			provider.ErrProtocol, provider.ContractString(stated), host, provider.Revision)
	case stated.GetMajor() != 0 && stated.GetMajor() < provider.Revision:
		if stated.GetMajor() >= lintRuleNamesRevision {
			lintRules = ""
		}
		return fmt.Errorf("%w: the provider speaks contract %s, which is older than this host's contract %s; "+
			"update the provider to a release built for contract %d%s",
			provider.ErrProtocol, provider.ContractString(stated), host, provider.Revision, lintRules)
	default:
		return fmt.Errorf("%w: the provider speaks another contract revision than this host, which speaks contract %s; "+
			"rebuild the provider with an SDK of revision %d%s",
			provider.ErrProtocol, host, provider.Revision, lintRules)
	}
}

// statedContract returns the contract version a refusal carries, or nil.
func statedContract(refused *status.Status) *protocol.ContractVersion {
	for _, detail := range refused.Details() {
		if stated, isContract := detail.(*protocol.ContractVersion); isContract {
			return stated
		}
	}
	return nil
}

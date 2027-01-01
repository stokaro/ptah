package runtime

// White-box testing required: the client under test needs a server that can
// fail a call and its cleanup in one exchange, and only the package can join
// its Client to an in-memory server.

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// uncleaned fails every acquisition and every metadata read with failure, or
// with receipt where failure is nil, and every cleanup with a reason of its
// own.
type uncleaned struct {
	provider.Metadata
	failure error
	receipt *protocol.ProviderDiagnostic
}

const cleanupReason = "the cleanup was refused"

func (u uncleaned) TryLock(_ context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	return &protocol.LockResult{Scope: request.GetScope(), RequestId: request.GetRequestId(), Diagnostic: u.receipt}, u.failure
}

func (u uncleaned) CheckLock(context.Context, *protocol.LockRequest) (*protocol.LockResult, error) {
	return nil, u.failure
}

func (uncleaned) ReleaseLock(context.Context, *protocol.LockRequest) (*protocol.LockResult, error) {
	return nil, ErrorWithReason(codes.Unavailable, cleanupReason)
}

func (u uncleaned) OpenMetadataRead(context.Context, *protocol.MetadataReadRequest) (*protocol.MetadataReadResult, error) {
	return nil, u.failure
}

func (u uncleaned) ReadMetadataPage(context.Context, *protocol.ReadMetadataPageRequest) (*protocol.MetadataPage, error) {
	return nil, u.failure
}

func (uncleaned) CloseMetadataRead(context.Context, *protocol.MetadataReadRequest) (*protocol.MetadataReadResult, error) {
	return nil, ErrorWithReason(codes.Unavailable, cleanupReason)
}

func (uncleaned) Open(context.Context, *protocol.OpenRequest) (*protocol.Session, error) {
	return nil, nil
}
func (uncleaned) Close(context.Context, *protocol.CloseRequest) error { return nil }

// uncleanedClient is an SDK client of owner behind the SDK's server. Both
// sides list errors.reasons.
func uncleanedClient(c *qt.C, owner uncleaned) *Client {
	c.Helper()
	features := []string{provider.LocksFeature, provider.MetadataFeature}
	description := &protocol.Description{Revision: provider.Revision, ProviderId: "example.org/test", Version: "1", SemanticIdentity: "1",
		Features: append([]string{provider.ErrorReasonsFeature}, features...),
		Engines: []*protocol.Engine{{Id: "test", Features: features, Identifiers: &protocol.IdentifierRules{TableNames: protocol.IdentifierRules_EXACT,
			ColumnNames: protocol.IdentifierRules_EXACT, IndexNames: protocol.IdentifierRules_EXACT, IndexNamespace: protocol.IdentifierRules_TABLE}}}}
	rpc, stop, err := ServeInMemory(Server{Description: description, Sessions: owner, Locks: owner, Metadata: owner})
	c.Assert(err, qt.IsNil)
	c.Cleanup(stop)
	described, err := rpc.Describe(c.Context(), &protocol.DescribeRequest{Revision: provider.Revision, HostContract: provider.Contract(), HostFeatures: reasonsBoth})
	c.Assert(err, qt.IsNil)
	return &Client{rpc: rpc, description: described}
}

// A failed cleanup does not hide why the operation failed: the error keeps
// the operation's code and reason, and the outcome stays unknown.
func TestFailedCleanupKeepsTheOperationsReason(t *testing.T) {
	owner := uncleaned{failure: ErrorWithReason(codes.PermissionDenied, "the lock table cannot be written")}
	t.Run("a lock acquisition", func(t *testing.T) {
		c := qt.New(t)
		_, err := uncleanedClient(c, owner).TryLock(c.Context(), testLockRequest())
		c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)
		c.Assert(err, qt.ErrorMatches, `(?s).*failed \(PermissionDenied\): the lock table cannot be written\n.*failed \(Unavailable\): the cleanup was refused`)
	})
	t.Run("a metadata read that does not open", func(t *testing.T) {
		c := qt.New(t)
		_, err := uncleanedClient(c, owner).OpenMetadataRead(c.Context(), readRequest())
		c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)
		c.Assert(err, qt.ErrorMatches, `(?s).*failed \(PermissionDenied\): the lock table cannot be written\n.*`)
	})
	t.Run("a metadata page", func(t *testing.T) {
		c := qt.New(t)
		_, err := uncleanedClient(c, owner).ReadMetadataPage(c.Context(), &protocol.ReadMetadataPageRequest{Reader: readRequest(), MaxRecords: 1})
		c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)
		c.Assert(err, qt.ErrorMatches, `(?s).*failed \(PermissionDenied\): the lock table cannot be written\n.*`)
	})
	t.Run("a receipt of an unknown outcome", func(t *testing.T) {
		c := qt.New(t)
		unknown := uncleaned{receipt: &protocol.ProviderDiagnostic{Reason: "the lock server stopped answering"}}
		_, err := uncleanedClient(c, unknown).TryLock(c.Context(), testLockRequest())
		c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)
		c.Assert(err, qt.ErrorMatches, `(?s).*failed \(Internal\): the lock server stopped answering\n.*`)
	})
}

// The raw status says that the cleanup failed as well, and a failure that is
// no status keeps the code gRPC gives it.
func TestUncleanedFailureStatus(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		code codes.Code
		want string
	}{
		{name: "a status", err: status.Error(codes.ResourceExhausted, "no locks left"), code: codes.ResourceExhausted, want: "no locks left; not cleaned"},
		{name: "a deadline", err: context.DeadlineExceeded, code: codes.DeadlineExceeded, want: "context deadline exceeded; not cleaned"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := uncleanedFailure(test.err, "not cleaned")
			c.Assert(status.Code(err), qt.Equals, test.code)
			c.Assert(status.Convert(err).Message(), qt.Equals, test.want)
		})
	}
}

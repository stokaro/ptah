package runtime_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	transport "ptah.run/provider-sdk/runtime"
)

// carelessProvider answers each session-bound call with a reply that breaks
// one rule of its contract.
type carelessProvider struct {
	sessions
	provider.History
	provider.Locks
	provider.Metadata
	provider.Executor
}

func (carelessProvider) ReadHistory(_ context.Context, request *protocol.ReadHistoryRequest) (*protocol.HistorySnapshot, error) {
	return &protocol.HistorySnapshot{Scope: request.GetScope()}, nil
}

func (carelessProvider) CheckLock(_ context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	return &protocol.LockResult{Scope: request.GetScope(), RequestId: request.GetRequestId(), Outcome: protocol.LockResult_BUSY}, nil
}

func (carelessProvider) LookupMetadataTag(context.Context, *protocol.LookupMetadataTagRequest) (*protocol.MetadataTagResult, error) {
	return nil, nil
}

func (carelessProvider) BeginTransaction(_ context.Context, request *protocol.BeginTransactionRequest) (*protocol.Transaction, error) {
	return &protocol.Transaction{SessionId: request.GetSessionId(), Id: "other"}, nil
}

func (carelessProvider) FinishTransaction(context.Context, *protocol.FinishTransactionRequest) (*protocol.TransactionResult, error) {
	return &protocol.TransactionResult{Outcome: 99}, nil
}

// The SDK server refuses an invalid reply of a session-bound service with the
// rule it broke, as it refuses one of an offline service.
func TestServerNamesTheRuleAReplyBroke(t *testing.T) {
	description := reasonedDescription()
	description.Features = []string{provider.HistoryFeature, provider.LocksFeature, provider.MetadataFeature, provider.TransactionsFeature, provider.ExecuteFeature}
	description.Engines[0].Features = description.Features[:4]
	c := qt.New(t)
	careless := carelessProvider{}
	client, stop, err := transport.ServeInMemory(transport.Server{Description: description, Sessions: &careless.sessions,
		History: careless, Locks: careless, Metadata: careless, Transactions: careless, Executor: careless})
	c.Assert(err, qt.IsNil)
	c.Cleanup(stop)
	_, err = client.Describe(c.Context(), &protocol.DescribeRequest{Revision: provider.Revision, HostContract: provider.Contract()})
	c.Assert(err, qt.IsNil)

	history := &protocol.ReadHistoryRequest{Scope: &protocol.HistoryScope{SessionId: "s", Table: "t", Format: protocol.HistoryScope_NATIVE}, MaxRevisions: 1}
	_, incomplete := client.ReadHistory(c.Context(), history)
	_, receipt := client.CheckLock(c.Context(), &protocol.LockRequest{Scope: &protocol.LockScope{SessionId: "s", LockId: "l", Name: "n"}, RequestId: "r"})
	_, tag := client.LookupMetadataTag(c.Context(), &protocol.LookupMetadataTagRequest{
		Scope: &protocol.MetadataScope{SessionId: "s", Table: "tags", Kind: protocol.MetadataScope_TAGS}, RequestId: "r", Name: "v1"})
	_, begun := client.BeginTransaction(c.Context(), &protocol.BeginTransactionRequest{SessionId: "s", TransactionId: "t",
		Isolation: protocol.TransactionIsolation_DEFAULT})
	_, finished := client.FinishTransaction(c.Context(), &protocol.FinishTransactionRequest{SessionId: "s", TransactionId: "t",
		Action: protocol.FinishTransactionRequest_COMMIT})

	for _, test := range []struct {
		name string
		err  error
		want string
	}{
		{name: "ReadHistory", err: incomplete, want: ".*history snapshot is incomplete"},
		{name: "CheckLock", err: receipt, want: ".*lock receipt has an invalid outcome for its operation"},
		{name: "LookupMetadataTag", err: tag, want: ".*migration tag lookup changed request identity"},
		{name: "BeginTransaction", err: begun, want: ".*transaction reply changed the requested handle or session"},
		{name: "FinishTransaction", err: finished, want: ".*unrecognized transaction outcome"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(status.Code(test.err), qt.Equals, codes.Internal)
			c.Assert(status.Convert(test.err).Message(), qt.Matches, test.want)
		})
	}
}

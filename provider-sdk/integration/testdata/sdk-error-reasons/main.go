// Package main gives the reason for a failure over RPC. It serves the
// fixture with locks and lists errors.reasons. An inspection of a session
// opened with the fault "refuse" fails with a reason the program wrote,
// while the status message quotes the session's address, and a lock that
// another session holds is BUSY with a reason. On such a session every
// execution applies nothing and every commit rolls back, each with a reason,
// while the result's message quotes the address. Its revision table, migration
// log and record of repeatable migrations refuse every write with a reason. A
// process test then sees which of the texts crossed the boundary.
package main

import (
	"context"
	"fmt"
	"os"

	"example.com/ptah-fixture-provider/backend"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

func main() {
	description := backend.Description()
	description.SemanticIdentity += "-sdk-error-reasons"
	services := []string{provider.TransactionsFeature, provider.LocksFeature, provider.HistoryFeature, provider.MetadataFeature, provider.RepeatableRecordFeature}
	description.Features = append(append(description.Features, services...), provider.ErrorReasonsFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, services...)
	owner := &reasonsOwner{TransactionalProvider: &backend.TransactionalProvider{}}
	if err := runtime.Serve(runtime.Server{Description: description, Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner,
		Transactions: owner, Locks: owner, History: owner, Metadata: owner, Repeatables: owner, SQLAnalyzer: owner, ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// reasonsOwner serves the record of repeatable migrations with its
// preparation alone, which is all the process test calls.
type reasonsOwner struct {
	*backend.TransactionalProvider
	provider.Repeatables
}

// Inspect refuses a session opened with the fault "refuse". The reason is the
// program's own sentence; the status message quotes the session's database,
// which the host must not show.
func (o *reasonsOwner) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	var refused, path string
	err := o.WithSession(ctx, request.GetSessionId(), "", func(access backend.Access) error {
		refused, path = access.Fault, access.Path
		return nil
	})
	if err != nil {
		return nil, err
	}
	if refused != "refuse" {
		return o.TransactionalProvider.Inspect(ctx, request)
	}
	reported, err := status.New(codes.FailedPrecondition, "cannot read "+path).
		WithDetails(&protocol.ProviderDiagnostic{Reason: "the fixture refuses to read this database"})
	if err != nil {
		return nil, err
	}
	return nil, reported.Err()
}

// Execute applies nothing on a session opened with the fault "refuse". The
// reason is the program's own sentence; the result's message quotes the
// session's database, which the host must not show.
func (o *reasonsOwner) Execute(ctx context.Context, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	access, err := o.access(ctx, request.GetSessionId(), request.GetTransactionId())
	if err != nil || access.Fault != "refuse" {
		return o.TransactionalProvider.Execute(ctx, request)
	}
	return &protocol.Execution{Outcome: protocol.Execution_NOT_APPLIED, DiagnosticCode: "fixture.refused", Message: "cannot write " + access.Path,
		Diagnostic: &protocol.ProviderDiagnostic{Reason: "the fixture refuses to run this unit"}}, nil
}

// FinishTransaction rolls back a commit on a session opened with the fault
// "refuse", and says why.
func (o *reasonsOwner) FinishTransaction(ctx context.Context, request *protocol.FinishTransactionRequest) (*protocol.TransactionResult, error) {
	access, err := o.access(ctx, request.GetSessionId(), request.GetTransactionId())
	if err != nil || access.Fault != "refuse" || request.GetAction() != protocol.FinishTransactionRequest_COMMIT {
		return o.TransactionalProvider.FinishTransaction(ctx, request)
	}
	rollback := proto.CloneOf(request)
	rollback.Action = protocol.FinishTransactionRequest_ROLLBACK
	result, err := o.TransactionalProvider.FinishTransaction(ctx, rollback)
	if err != nil || result.GetOutcome() != protocol.TransactionResult_ROLLED_BACK {
		return result, err
	}
	result = proto.CloneOf(result)
	result.Message = "cannot commit " + access.Path
	result.Diagnostic = &protocol.ProviderDiagnostic{Reason: "the fixture refuses to commit"}
	return result, nil
}

// PrepareHistory refuses the revision table of a session opened with the
// fault "refuse". The reason is the program's own sentence; the result's
// message and diagnostic_code quote the session's database, which the host
// must not show.
func (o *reasonsOwner) PrepareHistory(ctx context.Context, request *protocol.PrepareHistoryRequest) (*protocol.HistoryResult, error) {
	access, err := o.access(ctx, request.GetScope().GetSessionId(), "")
	if err != nil || access.Fault != "refuse" {
		return o.TransactionalProvider.PrepareHistory(ctx, request)
	}
	return &protocol.HistoryResult{Scope: request.GetScope(), RequestId: request.GetRequestId(), Outcome: protocol.HistoryResult_REFUSED,
		DiagnosticCode: access.Path, Message: "cannot adopt the table of " + access.Path,
		Diagnostic: &protocol.ProviderDiagnostic{Reason: "the revision table has another layout"}}, nil
}

// PrepareMetadata refuses the log or the tag store of such a session.
func (o *reasonsOwner) PrepareMetadata(ctx context.Context, request *protocol.PrepareMetadataRequest) (*protocol.MetadataResult, error) {
	access, err := o.access(ctx, request.GetScope().GetSessionId(), request.GetScope().GetTransactionId())
	if err != nil || access.Fault != "refuse" {
		return o.TransactionalProvider.PrepareMetadata(ctx, request)
	}
	return &protocol.MetadataResult{Scope: request.GetScope(), RequestId: request.GetRequestId(), Outcome: protocol.MetadataResult_REJECTED,
		Diagnostic: &protocol.ProviderDiagnostic{Reason: "the store has a trigger"}}, nil
}

// PrepareRepeatables refuses the record of every session.
func (o *reasonsOwner) PrepareRepeatables(_ context.Context, request *protocol.PrepareRepeatablesRequest) (*protocol.RepeatableResult, error) {
	return &protocol.RepeatableResult{Scope: request.GetScope(), RequestId: request.GetRequestId(), Outcome: protocol.RepeatableResult_REFUSED,
		Diagnostic: &protocol.ProviderDiagnostic{Reason: "another owner holds the record"}}, nil
}

// access returns what the call reaches of its session.
func (o *reasonsOwner) access(ctx context.Context, sessionID, transactionID string) (backend.Access, error) {
	var reached backend.Access
	err := o.WithSession(ctx, sessionID, transactionID, func(access backend.Access) error {
		reached = access
		return nil
	})
	return reached, err
}

// TryLock says why a lock is busy.
func (o *reasonsOwner) TryLock(ctx context.Context, request *protocol.LockRequest) (*protocol.LockResult, error) {
	result, err := o.TransactionalProvider.TryLock(ctx, request)
	if err != nil || result.GetOutcome() != protocol.LockResult_BUSY {
		return result, err
	}
	result = proto.CloneOf(result)
	result.Diagnostic = &protocol.ProviderDiagnostic{Reason: "another session holds the lock"}
	return result, nil
}

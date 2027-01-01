package runtime

// White-box testing required: the negotiated state of the server adapter is
// set by Describe and read by every later call, and a result from a peer that
// is not the SDK server must reach the client's own checks. A test drives
// each end alone, to show that either one keeps a reason the host did not
// negotiate, or a malformed one, out of the host's error.

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// storeReason is the reason the owner below gives for each write.
const storeReason = "the revision table has another layout"

// storeDescription offers the three stores a migration run writes, and
// errors.reasons.
func storeDescription() *protocol.Description {
	stores := []string{provider.HistoryFeature, provider.MetadataFeature, provider.RepeatableRecordFeature}
	return &protocol.Description{
		Revision: provider.Revision, ProviderId: "example.org/reasons", Version: "1", SemanticIdentity: "reasons-1",
		Features: append([]string{provider.ErrorReasonsFeature}, stores...),
		Engines: []*protocol.Engine{{
			Id: "reasons", Features: stores,
			Identifiers: &protocol.IdentifierRules{TableNames: protocol.IdentifierRules_EXACT, ColumnNames: protocol.IdentifierRules_EXACT,
				IndexNames: protocol.IdentifierRules_EXACT, IndexNamespace: protocol.IdentifierRules_TABLE},
		}},
	}
}

// storeOwner answers every write with a result of its outcomes, bound to the
// request, with the reason and with a message that quotes an address.
type storeOwner struct {
	provider.History
	provider.Metadata
	provider.Repeatables
	history    protocol.HistoryResult_Outcome
	metadata   protocol.MetadataResult_Outcome
	repeatable protocol.RepeatableResult_Outcome
	reason     string
}

// refusingStores refuses every write for reason, and applyingStores applies
// every write and gives reason all the same.
func refusingStores(reason string) *storeOwner {
	return &storeOwner{history: protocol.HistoryResult_REFUSED, metadata: protocol.MetadataResult_REJECTED,
		repeatable: protocol.RepeatableResult_REFUSED, reason: reason}
}

func applyingStores(reason string) *storeOwner {
	return &storeOwner{history: protocol.HistoryResult_APPLIED, metadata: protocol.MetadataResult_APPLIED,
		repeatable: protocol.RepeatableResult_APPLIED, reason: reason}
}

func (o *storeOwner) diagnostic() *protocol.ProviderDiagnostic {
	return &protocol.ProviderDiagnostic{Reason: o.reason}
}

func (o *storeOwner) historyResult(scope *protocol.HistoryScope, requestID string) *protocol.HistoryResult {
	return &protocol.HistoryResult{Scope: proto.CloneOf(scope), RequestId: requestID, Outcome: o.history, DiagnosticCode: secretText, Message: secretText,
		Diagnostic: o.diagnostic()}
}

func (o *storeOwner) metadataResult(scope *protocol.MetadataScope, requestID string) *protocol.MetadataResult {
	return &protocol.MetadataResult{Scope: proto.CloneOf(scope), RequestId: requestID, Outcome: o.metadata, Diagnostic: o.diagnostic()}
}

func (o *storeOwner) repeatableResult(scope *protocol.RepeatableScope, requestID string) *protocol.RepeatableResult {
	return &protocol.RepeatableResult{Scope: proto.CloneOf(scope), RequestId: requestID, Outcome: o.repeatable, Diagnostic: o.diagnostic()}
}

func (o *storeOwner) PrepareHistory(_ context.Context, request *protocol.PrepareHistoryRequest) (*protocol.HistoryResult, error) {
	return o.historyResult(request.GetScope(), request.GetRequestId()), nil
}

func (o *storeOwner) MutateHistory(_ context.Context, request *protocol.MutateHistoryRequest) (*protocol.HistoryResult, error) {
	return o.historyResult(request.GetScope(), request.GetRequestId()), nil
}

func (o *storeOwner) PrepareMetadata(_ context.Context, request *protocol.PrepareMetadataRequest) (*protocol.MetadataResult, error) {
	return o.metadataResult(request.GetScope(), request.GetRequestId()), nil
}

func (o *storeOwner) MutateMetadata(_ context.Context, request *protocol.MutateMetadataRequest) (*protocol.MetadataResult, error) {
	return o.metadataResult(request.GetScope(), request.GetRequestId()), nil
}

func (o *storeOwner) PrepareRepeatables(_ context.Context, request *protocol.PrepareRepeatablesRequest) (*protocol.RepeatableResult, error) {
	return o.repeatableResult(request.GetScope(), request.GetRequestId()), nil
}

func (o *storeOwner) MutateRepeatable(_ context.Context, request *protocol.MutateRepeatableRequest) (*protocol.RepeatableResult, error) {
	return o.repeatableResult(request.GetScope(), request.GetRequestId()), nil
}

// storePeer stands for a provider outside the SDK: it sends owner's results
// without the SDK server's checks.
type storePeer struct {
	protocol.ProviderClient
	owner *storeOwner
}

func (p *storePeer) PrepareHistory(ctx context.Context, request *protocol.PrepareHistoryRequest, _ ...grpc.CallOption) (*protocol.HistoryResult, error) {
	return p.owner.PrepareHistory(ctx, request)
}

func (p *storePeer) MutateHistory(ctx context.Context, request *protocol.MutateHistoryRequest, _ ...grpc.CallOption) (*protocol.HistoryResult, error) {
	return p.owner.MutateHistory(ctx, request)
}

func (p *storePeer) PrepareMetadata(ctx context.Context, request *protocol.PrepareMetadataRequest, _ ...grpc.CallOption) (*protocol.MetadataResult, error) {
	return p.owner.PrepareMetadata(ctx, request)
}

func (p *storePeer) MutateMetadata(ctx context.Context, request *protocol.MutateMetadataRequest, _ ...grpc.CallOption) (*protocol.MetadataResult, error) {
	return p.owner.MutateMetadata(ctx, request)
}

func (p *storePeer) PrepareRepeatables(ctx context.Context, request *protocol.PrepareRepeatablesRequest, _ ...grpc.CallOption) (*protocol.RepeatableResult, error) {
	return p.owner.PrepareRepeatables(ctx, request)
}

func (p *storePeer) MutateRepeatable(ctx context.Context, request *protocol.MutateRepeatableRequest, _ ...grpc.CallOption) (*protocol.RepeatableResult, error) {
	return p.owner.MutateRepeatable(ctx, request)
}

// storeWriter is either end of the transport: the SDK server of an owner, or
// the SDK client of a peer outside the SDK.
type storeWriter interface {
	PrepareHistory(context.Context, *protocol.PrepareHistoryRequest) (*protocol.HistoryResult, error)
	MutateHistory(context.Context, *protocol.MutateHistoryRequest) (*protocol.HistoryResult, error)
	PrepareMetadata(context.Context, *protocol.PrepareMetadataRequest) (*protocol.MetadataResult, error)
	MutateMetadata(context.Context, *protocol.MutateMetadataRequest) (*protocol.MetadataResult, error)
	PrepareRepeatables(context.Context, *protocol.PrepareRepeatablesRequest) (*protocol.RepeatableResult, error)
	MutateRepeatable(context.Context, *protocol.MutateRepeatableRequest) (*protocol.RepeatableResult, error)
}

func storeServer(owner *storeOwner, hostFeatures ...string) storeWriter {
	return negotiatedServer(Server{Description: storeDescription(), History: owner, Metadata: owner, Repeatables: owner}, hostFeatures...)
}

func storeClient(owner *storeOwner, hostFeatures ...string) storeWriter {
	return &Client{description: provider.NegotiatedDescription(storeDescription(), hostFeatures), rpc: &storePeer{owner: owner}}
}

// storedWrite is what one write came back as: the reason its result carries,
// whether it carries a diagnostic at all, its outcome, and the error.
type storedWrite struct {
	reason  string
	carried bool
	outcome string
	err     error
}

func wrote(diagnostic *protocol.ProviderDiagnostic, outcome string, err error) storedWrite {
	return storedWrite{reason: diagnostic.GetReason(), carried: diagnostic != nil, outcome: outcome, err: err}
}

// storedWrites sends each write a migration run makes to a store through end,
// keyed by the RPC and the store.
func storedWrites(ctx context.Context, end storeWriter) map[string]storedWrite {
	history := &protocol.HistoryScope{SessionId: "session", Table: "schema_migrations", Format: protocol.HistoryScope_NATIVE}
	logs := &protocol.MetadataScope{SessionId: "session", Table: "log", Kind: protocol.MetadataScope_LOG}
	tags := &protocol.MetadataScope{SessionId: "session", Table: "tags", Kind: protocol.MetadataScope_TAGS}
	record := &protocol.RepeatableScope{SessionId: "session", Table: "schema_migrations_repeatable"}
	revision := &protocol.HistoryRevision{Version: "1", Applied: 1, Total: 1, State: protocol.HistoryRevision_APPLIED, Direction: protocol.HistoryRevision_UP}
	writes := make(map[string]storedWrite)

	prepared, err := end.PrepareHistory(ctx, &protocol.PrepareHistoryRequest{Scope: history, RequestId: "prepare"})
	writes["PrepareHistory"] = wrote(prepared.GetDiagnostic(), prepared.GetOutcome().String(), err)
	mutated, err := end.MutateHistory(ctx, &protocol.MutateHistoryRequest{Scope: history, RequestId: "mutate", Replacement: revision})
	writes["MutateHistory"] = wrote(mutated.GetDiagnostic(), mutated.GetOutcome().String(), err)
	logged, err := end.PrepareMetadata(ctx, &protocol.PrepareMetadataRequest{Scope: logs, RequestId: "prepare"})
	writes["PrepareMetadata of the log"] = wrote(logged.GetDiagnostic(), logged.GetOutcome().String(), err)
	tagged, err := end.MutateMetadata(ctx, &protocol.MutateMetadataRequest{Scope: tags, RequestId: "mutate",
		Mutation: &protocol.MutateMetadataRequest_DeleteTag{DeleteTag: "release"}})
	writes["MutateMetadata of the tags"] = wrote(tagged.GetDiagnostic(), tagged.GetOutcome().String(), err)
	kept, err := end.PrepareRepeatables(ctx, &protocol.PrepareRepeatablesRequest{Scope: record, RequestId: "prepare"})
	writes["PrepareRepeatables"] = wrote(kept.GetDiagnostic(), kept.GetOutcome().String(), err)
	removed, err := end.MutateRepeatable(ctx, &protocol.MutateRepeatableRequest{Scope: record, RequestId: "mutate",
		Mutation: &protocol.MutateRepeatableRequest_Remove{Remove: &protocol.RepeatableRemoval{Identity: "views"}}})
	writes["MutateRepeatable"] = wrote(removed.GetDiagnostic(), removed.GetOutcome().String(), err)
	return writes
}

// storesBoth are the features of a host that reads reasons and keeps the
// record of repeatable migrations; storesAlone are those of a host that lists
// no reasons.
var (
	storesBoth  = []string{provider.ErrorReasonsFeature, provider.RepeatableRecordFeature}
	storesAlone = []string{provider.RepeatableRecordFeature}
)

// refusedTexts are the errors of the refused writes without a reason.
var refusedTexts = map[string]string{
	"PrepareHistory":             "provider history outcome is REFUSED",
	"MutateHistory":              "provider history outcome is REFUSED",
	"PrepareMetadata of the log": "provider migration log outcome is REJECTED",
	"MutateMetadata of the tags": "provider migration tag store outcome is REJECTED",
	"PrepareRepeatables":         "provider repeatable migration record outcome is REFUSED",
	"MutateRepeatable":           "provider repeatable migration record outcome is REFUSED",
}

// A refused write gives its reason at each end alone: the server sends the one
// the host negotiated, and the client puts it in the error. Each end replaces
// a malformed reason and keeps the refusal, and removes one the host did not
// list.
func TestStoredWriteReasons_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name         string
		hostFeatures []string
		reason       string
		want         string
		carried      bool
		suffix       string
	}{
		{name: "a negotiated reason", hostFeatures: storesBoth, reason: storeReason, want: storeReason, carried: true, suffix: ": " + storeReason},
		{name: "a malformed reason", hostFeatures: storesBoth, reason: "refused\nby the store", want: malformedReason, carried: true, suffix: ": " + malformedReason},
		{name: "a reason longer than a metadata receipt may be", hostFeatures: storesBoth, reason: strings.Repeat("x", provider.MaxMetadataBytes+1),
			want: malformedReason, carried: true, suffix: ": " + malformedReason},
		{name: "a host that does not list the feature", hostFeatures: storesAlone, reason: storeReason},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sent := storedWrites(c.Context(), storeServer(refusingStores(test.reason), test.hostFeatures...))
			read := storedWrites(c.Context(), storeClient(refusingStores(test.reason), test.hostFeatures...))

			c.Assert(sent, qt.HasLen, len(refusedTexts))
			c.Assert(read, qt.HasLen, len(refusedTexts))
			for write, refused := range refusedTexts {
				c.Assert(sent[write].err, qt.IsNil, qt.Commentf("%s", write))
				c.Assert(sent[write].reason, qt.Equals, test.want, qt.Commentf("%s", write))
				c.Assert(sent[write].carried, qt.Equals, test.carried, qt.Commentf("%s", write))
				c.Assert(read[write].err, qt.ErrorIs, provider.ErrExecution, qt.Commentf("%s", write))
				c.Assert(read[write].err.Error(), qt.Equals, refused+test.suffix, qt.Commentf("%s", write))
				c.Assert(read[write].carried, qt.Equals, test.carried, qt.Commentf("%s", write))
			}
		})
	}
}

// A reason never accompanies an applied write: each end removes it, and the
// client reports no error.
func TestStoredWriteReasonsBesideASuccess(t *testing.T) {
	c := qt.New(t)
	sent := storedWrites(c.Context(), storeServer(applyingStores(storeReason), storesBoth...))
	read := storedWrites(c.Context(), storeClient(applyingStores(storeReason), storesBoth...))

	c.Assert(read, qt.HasLen, len(refusedTexts))
	for write := range refusedTexts {
		c.Assert(sent[write], qt.Equals, storedWrite{outcome: "APPLIED"}, qt.Commentf("%s", write))
		c.Assert(read[write], qt.Equals, storedWrite{outcome: "APPLIED"}, qt.Commentf("%s", write))
	}
}

// failingStorePeer fails every write the way a provider does that cannot
// answer.
type failingStorePeer struct {
	protocol.ProviderClient
	failure error
}

func (p failingStorePeer) PrepareMetadata(context.Context, *protocol.PrepareMetadataRequest, ...grpc.CallOption) (*protocol.MetadataResult, error) {
	return nil, p.failure
}

func (p failingStorePeer) MutateMetadata(context.Context, *protocol.MutateMetadataRequest, ...grpc.CallOption) (*protocol.MetadataResult, error) {
	return nil, p.failure
}

// A metadata write whose call fails is an unknown outcome of the store it
// addressed, as a history write is, and keeps the reason of the failed call.
func TestStoredWriteWhoseCallFails_FailurePath(t *testing.T) {
	c := qt.New(t)
	client := &Client{description: provider.NegotiatedDescription(storeDescription(), storesBoth),
		rpc: failingStorePeer{failure: ErrorWithReason(codes.FailedPrecondition, storeReason)}}

	_, err := client.PrepareMetadata(c.Context(), &protocol.PrepareMetadataRequest{RequestId: "prepare",
		Scope: &protocol.MetadataScope{SessionId: "session", Table: "log", Kind: protocol.MetadataScope_LOG}})
	c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)
	c.Assert(err.Error(), qt.Equals, "provider migration log outcome is UNKNOWN\nprovider migration metadata failed (FailedPrecondition): "+storeReason)
	_, err = client.MutateMetadata(c.Context(), &protocol.MutateMetadataRequest{RequestId: "mutate",
		Scope:    &protocol.MetadataScope{SessionId: "session", Table: "tags", Kind: protocol.MetadataScope_TAGS},
		Mutation: &protocol.MutateMetadataRequest_DeleteTag{DeleteTag: "release"}})
	c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)
	c.Assert(err.Error(), qt.Equals, "provider migration tag store outcome is UNKNOWN\nprovider migration metadata failed (FailedPrecondition): "+storeReason)
}

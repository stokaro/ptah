package runtime

import (
	"context"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func readHistoryCall(request *protocol.ReadHistoryRequest) sessionCall[*protocol.ReadHistoryRequest, *protocol.HistorySnapshot] {
	return sessionCall[*protocol.ReadHistoryRequest, *protocol.HistorySnapshot]{
		feature: provider.HistoryFeature, featureLabel: "history service", operation: "read history",
		timeout: CallTimeout, transaction: request.GetScope().GetTransactionId(),
		validateInput:  provider.ValidateReadHistoryRequest,
		validateOutput: provider.ValidateHistorySnapshotReply,
	}
}

// ReadHistory reads a complete bounded snapshot on the selected session and
// transaction. Invalid or incomplete replies expose no usable rows.
func (c *Client) ReadHistory(ctx context.Context, request *protocol.ReadHistoryRequest) (*protocol.HistorySnapshot, error) {
	return readHistoryCall(request).call(ctx, c, request, c.rpc.ReadHistory)
}

func (s *serverAdapter) ReadHistory(ctx context.Context, request *protocol.ReadHistoryRequest) (*protocol.HistorySnapshot, error) {
	if nilService(s.server.History) {
		return nil, unavailable("history service")
	}
	return readHistoryCall(request).serve(ctx, s, request, s.server.History.ReadHistory)
}

func prepareHistoryCall(request *protocol.PrepareHistoryRequest) sessionCall[*protocol.PrepareHistoryRequest, *protocol.HistoryResult] {
	return sessionCall[*protocol.PrepareHistoryRequest, *protocol.HistoryResult]{
		feature: provider.HistoryFeature, featureLabel: "history service", operation: "write history",
		timeout: CallTimeout, transaction: request.GetScope().GetTransactionId(),
		validateInput: provider.ValidatePrepareHistoryRequest,
		validateOutput: func(request *protocol.PrepareHistoryRequest, result *protocol.HistoryResult) error {
			return provider.ValidateHistoryResult(request.GetScope(), request.GetRequestId(), result)
		},
		reasons:   negotiatedHistory,
		uncertain: func() error { return &provider.HistoryError{} },
	}
}

// PrepareHistory prepares storage once. A lost acknowledgment leaves the
// outcome unknown; the client never retries a database operation. Under
// provider.ErrorReasonsFeature, a result other than APPLIED may carry the
// provider's reason, which the returned provider.HistoryError carries as
// Execute's error does.
func (c *Client) PrepareHistory(ctx context.Context, request *protocol.PrepareHistoryRequest) (*protocol.HistoryResult, error) {
	request = proto.CloneOf(request)
	result, err := prepareHistoryCall(request).call(ctx, c, request, c.rpc.PrepareHistory)
	if err != nil {
		return nil, err
	}
	return result, provider.CheckHistoryResult(request.GetScope(), request.GetRequestId(), result)
}

func (s *serverAdapter) PrepareHistory(ctx context.Context, request *protocol.PrepareHistoryRequest) (*protocol.HistoryResult, error) {
	if nilService(s.server.History) {
		return nil, unavailable("history service")
	}
	return prepareHistoryCall(request).serve(ctx, s, request, s.server.History.PrepareHistory)
}

func mutateHistoryCall(request *protocol.MutateHistoryRequest) sessionCall[*protocol.MutateHistoryRequest, *protocol.HistoryResult] {
	return sessionCall[*protocol.MutateHistoryRequest, *protocol.HistoryResult]{
		feature: provider.HistoryFeature, featureLabel: "history service", operation: "write history",
		timeout: CallTimeout, transaction: request.GetScope().GetTransactionId(),
		validateInput: provider.ValidateMutateHistoryRequest,
		validateOutput: func(request *protocol.MutateHistoryRequest, result *protocol.HistoryResult) error {
			return provider.ValidateHistoryResult(request.GetScope(), request.GetRequestId(), result)
		},
		reasons:   negotiatedHistory,
		uncertain: func() error { return &provider.HistoryError{} },
	}
}

// MutateHistory sends one atomic comparison and write. APPLIED inside a
// transaction confirms execution only; FinishTransaction confirms durability.
// Its error carries the provider's reason as PrepareHistory's does.
func (c *Client) MutateHistory(ctx context.Context, request *protocol.MutateHistoryRequest) (*protocol.HistoryResult, error) {
	request = proto.CloneOf(request)
	result, err := mutateHistoryCall(request).call(ctx, c, request, c.rpc.MutateHistory)
	if err != nil {
		return nil, err
	}
	return result, provider.CheckHistoryResult(request.GetScope(), request.GetRequestId(), result)
}

func (s *serverAdapter) MutateHistory(ctx context.Context, request *protocol.MutateHistoryRequest) (*protocol.HistoryResult, error) {
	if nilService(s.server.History) {
		return nil, unavailable("history service")
	}
	return mutateHistoryCall(request).serve(ctx, s, request, s.server.History.MutateHistory)
}

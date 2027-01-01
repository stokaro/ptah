package runtime

import (
	"context"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func readRepeatablesCall(request *protocol.ReadRepeatablesRequest) sessionCall[*protocol.ReadRepeatablesRequest, *protocol.RepeatableSnapshot] {
	return sessionCall[*protocol.ReadRepeatablesRequest, *protocol.RepeatableSnapshot]{
		feature: provider.RepeatableRecordFeature, featureLabel: "the repeatable migration record", operation: "read the repeatable migration record",
		timeout: CallTimeout, transaction: request.GetScope().GetTransactionId(),
		validateInput:  provider.ValidateReadRepeatablesRequest,
		validateOutput: provider.ValidateRepeatableSnapshotReply,
	}
}

// ReadRepeatables reads every row of the record of repeatable migrations, as
// one bounded snapshot without bodies. Invalid or incomplete replies expose
// no usable rows.
func (c *Client) ReadRepeatables(ctx context.Context, request *protocol.ReadRepeatablesRequest) (*protocol.RepeatableSnapshot, error) {
	return readRepeatablesCall(request).call(ctx, c, request, c.rpc.ReadRepeatables)
}

func (s *serverAdapter) ReadRepeatables(ctx context.Context, request *protocol.ReadRepeatablesRequest) (*protocol.RepeatableSnapshot, error) {
	if nilService(s.server.Repeatables) {
		return nil, unavailable("the repeatable migration record")
	}
	return readRepeatablesCall(request).serve(ctx, s, request, s.server.Repeatables.ReadRepeatables)
}

func prepareRepeatablesCall(request *protocol.PrepareRepeatablesRequest) sessionCall[*protocol.PrepareRepeatablesRequest, *protocol.RepeatableResult] {
	return sessionCall[*protocol.PrepareRepeatablesRequest, *protocol.RepeatableResult]{
		feature: provider.RepeatableRecordFeature, featureLabel: "the repeatable migration record", operation: "write the repeatable migration record",
		timeout: CallTimeout, transaction: request.GetScope().GetTransactionId(),
		validateInput:  provider.ValidatePrepareRepeatablesRequest,
		validateOutput: provider.ValidatePrepareRepeatablesResult,
		reasons:        negotiatedRepeatable,
		uncertain:      func() error { return &provider.RepeatableError{} },
	}
}

// PrepareRepeatables creates a missing record or verifies an existing one,
// once. A lost acknowledgment leaves the outcome unknown; the client never
// retries a database operation. Under provider.ErrorReasonsFeature, a result
// other than APPLIED may carry the provider's reason, which the returned
// provider.RepeatableError carries as Execute's error does.
func (c *Client) PrepareRepeatables(ctx context.Context, request *protocol.PrepareRepeatablesRequest) (*protocol.RepeatableResult, error) {
	result, err := prepareRepeatablesCall(request).call(ctx, c, request, c.rpc.PrepareRepeatables)
	if err != nil {
		return nil, err
	}
	return result, provider.CheckRepeatableResult(result)
}

func (s *serverAdapter) PrepareRepeatables(ctx context.Context, request *protocol.PrepareRepeatablesRequest) (*protocol.RepeatableResult, error) {
	if nilService(s.server.Repeatables) {
		return nil, unavailable("the repeatable migration record")
	}
	return prepareRepeatablesCall(request).serve(ctx, s, request, s.server.Repeatables.PrepareRepeatables)
}

func readRepeatableBodyCall(request *protocol.ReadRepeatableBodyRequest) sessionCall[*protocol.ReadRepeatableBodyRequest, *protocol.RepeatableBody] {
	return sessionCall[*protocol.ReadRepeatableBodyRequest, *protocol.RepeatableBody]{
		feature: provider.RepeatableRecordFeature, featureLabel: "the repeatable migration record", operation: "read a repeatable migration body",
		timeout: CallTimeout, transaction: request.GetScope().GetTransactionId(),
		validateInput:  provider.ValidateReadRepeatableBodyRequest,
		validateOutput: provider.ValidateRepeatableBodyReply,
	}
}

// ReadRepeatableBody reads the bytes the record keeps for one identity.
func (c *Client) ReadRepeatableBody(ctx context.Context, request *protocol.ReadRepeatableBodyRequest) (*protocol.RepeatableBody, error) {
	return readRepeatableBodyCall(request).call(ctx, c, request, c.rpc.ReadRepeatableBody)
}

func (s *serverAdapter) ReadRepeatableBody(ctx context.Context, request *protocol.ReadRepeatableBodyRequest) (*protocol.RepeatableBody, error) {
	if nilService(s.server.Repeatables) {
		return nil, unavailable("the repeatable migration record")
	}
	return readRepeatableBodyCall(request).serve(ctx, s, request, s.server.Repeatables.ReadRepeatableBody)
}

func mutateRepeatableCall(request *protocol.MutateRepeatableRequest) sessionCall[*protocol.MutateRepeatableRequest, *protocol.RepeatableResult] {
	return sessionCall[*protocol.MutateRepeatableRequest, *protocol.RepeatableResult]{
		feature: provider.RepeatableRecordFeature, featureLabel: "the repeatable migration record", operation: "write the repeatable migration record",
		timeout: CallTimeout, transaction: request.GetScope().GetTransactionId(),
		validateInput:  provider.ValidateMutateRepeatableRequest,
		validateOutput: provider.ValidateRepeatableResult,
		reasons:        negotiatedRepeatable,
		uncertain:      func() error { return &provider.RepeatableError{} },
	}
}

// MutateRepeatable sends one atomic write to the record. APPLIED inside a
// transaction confirms execution only; FinishTransaction confirms durability.
// A write that did not apply returns a [*provider.RepeatableError] carrying
// its outcome, and the provider's reason as PrepareRepeatables does.
func (c *Client) MutateRepeatable(ctx context.Context, request *protocol.MutateRepeatableRequest) (*protocol.RepeatableResult, error) {
	result, err := mutateRepeatableCall(request).call(ctx, c, request, c.rpc.MutateRepeatable)
	if err != nil {
		return nil, err
	}
	return result, provider.CheckRepeatableResult(result)
}

func (s *serverAdapter) MutateRepeatable(ctx context.Context, request *protocol.MutateRepeatableRequest) (*protocol.RepeatableResult, error) {
	if nilService(s.server.Repeatables) {
		return nil, unavailable("the repeatable migration record")
	}
	return mutateRepeatableCall(request).serve(ctx, s, request, s.server.Repeatables.MutateRepeatable)
}

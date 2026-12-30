package runtime

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// NormalizeValues validates a complete offline batch. Cancellation, refusal,
// transport errors, and malformed responses expose no partial result.
func (c *Client) NormalizeValues(ctx context.Context, request *protocol.NormalizeValuesRequest) (*protocol.NormalizedValues, error) {
	return callOffline(ctx, c.description, provider.CloneSharingModels(request), "normalize values", provider.ValidateValueInputs, provider.ValidateNormalizedValuesReply, c.rpc.NormalizeValues)
}

func (s *serverAdapter) NormalizeValues(ctx context.Context, request *protocol.NormalizeValuesRequest) (*protocol.NormalizedValues, error) {
	if s.server.ValueNormalizer == nil {
		return nil, status.Error(codes.Unimplemented, "normalize values is unavailable")
	}
	return serveOffline(ctx, s, request, provider.ValidateValueInputs, provider.ValidateNormalizedValuesReply, s.server.ValueNormalizer.NormalizeValues)
}

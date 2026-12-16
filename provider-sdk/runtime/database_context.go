package runtime

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// ResolveDatabaseContext obtains the provider's non-secret interpretation of an
// explicit address without opening a session. Errors exclude provider text.
// The request carries the client's address base directory, and one that names
// another is refused; see Options.AddressBaseDirectory.
func (c *Client) ResolveDatabaseContext(ctx context.Context, request *protocol.DatabaseContextRequest) (*protocol.DatabaseContext, error) {
	request = proto.CloneOf(request)
	if request != nil {
		base, err := c.withAddressBase(request.GetAddressBaseDirectory())
		if err != nil {
			return nil, err
		}
		request.AddressBaseDirectory = base
	}
	return callOffline(ctx, c.description, request, "resolve database context", provider.ValidateDatabaseContextRequest,
		provider.ValidateResolvedDatabaseContextReply, c.rpc.ResolveDatabaseContext)
}

func (s *serverAdapter) ResolveDatabaseContext(ctx context.Context, request *protocol.DatabaseContextRequest) (*protocol.DatabaseContext, error) {
	if nilService(s.server.DatabaseContexts) {
		return nil, status.Error(codes.Unimplemented, "database context resolution is unavailable")
	}
	return serveOffline(ctx, s, request, provider.ValidateDatabaseContextRequest, provider.ValidateResolvedDatabaseContextReply,
		s.server.DatabaseContexts.ResolveDatabaseContext)
}

func (c *Client) addressContext(ctx context.Context, request *protocol.OpenRequest) (*protocol.DatabaseContext, error) {
	if !provider.EngineOffers(c.description, request.GetEngine(), provider.DatabaseContextFeature) {
		return nil, nil
	}
	return c.ResolveDatabaseContext(ctx, &protocol.DatabaseContextRequest{Engine: request.GetEngine(), Address: request.GetAddress(),
		AddressBaseDirectory: request.GetAddressBaseDirectory()})
}

func (s *serverAdapter) addressContext(ctx context.Context, request *protocol.OpenRequest) (*protocol.DatabaseContext, error) {
	if !provider.EngineOffers(s.negotiated(), request.GetEngine(), provider.DatabaseContextFeature) {
		return nil, nil
	}
	return s.ResolveDatabaseContext(ctx, &protocol.DatabaseContextRequest{Engine: request.GetEngine(), Address: request.GetAddress(),
		AddressBaseDirectory: request.GetAddressBaseDirectory()})
}

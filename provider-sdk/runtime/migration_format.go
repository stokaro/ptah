package runtime

import (
	"context"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// EncodeMigration asks the provider for the body of one versioned migration
// file of a format the engine declares, offline. Both sides must list
// provider.MigrationFormatFeature and provider.MigrationSplitFeature, and the
// engine must declare the format. The input is copied before dispatch; an
// invalid reply and cancellation expose no body.
func (c *Client) EncodeMigration(ctx context.Context, request *protocol.EncodeMigrationRequest) (*protocol.EncodedMigration, error) {
	return callOffline(ctx, c.description, proto.CloneOf(request), "encode migration",
		provider.ValidateEncodeMigrationRequest, provider.ValidateEncodedMigrationReply, c.rpc.EncodeMigration)
}

func (s *serverAdapter) EncodeMigration(ctx context.Context, request *protocol.EncodeMigrationRequest) (*protocol.EncodedMigration, error) {
	if nilService(s.server.MigrationEncoder) {
		return nil, unavailable("migration encoding")
	}
	return serveOffline(ctx, s, request, provider.ValidateEncodeMigrationRequest, provider.ValidateEncodedMigrationReply, s.server.MigrationEncoder.EncodeMigration)
}

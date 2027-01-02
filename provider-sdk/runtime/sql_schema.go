package runtime

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"ptah.run/provider-sdk/internal/sqlreading"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// ReadSQLSchema reads the SQL documents of a DOCUMENT engine offline. The
// reply is validated against the request. Cancellation, refusal, transport
// errors and malformed replies return no schema. A reply with complete false is
// returned with its error diagnostics for the caller to refuse the load. A role
// of the returned schema lists each group once.
func (c *Client) ReadSQLSchema(ctx context.Context, request *protocol.ReadSQLSchemaRequest) (*protocol.SQLSchema, error) {
	result, err := callOffline(ctx, c.description, proto.CloneOf(request), "read SQL schema", provider.ValidateReadSQLSchemaRequest, provider.ValidateSQLSchemaReply, c.rpc.ReadSQLSchema)
	if err != nil {
		return nil, err
	}
	return sqlreading.WithoutRepeatedMemberships(result), nil
}

func (s *serverAdapter) ReadSQLSchema(ctx context.Context, request *protocol.ReadSQLSchemaRequest) (*protocol.SQLSchema, error) {
	if s.server.SQLSchemaReader == nil {
		return nil, status.Error(codes.Unimplemented, "SQL schema reading is unavailable")
	}
	result, err := serveOffline(ctx, s, request, provider.ValidateReadSQLSchemaRequest, provider.ValidateSQLSchemaReply, s.server.SQLSchemaReader.ReadSQLSchema)
	if err != nil {
		return nil, err
	}
	return sqlreading.WithoutRepeatedMemberships(result), nil
}

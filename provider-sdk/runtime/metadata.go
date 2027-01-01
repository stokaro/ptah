package runtime

import (
	"context"
	"crypto/rand"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func metadataClientCall[Q proto.Message, R proto.Message](ctx context.Context, c *Client, request Q, scope *protocol.MetadataScope,
	validate func(Q) error, invoke func(context.Context, Q, ...grpc.CallOption) (R, error), check func(Q, R) error, failureOutcome error) (R, error) {
	call := metadataCall(scope, validate, check)
	if failureOutcome != nil {
		call.uncertain = func() error { return failureOutcome }
	}
	return call.call(ctx, c, request, invoke)
}

func metadataCall[Q, R proto.Message](scope *protocol.MetadataScope, validate func(Q) error, check func(Q, R) error) sessionCall[Q, R] {
	return sessionCall[Q, R]{feature: provider.MetadataFeature, featureLabel: "metadata service", operation: "migration metadata",
		timeout: CallTimeout, transaction: scope.GetTransactionId(), validateInput: validate, validateOutput: check}
}

// metadataWrite is metadataCall for a write to a store: a failed call leaves
// its effect unknown, and its result may carry the provider's reason.
func metadataWrite[Q proto.Message](scope *protocol.MetadataScope, validate func(Q) error,
	check func(Q, *protocol.MetadataResult) error,
) sessionCall[Q, *protocol.MetadataResult] {
	call := metadataCall(scope, validate, check)
	call.reasons = negotiatedMetadata
	call.uncertain = func() error { return &provider.MetadataError{Kind: scope.GetKind()} }
	return call
}

func metadataServerCall[Q proto.Message, R proto.Message](ctx context.Context, s *serverAdapter, request Q, scope *protocol.MetadataScope,
	validate func(Q) error, invoke func(context.Context, Q) (R, error), check func(Q, R) error, cleanup func(context.Context) error) (R, error) {
	var zero R
	if nilService(s.server.Metadata) {
		return zero, unavailable("migration metadata")
	}
	// A rejected request must never close a reader. Only the owner call can
	// have opened or advanced it, even when the caller has canceled.
	dispatched := false
	result, err := metadataCall(scope, validate, check).serve(ctx, s, request, func(call context.Context, message Q) (R, error) {
		dispatched = true
		return invoke(call, message)
	})
	if err != nil && dispatched && cleanup != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), CallTimeout)
		defer cancel()
		if cleanupErr := cleanup(cleanupCtx); cleanupErr != nil {
			return zero, uncleanedFailure(err, "the metadata snapshot cleanup could not be confirmed")
		}
	}
	return result, err
}

// negotiatedMutation is the request check of MutateMetadata: the request
// alone, then the log entry against the negotiated description, which decides
// whether it may name a repeatable migration.
func negotiatedMutation(description *protocol.Description) func(*protocol.MutateMetadataRequest) error {
	return func(request *protocol.MutateMetadataRequest) error {
		if err := provider.ValidateMutateMetadataRequest(request); err != nil {
			return err
		}
		return provider.ValidateMigrationLogNegotiation(description, request.GetAppendLog())
	}
}

// negotiatedPage is the reply check of ReadMetadataPage: the page alone, then
// its log entries against the negotiated description.
func negotiatedPage(description *protocol.Description) func(*protocol.ReadMetadataPageRequest, *protocol.MetadataPage) error {
	return func(request *protocol.ReadMetadataPageRequest, result *protocol.MetadataPage) error {
		if err := provider.ValidateMetadataPage(request, result); err != nil {
			return err
		}
		return provider.ValidateMigrationLogNegotiation(description, result.GetLogs()...)
	}
}

func metadataReadCleanup(request *protocol.MetadataReadRequest) *protocol.MetadataReadRequest {
	return &protocol.MetadataReadRequest{Scope: proto.CloneOf(request.GetScope()), ReaderId: request.GetReaderId(), RequestId: rand.Text()}
}
func (s *serverAdapter) closeMetadataReader(ctx context.Context, request *protocol.MetadataReadRequest) error {
	fence := metadataReadCleanup(request)
	result, err := s.server.Metadata.CloseMetadataRead(s.owner(ctx), proto.CloneOf(fence))
	if err != nil {
		return err
	}
	return provider.ValidateMetadataReadResult(fence, result)
}

// PrepareMetadata validates or creates the selected store. A lost receipt is unknown and is never replayed.
// Under provider.ErrorReasonsFeature, a result other than APPLIED may carry the provider's reason, which the
// returned provider.MetadataError carries as Execute's error does.
func (c *Client) PrepareMetadata(ctx context.Context, request *protocol.PrepareMetadataRequest) (*protocol.MetadataResult, error) {
	request = proto.CloneOf(request)
	result, err := metadataWrite(request.GetScope(), provider.ValidatePrepareMetadataRequest, provider.ValidatePrepareMetadataResult).
		call(ctx, c, request, c.rpc.PrepareMetadata)
	if err != nil {
		return nil, err
	}
	return result, provider.CheckMetadataResult(result)
}
func (s *serverAdapter) PrepareMetadata(ctx context.Context, request *protocol.PrepareMetadataRequest) (*protocol.MetadataResult, error) {
	if nilService(s.server.Metadata) {
		return nil, unavailable("migration metadata")
	}
	request = proto.CloneOf(request)
	return metadataWrite(request.GetScope(), provider.ValidatePrepareMetadataRequest, provider.ValidatePrepareMetadataResult).
		serve(ctx, s, request, s.server.Metadata.PrepareMetadata)
}

// MutateMetadata performs one typed mutation. Confirmed rejection differs from an unknown outcome; neither permits transport replay.
// Its error carries the provider's reason as PrepareMetadata's does.
func (c *Client) MutateMetadata(ctx context.Context, request *protocol.MutateMetadataRequest) (*protocol.MetadataResult, error) {
	request = proto.CloneOf(request)
	result, err := metadataWrite(request.GetScope(), negotiatedMutation(c.description), provider.ValidateMutateMetadataResult).
		call(ctx, c, request, c.rpc.MutateMetadata)
	if err != nil {
		return nil, err
	}
	return result, provider.CheckMetadataResult(result)
}
func (s *serverAdapter) MutateMetadata(ctx context.Context, request *protocol.MutateMetadataRequest) (*protocol.MetadataResult, error) {
	if nilService(s.server.Metadata) {
		return nil, unavailable("migration metadata")
	}
	request = proto.CloneOf(request)
	return metadataWrite(request.GetScope(), negotiatedMutation(s.negotiated()), provider.ValidateMutateMetadataResult).
		serve(ctx, s, request, s.server.Metadata.MutateMetadata)
}

// LookupMetadataTag reads one exact label without creating storage. Missing labels remain distinct from version zero.
func (c *Client) LookupMetadataTag(ctx context.Context, request *protocol.LookupMetadataTagRequest) (*protocol.MetadataTagResult, error) {
	request = proto.CloneOf(request)
	result, err := metadataClientCall(ctx, c, request, request.GetScope(), provider.ValidateLookupMetadataTagRequest, c.rpc.LookupMetadataTag, provider.ValidateMetadataTagResult, nil)
	return result, err
}
func (s *serverAdapter) LookupMetadataTag(ctx context.Context, request *protocol.LookupMetadataTagRequest) (*protocol.MetadataTagResult, error) {
	request = proto.CloneOf(request)
	return metadataServerCall(ctx, s, request, request.GetScope(), provider.ValidateLookupMetadataTagRequest,
		func(call context.Context, message *protocol.LookupMetadataTagRequest) (*protocol.MetadataTagResult, error) {
			return s.server.Metadata.LookupMetadataTag(call, message)
		},
		provider.ValidateMetadataTagResult, nil)
}

// OpenMetadataRead opens a single-use snapshot. Uncertain opening triggers bounded close of the same handle, fencing a late open.
func (c *Client) OpenMetadataRead(ctx context.Context, request *protocol.MetadataReadRequest) (*protocol.MetadataReadResult, error) {
	request = proto.CloneOf(request)
	result, err := metadataClientCall(ctx, c, request, request.GetScope(), provider.ValidateMetadataReadRequest, c.rpc.OpenMetadataRead, provider.ValidateMetadataReadResult, provider.ErrOutcomeUnknown)
	if errors.Is(err, provider.ErrOutcomeUnknown) {
		_, cleanupErr := c.CloseMetadataRead(context.WithoutCancel(ctx), metadataReadCleanup(request))
		return nil, errors.Join(err, cleanupErr)
	}
	return result, err
}
func (s *serverAdapter) OpenMetadataRead(ctx context.Context, request *protocol.MetadataReadRequest) (*protocol.MetadataReadResult, error) {
	request = proto.CloneOf(request)
	return metadataServerCall(ctx, s, request, request.GetScope(), provider.ValidateMetadataReadRequest,
		func(call context.Context, message *protocol.MetadataReadRequest) (*protocol.MetadataReadResult, error) {
			return s.server.Metadata.OpenMetadataRead(call, message)
		},
		provider.ValidateMetadataReadResult, func(cleanup context.Context) error { return s.closeMetadataReader(cleanup, request) })
}

// ReadMetadataPage advances one bounded page without retry. A lost or malformed reply closes the snapshot and exposes no usable prefix.
func (c *Client) ReadMetadataPage(ctx context.Context, request *protocol.ReadMetadataPageRequest) (*protocol.MetadataPage, error) {
	request = proto.CloneOf(request)
	result, err := metadataClientCall(ctx, c, request, request.GetReader().GetScope(), provider.ValidateReadMetadataPageRequest, c.rpc.ReadMetadataPage, negotiatedPage(c.description), provider.ErrOutcomeUnknown)
	if errors.Is(err, provider.ErrOutcomeUnknown) {
		_, cleanupErr := c.CloseMetadataRead(context.WithoutCancel(ctx), metadataReadCleanup(request.GetReader()))
		return nil, errors.Join(err, cleanupErr)
	}
	return result, err
}
func (s *serverAdapter) ReadMetadataPage(ctx context.Context, request *protocol.ReadMetadataPageRequest) (*protocol.MetadataPage, error) {
	request = proto.CloneOf(request)
	return metadataServerCall(ctx, s, request, request.GetReader().GetScope(), provider.ValidateReadMetadataPageRequest,
		func(call context.Context, message *protocol.ReadMetadataPageRequest) (*protocol.MetadataPage, error) {
			return s.server.Metadata.ReadMetadataPage(call, message)
		},
		negotiatedPage(s.negotiated()), func(cleanup context.Context) error { return s.closeMetadataReader(cleanup, request.GetReader()) })
}

// CloseMetadataRead releases or fences the exact snapshot handle. Missing acknowledgment remains an unknown cleanup outcome.
func (c *Client) CloseMetadataRead(ctx context.Context, request *protocol.MetadataReadRequest) (*protocol.MetadataReadResult, error) {
	request = proto.CloneOf(request)
	result, err := metadataClientCall(ctx, c, request, request.GetScope(), provider.ValidateMetadataReadRequest, c.rpc.CloseMetadataRead, provider.ValidateMetadataReadResult, provider.ErrOutcomeUnknown)
	return result, err
}
func (s *serverAdapter) CloseMetadataRead(ctx context.Context, request *protocol.MetadataReadRequest) (*protocol.MetadataReadResult, error) {
	request = proto.CloneOf(request)
	return metadataServerCall(ctx, s, request, request.GetScope(), provider.ValidateMetadataReadRequest,
		func(call context.Context, message *protocol.MetadataReadRequest) (*protocol.MetadataReadResult, error) {
			return s.server.Metadata.CloseMetadataRead(call, message)
		},
		provider.ValidateMetadataReadResult, nil)
}

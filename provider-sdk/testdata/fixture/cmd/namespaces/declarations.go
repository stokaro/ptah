package main

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// retentionKind is the table setting of the base fixture, and creationKind the
// operation that would create one.
const (
	retentionKind = "example.org/fixture/retention"
	creationKind  = "example.org/fixture/retention-creation"
)

// planDeclarations has the engine plan the creation of its declared objects,
// so a host renders a whole schema through its planning and asks it to validate
// one. An engine that validates a schema itself leaves the host no common
// table, and the program plans none either: this engine holds schemas and
// views. The retention kind names the service; the program plans no object of it.
func planDeclarations(description *protocol.Description) {
	added := []string{provider.SchemaDeclarationsFeature, provider.ValidateSchemaFeature}
	description.SemanticIdentity += "-declarations"
	description.Features = append(description.Features, added...)
	engine := description.Engines[0]
	engine.Features = append(slices.DeleteFunc(engine.Features, func(feature string) bool { return feature == provider.CommonTableIdentityFeature }), added...)
	creation := proto.CloneOf(engine.ValueModels[0])
	creation.DisplayName, creation.SourceFormats = "", nil
	creation.Kind, creation.Representation = creationKind, protocol.ValueInput_OPERATION
	engine.ValueModels = append(engine.ValueModels, creation)
	engine.Declarations = []*protocol.ModelDeclarations{{Id: "retention", Kinds: []string{retentionKind}, OperationKinds: []string{creationKind}}}
}

// ValidateSchema accepts every schema the host sends.
func (*namespaces) ValidateSchema(ctx context.Context, _ *protocol.ValidateSchemaRequest) (*protocol.SchemaValidation, error) {
	return &protocol.SchemaValidation{Complete: true}, ctx.Err()
}

// PlanDeclarations refuses each declared object, since the program creates
// none.
func (*namespaces) PlanDeclarations(ctx context.Context, request *protocol.PlanDeclarationsRequest) (*protocol.PlannedDeclarations, error) {
	result := &protocol.PlannedDeclarations{Complete: true}
	for i, object := range request.GetObjects() {
		result.Diagnostics = append(result.Diagnostics, &protocol.DeclarationDiagnostic{Object: new(uint32(i)), Problem: &protocol.SchemaDiagnostic{
			Code: protocol.SchemaDiagnostic_UNSUPPORTED_FEATURE, Kind: object.GetKind(), Object: object.GetSubject().GetName().GetSource(),
			Message: "the fixture creates no declared object"}})
	}
	return result, ctx.Err()
}

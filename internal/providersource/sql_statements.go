package providersource

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"ptah.run/core/sqlext"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// Statement is a provider's claim and the source text the shared reader
// captured for it.
type Statement struct {
	Claim *protocol.SQLStatementClaim
	Text  string
	Start sqlext.Position
}

// SQLStatements captures one document's provider-owned declarations.
func SQLStatements(ctx context.Context, engine *protocol.Engine, length int, statements []Statement) (*protocol.DecodeSourceRequest, error) {
	if length < 0 {
		return nil, fmt.Errorf("a SQL document has a negative length")
	}
	document := &protocol.SourceDocument{Id: "document", Format: protocol.SourceDocument_SQL, File: "<unnamed SQL>", ByteLength: uint64(length)}
	claimed := make(map[string]bool)
	for i, statement := range statements {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		span, err := clauseSpan(statement.Start, statement.Text)
		if err != nil {
			return nil, err
		}
		for _, kind := range statement.Claim.GetModels() {
			claimed[kind] = true
		}
		document.Fragments = append(document.Fragments, &protocol.SourceFragment{Id: strconv.Itoa(i),
			SqlStatement: proto.CloneOf(statement.Claim), Selector: statement.Claim.GetSelector(), Span: span,
			Content: &protocol.SourceFragment_Sql{Sql: statement.Text}})
	}
	for _, model := range engine.GetValueModels() {
		if model.GetRepresentation() == protocol.ValueInput_DESIRED && claimed[model.GetKind()] &&
			slices.Contains(model.GetSourceFormats(), protocol.SourceDocument_SQL) {
			document.Models = append(document.Models, proto.CloneOf(model))
		}
	}
	request := sourceRequest(engine, document)
	if err := provider.ValidateSourceDocuments(engine.GetId(), request.GetDocuments()); err != nil {
		return nil, err
	}
	return request, nil
}

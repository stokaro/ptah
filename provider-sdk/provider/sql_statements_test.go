package provider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func sqlStatementExchange() (*protocol.Description, *protocol.DecodeSourceRequest, *protocol.DecodedSource) {
	description, request, result := sourceExchange()
	description.Features = append(description.Features, provider.SQLStatementsFeature)
	engine := description.GetEngines()[0]
	engine.Features = append(engine.Features, provider.SQLStatementsFeature)
	engine.YamlSourceKeys = nil
	model := engine.ValueModels[0]
	model.SourceFormats = []protocol.SourceDocument_Format{protocol.SourceDocument_SQL}
	claim := &protocol.SQLStatementClaim{Words: []string{"CREATE", "TOPIC"}, Selector: "topic", Models: []string{model.GetKind()}}
	engine.SqlSchema = &protocol.SQLSchemaDeclaration{Mode: protocol.SQLSchemaDeclaration_FRAGMENTS, Statements: []*protocol.SQLStatementClaim{claim}}
	document := request.Documents[0]
	const text = "create /* owner /* nested */ note */ topic events"
	document.Format, document.File, document.Bindings = protocol.SourceDocument_SQL, "schema.sql", nil
	document.Models, document.ByteLength = []*protocol.ValueModel{proto.CloneOf(model)}, uint64(len(text))
	document.Fragments[0] = &protocol.SourceFragment{Id: "topic", Selector: "topic", SqlStatement: proto.CloneOf(claim),
		Content: &protocol.SourceFragment_Sql{Sql: text}, Span: &protocol.SourceSpan{
			Start: &protocol.SourcePosition{Line: 1, Column: 1},
			End:   &protocol.SourcePosition{ByteOffset: uint64(len(text)), Line: 1, Column: uint32(len(text) + 1)},
		}}
	reply := result.Documents[0]
	reply.Fragments[0].Id = "topic"
	reply.Coverage.Kinds[0].Model = proto.CloneOf(model)
	value := reply.Fragments[0].Values[0]
	value.Placement = protocol.SourceModelValue_NATIVE_OBJECT
	value.Source.FragmentId = "topic"
	value.Value.Value.Owner.Kind = model.GetKind()
	value.Value.NormalizedOwner.Kind = model.GetKind()
	reply.Coverage.Subjects[0].Subject.Kind = model.GetKind()
	reply.Coverage.Subjects[0].NormalizedSubject.Kind = model.GetKind()
	return description, request, result
}

func TestSQLStatementClauses_Negotiation(t *testing.T) {
	c := qt.New(t)
	description, request, result := sqlStatementExchange()
	c.Assert(provider.ValidateDescription(description, nil), qt.IsNil)
	c.Assert(provider.ValidateDecodedSource(description, request, result), qt.IsNil)

	older := provider.NegotiatedDescription(description, withoutFeature(provider.TwoWayFeatures(), provider.SQLStatementsFeature))
	c.Assert(older.GetEngines()[0].GetSqlSchema().GetStatements(), qt.HasLen, 0)
	c.Assert(provider.ValidateDescription(older, nil), qt.IsNil)
	c.Assert(provider.ValidateSourceRequest(older, request), qt.ErrorIs, provider.ErrProtocol)
}

func TestSQLStatementClauses_RefusesOutOfScopeData(t *testing.T) {
	for _, test := range []struct {
		name   string
		reason string
		mutate func(*protocol.Description, *protocol.DecodeSourceRequest, *protocol.DecodedSource)
	}{
		{"changed claim", "changed its negotiated claim", func(_ *protocol.Description, r *protocol.DecodeSourceRequest, _ *protocol.DecodedSource) {
			r.Documents[0].Fragments[0].SqlStatement.Words[1] = "TABLE"
		}},
		{"missing claim", "missing its negotiated statement claim", func(_ *protocol.Description, r *protocol.DecodeSourceRequest, _ *protocol.DecodedSource) {
			r.Documents[0].Fragments[0].SqlStatement = nil
		}},
		{"unrelated text", "does not open with its claim", func(_ *protocol.Description, r *protocol.DecodeSourceRequest, _ *protocol.DecodedSource) {
			r.Documents[0].Fragments[0].Content = &protocol.SourceFragment_Sql{Sql: "create /* owner /* nested */ note */ table events"}
		}},
		{"wrong placement", "must be a standalone object", func(_ *protocol.Description, _ *protocol.DecodeSourceRequest, r *protocol.DecodedSource) {
			r.Documents[0].Fragments[0].Values[0].Placement = protocol.SourceModelValue_FACET
		}},
		{"missing object", "has no object", func(_ *protocol.Description, _ *protocol.DecodeSourceRequest, r *protocol.DecodedSource) {
			r.Documents[0].Fragments[0].Values = nil
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			description, request, result := sqlStatementExchange()
			c.Assert(provider.ValidateDescription(description, nil), qt.IsNil)
			c.Assert(provider.ValidateDecodedSource(description, request, result), qt.IsNil)
			test.mutate(description, request, result)

			err := provider.ValidateDecodedSource(description, request, result)
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, ".*"+test.reason+".*")
		})
	}
}

func TestSQLStatementClauses_RefusesOverlappingPrefixes(t *testing.T) {
	c := qt.New(t)
	description, _, _ := sqlStatementExchange()
	grammar := description.Engines[0].SqlSchema
	other := proto.CloneOf(grammar.Statements[0])
	other.Words, other.Selector = []string{"CREATE", "TOPIC", "IF"}, "guarded-topic"
	grammar.Statements = append(grammar.Statements, other)

	c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches, ".*overlapping SQL statement claims.*")
}

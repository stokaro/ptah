package provider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// nesting is the query dialect of an engine that states whether its block
// comments nest.
func nesting(nested bool) *protocol.QueryDialect {
	return &protocol.QueryDialect{Lexical: &protocol.QueryLexical{NestedComments: nested}}
}

// reading is the query dialect of an engine that states lexical.
func reading(lexical *protocol.QueryLexical) *protocol.QueryDialect {
	return &protocol.QueryDialect{Lexical: lexical}
}

// The host matches a claim against its lexer's tokens, so the claim of a
// clause or a statement is found behind whatever the lexer skips. A block
// comment follows the nesting rule the engine states, and an engine that
// states none may have either reading.
func TestClaimedWordsBehindComments_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		dialect *protocol.QueryDialect
		text    string
	}{
		{name: "a block comment", text: "create /* a */ topic events"},
		{name: "a line comment", text: "create -- a\ntopic events"},
		{name: "a line comment a carriage return ends", text: "create -- a\rtopic events"},
		{name: "a hash comment", text: "create # a\n topic events"},
		{name: "a comment that touches both words", text: "create/**/topic events"},
		{name: "a comment in front of the first word", text: "/* a */ create topic events"},
		{name: "white space outside ASCII", text: "create\u00a0topic events"},
		{name: "a comment that is not nested", text: "create /* a /* b */ topic events"},
		{name: "a comment that is nested", text: "create /* a /* b */ c */ topic events"},
		{name: "a comment that reopens at once", text: "create /* a /*/ b */ c */ topic events"},
		{name: "an engine without nesting", dialect: nesting(false), text: "create /* a /* b */ topic events"},
		{name: "an engine with nesting", dialect: nesting(true), text: "create /* a /* b */ c */ topic events"},
		{name: "a comment the engine opens with #", dialect: reading(&protocol.QueryLexical{LineComments: []string{"#"}}), text: "create # a\n topic events"},
		{name: "a comment the engine opens with //", dialect: reading(&protocol.QueryLexical{LineComments: []string{"#", "//"}}), text: "create // a\n topic events"},
		{name: "a line comment a line feed alone ends", dialect: reading(&protocol.QueryLexical{LineCommentsEndAtLineFeed: true}), text: "create -- a\rtable\ntopic events"},
		{name: "white space the engine lists", dialect: reading(&protocol.QueryLexical{Whitespace: "\u200b"}), text: "create\u200btopic events"},
		{name: "a name character after the last word of an engine without the rule", dialect: nesting(false), text: "create topic$ events"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			description, request := claimedStatement(test.dialect, test.text)
			c.Assert(provider.ValidateSourceRequest(description, request), qt.IsNil)
			c.Assert(provider.SQLTableClauseClaim(claimedClause(test.dialect), test.text), qt.IsNotNil)
		})
	}
}

func TestClaimedWordsBehindComments_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		dialect *protocol.QueryDialect
		text    string
	}{
		{name: "another word behind the comment", text: "create /* topic */ table events"},
		{name: "a comment nothing closes", text: "create /* a topic events"},
		{name: "a line comment that holds the rest", text: "create -- topic events"},
		{name: "a word that goes on", text: "create /* a */ topics events"},
		{name: "a nested comment on an engine without nesting", dialect: nesting(false), text: "create /* a /* b */ c */ topic events"},
		{name: "a comment left open on an engine with nesting", dialect: nesting(true), text: "create /* a /* b */ topic events"},
		{name: "a hash on an engine with lexical rules", dialect: nesting(false), text: "create # a\n topic events"},
		{name: "a line comment a line feed alone ends", dialect: reading(&protocol.QueryLexical{LineCommentsEndAtLineFeed: true}), text: "create -- a\rtopic events"},
		{name: "white space the engine leaves out", dialect: reading(&protocol.QueryLexical{Whitespace: "\u200b"}), text: "create\u1680topic events"},
		{name: "U+00A0 where it is a name character", dialect: reading(&protocol.QueryLexical{NonAsciiNames: true}), text: "create\u00a0topic events"},
		{name: "a word that goes on outside ASCII", dialect: reading(&protocol.QueryLexical{NonAsciiNames: true}), text: "create topic\u00e9 events"},
		{name: "a word that goes on with a dollar sign", dialect: reading(&protocol.QueryLexical{DollarNames: true}), text: "create topic$ events"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			description, request := claimedStatement(test.dialect, test.text)
			err := provider.ValidateSourceRequest(description, request)
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, ".*SQL statement fragment does not open with its claim's words")
			c.Assert(provider.SQLTableClauseClaim(claimedClause(test.dialect), test.text), qt.IsNil)
		})
	}
}

// claimedStatement is a request for a CREATE TOPIC statement of text, on an
// engine of dialect.
func claimedStatement(dialect *protocol.QueryDialect, text string) (*protocol.Description, *protocol.DecodeSourceRequest) {
	description, request, _ := sqlStatementExchange()
	description.Engines[0].QueryDialect = proto.CloneOf(dialect)
	document := request.Documents[0]
	document.ByteLength = uint64(len(text))
	fragment := document.Fragments[0]
	fragment.Content = &protocol.SourceFragment_Sql{Sql: text}
	end := &protocol.SourcePosition{Line: 1, Column: 1}
	for range len(text) {
		end.ByteOffset++
		end.Column++
	}
	fragment.Span.End = end
	return description, request
}

// claimedClause is an engine of dialect that claims a table clause with the
// words of the statement above.
func claimedClause(dialect *protocol.QueryDialect) *protocol.Engine {
	return &protocol.Engine{QueryDialect: dialect, SqlSchema: &protocol.SQLSchemaDeclaration{
		TableClauses: []*protocol.SQLTableClause{{Words: []string{"CREATE", "TOPIC"}, Selector: "topic"}}}}
}

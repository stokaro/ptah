package provider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// lexicalTextDescription is a lexical description whose engine also states text
// rules, with QueryLexicalTextFeature listed by the provider and the engine.
func lexicalTextDescription(lexical *protocol.QueryLexical) *protocol.Description {
	description := lexicalDescription(lexical)
	description.Features = append(description.Features, provider.QueryLexicalTextFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.QueryLexicalTextFeature)
	return description
}

// mysqlText, clickHouseText and oracleText state every rule that the built-in
// descriptor of the engine does and that the base features hold.
func mysqlText() *protocol.QueryLexical {
	return &protocol.QueryLexical{BackslashEscapes: true, DashCommentNeedsSpace: true, ExecutableComments: "bang", LineComments: []string{"#"},
		LineCommentsEndAtLineFeed: true, DollarNames: true, DigitLeadingNames: true, NonAsciiNames: true}
}

func clickHouseText() *protocol.QueryLexical {
	return &protocol.QueryLexical{BackslashEscapes: true, NestedComments: true, LineComments: []string{"#", "//"}, LineCommentsEndAtLineFeed: true,
		UnicodeQuotes: true, ControlAndHexEscapes: true, Whitespace: "\u0085\u00a0\u180e\u200b\ufeff"}
}

func oracleText() *protocol.QueryLexical {
	return &protocol.QueryLexical{AlternativeQuoting: true, DollarNames: true}
}

func TestQueryLexicalText_HappyPath(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		lexical *protocol.QueryLexical
	}{
		{name: "a MySQL-family engine", lexical: mysqlText()},
		{name: "a ClickHouse-family engine", lexical: clickHouseText()},
		{name: "an Oracle-family engine", lexical: oracleText()},
		{name: "a comment marker beside names that begin with #", lexical: &protocol.QueryLexical{HashNames: true, LineComments: []string{"//"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(provider.ValidateDescription(lexicalTextDescription(test.lexical), nil), qt.IsNil)
			negotiated := provider.NegotiatedDescription(lexicalTextDescription(test.lexical), provider.TwoWayFeatures())
			c.Assert(proto.Equal(negotiated.Engines[0].GetQueryDialect().GetLexical(), test.lexical), qt.IsTrue)
			c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.QueryLexicalTextFeature)
			c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
		})
	}
	// A host of contract 26.9 receives the rules its SDK knows and none of the
	// others, and the description it receives is valid.
	t.Run("a host that does not list the feature receives the other rules", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(lexicalTextDescription(mysqlText()), withoutFeature(provider.TwoWayFeatures(), provider.QueryLexicalTextFeature))
		want := &protocol.QueryLexical{BackslashEscapes: true, DashCommentNeedsSpace: true, ExecutableComments: "bang"}
		c.Assert(proto.Equal(negotiated.Engines[0].GetQueryDialect().GetLexical(), want), qt.IsTrue)
		c.Assert(negotiated.Engines[0].Features, qt.Contains, provider.QueryLexicalFeature)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.QueryLexicalTextFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	t.Run("a host that does not list the lexical rules receives no text rule", func(t *testing.T) {
		c := qt.New(t)
		negotiated := provider.NegotiatedDescription(lexicalTextDescription(oracleText()), withoutFeature(provider.TwoWayFeatures(), provider.QueryLexicalFeature))
		c.Assert(negotiated.Engines[0].GetQueryDialect().GetLexical(), qt.IsNil)
		c.Assert(negotiated.Engines[0].Features, qt.Not(qt.Contains), provider.QueryLexicalTextFeature)
		c.Assert(provider.ValidateDescription(negotiated, nil), qt.IsNil)
	})
	t.Run("the SDK speaks at least contract 26.10", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.TwoWayFeatures(), qt.Contains, provider.QueryLexicalTextFeature)
		c.Assert(provider.CheckContract(provider.Contract(), &protocol.ContractVersion{Major: 26, Minor: 10}), qt.IsNil)
	})
}

func TestQueryLexicalText_FailurePath(t *testing.T) {
	t.Parallel()
	t.Run("the engine's feature without the provider's", func(t *testing.T) {
		c := qt.New(t)
		description := lexicalTextDescription(mysqlText())
		description.Features = withoutFeature(description.Features, provider.QueryLexicalTextFeature)
		c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches, `.*engine query\.lexical-text requires the provider's`)
	})
	t.Run("the feature without a text rule", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(provider.ValidateDescription(lexicalTextDescription(postgresLexical()), nil), qt.ErrorMatches,
			`.*engine rows states a text rule exactly when it lists query\.lexical-text`)
	})
	for _, test := range []struct {
		name    string
		lexical *protocol.QueryLexical
		want    string
	}{
		{name: "an empty comment marker", lexical: &protocol.QueryLexical{LineComments: []string{""}}, want: `.*lists an empty, spaced or repeated line comment marker.*`},
		{name: "a comment marker with a space", lexical: &protocol.QueryLexical{LineComments: []string{"# "}}, want: `.*lists an empty, spaced or repeated line comment marker.*`},
		{name: "the standard comment marker", lexical: &protocol.QueryLexical{LineComments: []string{"--"}}, want: `.*or the standard --`},
		{name: "a comment marker twice", lexical: &protocol.QueryLexical{LineComments: []string{"#", "//", "#"}}, want: `.*lists an empty, spaced or repeated line comment marker.*`},
		{name: "ASCII white space", lexical: &protocol.QueryLexical{Whitespace: "\u00a0\t"}, want: `.*lists white space that is not a character outside ASCII, or lists one twice`},
		{name: "a white space character twice", lexical: &protocol.QueryLexical{Whitespace: "\u00a0\u3000\u00a0"}, want: `.*or lists one twice`},
		{name: "ClickHouse escapes without backslash escapes", lexical: &protocol.QueryLexical{ControlAndHexEscapes: true},
			want: `.*engine rows states lexical rules that contradict each other: control_and_hex_escapes without backslash_escapes`},
		{name: "a comment that # opens beside names that begin with it", lexical: &protocol.QueryLexical{HashNames: true, LineComments: []string{"#"}},
			want: `.*contradict each other: hash_names and a line comment that # opens`},
		{name: "names outside ASCII beside white space outside it", lexical: &protocol.QueryLexical{NonAsciiNames: true, Whitespace: "\u00a0"},
			want: `.*contradict each other: non_ascii_names and whitespace`},
		{name: "names outside ASCII beside quotes outside it", lexical: &protocol.QueryLexical{NonAsciiNames: true, UnicodeQuotes: true},
			want: `.*contradict each other: non_ascii_names and unicode_quotes`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(provider.ValidateDescription(lexicalTextDescription(test.lexical), nil), qt.ErrorMatches, test.want)
		})
	}
	for _, test := range []struct {
		name    string
		lexical *protocol.QueryLexical
		want    string
	}{
		{name: "heredocs", lexical: &protocol.QueryLexical{DollarNames: true, HeredocDollarTags: true}, want: `.*contradict each other: dollar_names and heredoc_dollar_tags`},
		{name: "parameters", lexical: &protocol.QueryLexical{DollarNames: true, DollarParameters: true}, want: `.*contradict each other: dollar_names and dollar_parameters`},
	} {
		t.Run("names with a dollar sign beside "+test.name, func(t *testing.T) {
			c := qt.New(t)
			description := lexicalTextDescription(test.lexical)
			description.Features = append(description.Features, provider.QueryLexicalDollarsFeature)
			description.Engines[0].Features = append(description.Engines[0].Features, provider.QueryLexicalDollarsFeature)
			c.Assert(provider.ValidateDescription(description, nil), qt.ErrorMatches, test.want)
		})
	}
}

// baseRules are the rules of contract 25.34, which query.lexical alone allows.
// A rule a later minor adds belongs to a feature of its own, because a host of
// contract 25.34 drops a field it does not know.
var baseRules = []protoreflect.Name{"backslash_escapes", "escape_strings", "continued_strings", "unicode_strings", "nested_comments",
	"dash_comment_needs_space", "executable_comments", "bracket_identifiers", "hash_names"}

// stating returns lexical rules that state field alone.
func stating(field protoreflect.FieldDescriptor) *protocol.QueryLexical {
	values := map[protoreflect.Kind]protoreflect.Value{protoreflect.BoolKind: protoreflect.ValueOfBool(true), protoreflect.StringKind: protoreflect.ValueOfString("\u3000")}
	stated := (&protocol.QueryLexical{}).ProtoReflect()
	value := values[field.Kind()]
	if field.IsList() {
		list := stated.NewField(field).List()
		list.Append(protoreflect.ValueOfString("#"))
		value = protoreflect.ValueOfList(list)
	}
	stated.Set(field, value)
	return stated.Interface().(*protocol.QueryLexical)
}

// An engine states each rule beyond the base ones only under a feature that
// adds it, and a host that lists query.lexical alone receives none of them. The
// test reads the message, so a field added without a feature fails it.
func TestQueryLexicalRulesBeyondTheBaseNeedAFeature(t *testing.T) {
	fields := (&protocol.QueryLexical{}).ProtoReflect().Descriptor().Fields()
	later := make(map[string]protoreflect.FieldDescriptor)
	for i := range fields.Len() {
		later[string(fields.Get(i).Name())] = fields.Get(i)
	}
	for _, name := range baseRules {
		delete(later, string(name))
	}
	c := qt.New(t)
	c.Assert(later, qt.HasLen, 12)
	for name, field := range later {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(provider.ValidateDescription(lexicalDescription(stating(field)), nil), qt.ErrorMatches, `.*engine rows states .* exactly when it lists query\.lexical-.*`)
			negotiated := provider.NegotiatedDescription(lexicalDescription(stating(field)), []string{provider.QueryDialectFeature, provider.QueryLexicalFeature})
			c.Assert(proto.Size(negotiated.Engines[0].GetQueryDialect().GetLexical()), qt.Equals, 0)
		})
	}
}

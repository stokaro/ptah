package provider

import (
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"google.golang.org/protobuf/reflect/protoreflect"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// QueryLexicalFeature has an engine state, in QueryDialect.lexical, the rules
// the host's shared SQL lexer reads its text with where they differ from the
// SQL standard: escape strings, continued and Unicode strings, nested block
// comments and the others of a dialect descriptor's lexical section. A host
// that does not list it reads a provider engine's text by the standard's
// rules alone, as a host of contract 25.33 does. It is a two-way feature: the
// provider lists it, and so does each engine that states the rules. An engine
// that lists ScanSQLFeature states none, since its scanner reads the text in
// place of the shared lexer. Contract 25.34.
const QueryLexicalFeature = "query.lexical"

// QueryLexicalDollarsFeature has an engine state, beside its other lexical
// rules, how a dollar sign opens text: QueryLexical.heredoc_dollar_tags, a
// ClickHouse heredoc whose tag may begin with a digit and which a tag never
// closed does not open, and QueryLexical.dollar_parameters, a positional
// parameter such as $1 that ends with its digits, so a dollar quote may open
// right after it. A host that does not list it reads a dollar-quoted string's
// tag by the PostgreSQL family's rule and $1$b$ as one name, as a host of
// contract 26.0 does, so an engine whose text depends on either rule requires
// contract 26.1 as its minimum. It is a two-way feature: the provider lists
// it, and so does each engine that states either rule, beside
// QueryLexicalFeature. Contract 26.1.
const QueryLexicalDollarsFeature = "query.lexical-dollars"

// QueryLexicalIdentifierEscapesFeature has an engine state, beside its other
// lexical rules, QueryLexical.identifier_backslash_escapes: a backslash
// escapes the next character inside a quoted identifier, as ClickHouse reads
// one. The host then doubles a backslash in every name it quotes for the
// engine, and reads an escaped quote character inside a quoted name. A host
// that does not list it writes a backslash in a quoted name as itself, so a
// name holding one reaches such an engine as another name, and an engine
// whose names depend on the rule requires contract 26.4 as its minimum. It is
// a two-way feature: the provider lists it, and so does each engine that
// states the rule, beside QueryLexicalFeature. Contract 26.4.
const QueryLexicalIdentifierEscapesFeature = "query.lexical-identifier-escapes"

// QueryLexicalTextFeature has an engine state, beside its other lexical rules,
// how its text spells comments, names, quotes, white space and escapes where
// the shared lexer reads them another way: the comment markers beside --
// (line_comments), a line comment that a line feed alone ends
// (line_comments_end_at_line_feed), Oracle's alternative quoting
// (alternative_quoting), the quotes U+2018 and U+201C (unicode_quotes),
// ClickHouse's string escapes (control_and_hex_escapes), its white space
// outside ASCII (whitespace), and names that hold a dollar sign
// (dollar_names), begin with a digit (digit_leading_names) or hold any
// character outside ASCII (non_ascii_names). A host that does not list it reads
// the text without these rules, as a host of contract 26.9 does. It can refuse a
// file the engine accepts, and it can misread one without an error, such as one
// that holds a carriage return in a -- comment, and plan to drop the table it
// lost. So an engine whose files depend on one of the rules sets its minimum
// contract to 26.10. It is a two-way feature: the provider lists it, and so does
// each engine that states one of the rules, beside QueryLexicalFeature.
// Contract 26.10.
const QueryLexicalTextFeature = "query.lexical-text"

// lexicalAddition is a feature that adds rules to QueryLexical. An engine that
// lists the feature states one of its fields, and a host that does not list
// it receives none of them, so both checks read this one list.
type lexicalAddition struct {
	feature string
	// rule names a rule of the feature in a refusal.
	rule   string
	fields []protoreflect.Name
}

func lexicalAdditions() []lexicalAddition {
	return []lexicalAddition{
		{feature: QueryLexicalDollarsFeature, rule: "a dollar rule", fields: []protoreflect.Name{"heredoc_dollar_tags", "dollar_parameters"}},
		{feature: QueryLexicalIdentifierEscapesFeature, rule: "identifier backslash escapes", fields: []protoreflect.Name{"identifier_backslash_escapes"}},
		{feature: QueryLexicalTextFeature, rule: "a text rule", fields: []protoreflect.Name{"line_comments", "line_comments_end_at_line_feed",
			"alternative_quoting", "unicode_quotes", "control_and_hex_escapes", "whitespace", "dollar_names", "digit_leading_names", "non_ascii_names"}},
	}
}

// states reports whether lexical states a rule of the feature. Rules that are
// not stated at all state none.
func (a lexicalAddition) states(lexical *protocol.QueryLexical) bool {
	message := lexical.ProtoReflect()
	fields := message.Descriptor().Fields()
	return slices.ContainsFunc(a.fields, func(name protoreflect.Name) bool { return message.Has(fields.ByName(name)) })
}

// remove clears the rules of the feature.
func (a lexicalAddition) remove(lexical *protocol.QueryLexical) {
	message := lexical.ProtoReflect()
	for _, name := range a.fields {
		message.Clear(message.Descriptor().Fields().ByName(name))
	}
}

// validateQueryLexical checks an engine's lexical rules: the engine states
// them exactly when it lists QueryLexicalFeature, the provider lists the
// feature too, an engine that scans its own SQL states none, and the
// executable comment style is a word. The SDK does not own that style's
// vocabulary: the host refuses one it does not know. The rules a later feature
// adds are stated exactly when the engine lists that feature, and the provider
// lists it too.
func validateQueryLexical(description *protocol.Description, engine *protocol.Engine) error {
	listed := slices.Contains(engine.GetFeatures(), QueryLexicalFeature)
	lexical := engine.GetQueryDialect().GetLexical()
	switch {
	case listed && !slices.Contains(description.GetFeatures(), QueryLexicalFeature):
		return fmt.Errorf("%w: engine %s requires the provider's", ErrProtocol, QueryLexicalFeature)
	case listed != (lexical != nil):
		return fmt.Errorf("%w: engine %s states lexical rules exactly when it lists %s", ErrProtocol, engine.GetId(), QueryLexicalFeature)
	case listed && slices.Contains(engine.GetFeatures(), ScanSQLFeature):
		return fmt.Errorf("%w: engine %s scans its own SQL and states no lexical rules", ErrProtocol, engine.GetId())
	case lexical.GetExecutableComments() != "" && !queryWord(lexical.GetExecutableComments()):
		return fmt.Errorf("%w: the executable comment style of engine %s is not a word", ErrProtocol, engine.GetId())
	}
	for _, addition := range lexicalAdditions() {
		listed := slices.Contains(engine.GetFeatures(), addition.feature)
		switch {
		case listed && !slices.Contains(description.GetFeatures(), addition.feature):
			return fmt.Errorf("%w: engine %s requires the provider's", ErrProtocol, addition.feature)
		case listed != addition.states(lexical):
			return fmt.Errorf("%w: engine %s states %s exactly when it lists %s", ErrProtocol, engine.GetId(), addition.rule, addition.feature)
		}
	}
	return validateLexicalText(engine.GetId(), lexical)
}

// validateLexicalText checks the shape of the rules of QueryLexicalTextFeature
// and refuses two rules that read the same characters in different ways, since
// the lexer would drop one of them without a word.
func validateLexicalText(engine string, lexical *protocol.QueryLexical) error {
	markers := lexical.GetLineComments()
	for i, marker := range markers {
		if !queryWord(marker) || marker == "--" || slices.Contains(markers[:i], marker) {
			return fmt.Errorf("%w: engine %s lists an empty, spaced or repeated line comment marker, or the standard --", ErrProtocol, engine)
		}
	}
	for i, r := range lexical.GetWhitespace() {
		if r <= unicode.MaxASCII || r == utf8.RuneError || strings.ContainsRune(lexical.GetWhitespace()[:i], r) {
			return fmt.Errorf("%w: engine %s lists white space that is not a character outside ASCII, or lists one twice", ErrProtocol, engine)
		}
	}
	hashComment := slices.ContainsFunc(markers, func(marker string) bool { return strings.HasPrefix(marker, "#") })
	for _, conflict := range []struct {
		stated bool
		rules  string
	}{
		{lexical.GetControlAndHexEscapes() && !lexical.GetBackslashEscapes(), "control_and_hex_escapes without backslash_escapes"},
		{lexical.GetHashNames() && hashComment, "hash_names and a line comment that # opens"},
		{lexical.GetDollarNames() && lexical.GetHeredocDollarTags(), "dollar_names and heredoc_dollar_tags"},
		{lexical.GetDollarNames() && lexical.GetDollarParameters(), "dollar_names and dollar_parameters"},
		{lexical.GetNonAsciiNames() && lexical.GetWhitespace() != "", "non_ascii_names and whitespace"},
		{lexical.GetNonAsciiNames() && lexical.GetUnicodeQuotes(), "non_ascii_names and unicode_quotes"},
	} {
		if conflict.stated {
			return fmt.Errorf("%w: engine %s states lexical rules that contradict each other: %s", ErrProtocol, engine, conflict.rules)
		}
	}
	return nil
}

// negotiateQueryLexical removes an engine's lexical rules unless the host
// lists QueryLexicalFeature, and the feature from an engine left without
// them, as one whose query dialect the host did not ask for is. It removes
// the rules a later feature adds unless the host lists that feature too, and
// the feature from an engine left without them.
func negotiateQueryLexical(engine *protocol.Engine, hostFeatures []string) {
	if engine.GetQueryDialect() != nil && !slices.Contains(hostFeatures, QueryLexicalFeature) {
		engine.QueryDialect.Lexical = nil
	}
	lexical := engine.GetQueryDialect().GetLexical()
	for _, addition := range lexicalAdditions() {
		if lexical != nil && !slices.Contains(hostFeatures, addition.feature) {
			addition.remove(lexical)
		}
		if !addition.states(lexical) {
			engine.Features = slices.DeleteFunc(engine.Features, func(feature string) bool { return feature == addition.feature })
		}
	}
	if lexical == nil {
		engine.Features = slices.DeleteFunc(engine.Features, func(feature string) bool { return feature == QueryLexicalFeature })
	}
}

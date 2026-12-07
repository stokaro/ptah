package provider

import (
	"fmt"
	"slices"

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

// validateQueryLexical checks an engine's lexical rules: the engine states
// them exactly when it lists QueryLexicalFeature, the provider lists the
// feature too, an engine that scans its own SQL states none, and the
// executable comment style is a word. The SDK does not own that style's
// vocabulary: the host refuses one it does not know.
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
	if err := validateQueryLexicalDollars(description, engine); err != nil {
		return err
	}
	return validateQueryLexicalIdentifierEscapes(description, engine)
}

// validateQueryLexicalDollars checks an engine's dollar rules: the engine
// states one exactly when it lists QueryLexicalDollarsFeature, and the
// provider lists the feature too.
func validateQueryLexicalDollars(description *protocol.Description, engine *protocol.Engine) error {
	listed := slices.Contains(engine.GetFeatures(), QueryLexicalDollarsFeature)
	lexical := engine.GetQueryDialect().GetLexical()
	switch {
	case listed && !slices.Contains(description.GetFeatures(), QueryLexicalDollarsFeature):
		return fmt.Errorf("%w: engine %s requires the provider's", ErrProtocol, QueryLexicalDollarsFeature)
	case listed != (lexical.GetHeredocDollarTags() || lexical.GetDollarParameters()):
		return fmt.Errorf("%w: engine %s states a dollar rule exactly when it lists %s", ErrProtocol, engine.GetId(), QueryLexicalDollarsFeature)
	}
	return nil
}

// validateQueryLexicalIdentifierEscapes checks an engine's identifier escape
// rule: the engine states it exactly when it lists
// QueryLexicalIdentifierEscapesFeature, and the provider lists the feature
// too.
func validateQueryLexicalIdentifierEscapes(description *protocol.Description, engine *protocol.Engine) error {
	listed := slices.Contains(engine.GetFeatures(), QueryLexicalIdentifierEscapesFeature)
	switch {
	case listed && !slices.Contains(description.GetFeatures(), QueryLexicalIdentifierEscapesFeature):
		return fmt.Errorf("%w: engine %s requires the provider's", ErrProtocol, QueryLexicalIdentifierEscapesFeature)
	case listed != engine.GetQueryDialect().GetLexical().GetIdentifierBackslashEscapes():
		return fmt.Errorf("%w: engine %s states identifier backslash escapes exactly when it lists %s",
			ErrProtocol, engine.GetId(), QueryLexicalIdentifierEscapesFeature)
	}
	return nil
}

// negotiateQueryLexical removes an engine's lexical rules unless the host
// lists QueryLexicalFeature, and the feature from an engine left without
// them, as one whose query dialect the host did not ask for is.
//
// It removes the dollar rules unless the host lists QueryLexicalDollarsFeature,
// and that feature from an engine left without them, and the identifier
// escape rule and its feature the same way under
// QueryLexicalIdentifierEscapesFeature.
func negotiateQueryLexical(engine *protocol.Engine, hostFeatures []string) {
	if engine.GetQueryDialect() != nil && !slices.Contains(hostFeatures, QueryLexicalFeature) {
		engine.QueryDialect.Lexical = nil
	}
	if lexical := engine.GetQueryDialect().GetLexical(); lexical != nil && !slices.Contains(hostFeatures, QueryLexicalDollarsFeature) {
		lexical.HeredocDollarTags, lexical.DollarParameters = false, false
	}
	if lexical := engine.GetQueryDialect().GetLexical(); lexical != nil && !slices.Contains(hostFeatures, QueryLexicalIdentifierEscapesFeature) {
		lexical.IdentifierBackslashEscapes = false
	}
	if lexical := engine.GetQueryDialect().GetLexical(); !lexical.GetHeredocDollarTags() && !lexical.GetDollarParameters() {
		engine.Features = slices.DeleteFunc(engine.Features, func(feature string) bool { return feature == QueryLexicalDollarsFeature })
	}
	if !engine.GetQueryDialect().GetLexical().GetIdentifierBackslashEscapes() {
		engine.Features = slices.DeleteFunc(engine.Features, func(feature string) bool { return feature == QueryLexicalIdentifierEscapesFeature })
	}
	if engine.GetQueryDialect().GetLexical() == nil {
		engine.Features = slices.DeleteFunc(engine.Features, func(feature string) bool { return feature == QueryLexicalFeature })
	}
}

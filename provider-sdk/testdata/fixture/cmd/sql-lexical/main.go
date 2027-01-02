// Package main runs the fixture with the lexical rules of contract 25.34: the
// fixture engine reads its SQL documents with the shared grammar (the
// FRAGMENTS mode) and states, in the data fixture's query dialect, the rules
// of a PostgreSQL-family engine: escape strings, continued and Unicode
// strings and nested block comments. With FIXTURE_LEXICAL=none it declares
// the same query dialect without the rules, as a provider of contract 25.33
// does. With FIXTURE_LEXICAL=clickhouse it states a ClickHouse-family
// engine's rules, backslash escapes and heredoc dollar tags, under
// query.lexical-dollars of contract 26.1, and with
// FIXTURE_LEXICAL=dollar-parameters a PostgreSQL-family engine's rules with a
// $1 that ends with its digits. With FIXTURE_LEXICAL=backslash-names the
// engine quotes its names with backticks and states that a backslash escapes
// the next character inside one, under query.lexical-identifier-escapes of
// contract 26.4, as ClickHouse reads a name; with FIXTURE_LEXICAL=literal-names
// it quotes them with backticks and reads a backslash in one as itself, as
// MySQL does. With FIXTURE_LEXICAL=mysql-text, clickhouse-text or oracle-text
// it states every lexical rule of the built-in dialect, under
// query.lexical-text of contract 26.10, and with FIXTURE_LEXICAL=mysql-base
// the MySQL rules of the earlier minors alone.
package main

import (
	"fmt"
	"os"

	"example.com/ptah-fixture-provider/backend"
	"example.com/ptah-fixture-provider/data"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

func main() {
	if path := os.Getenv("PTAH_FIXTURE_PID_FILE"); path != "" {
		if err := os.WriteFile(path, fmt.Appendf(nil, "%d", os.Getpid()), 0o600); err != nil { // #nosec G703 -- the host explicitly selects this fixture PID file in its private test directory
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	served := description()
	owner := &backend.Provider{Engine: served.GetEngines()[0].GetId()}
	err := runtime.Serve(runtime.Server{Description: served, Locks: owner, Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner,
		SQLAnalyzer: owner, ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// description is the base fixture in the FRAGMENTS mode, with the lexical
// rules FIXTURE_LEXICAL selects.
func description() *protocol.Description {
	description := backend.Description()
	description.SemanticIdentity += "-sql-lexical"
	description.Features = append(description.Features, provider.LocksFeature)
	engine := description.GetEngines()[0]
	engine.Features = append(engine.Features, provider.LocksFeature)
	engine.SqlSchema = &protocol.SQLSchemaDeclaration{Mode: protocol.SQLSchemaDeclaration_FRAGMENTS}
	engine.QueryDialect = data.QueryDialect()
	lexical, stated := lexicalRules[os.Getenv("FIXTURE_LEXICAL")]
	if !stated {
		lexical = lexicalRules["postgres"]
	}
	if lexical == nil {
		return description
	}
	description.Features = append(description.Features, provider.QueryLexicalFeature)
	engine.Features = append(engine.Features, provider.QueryLexicalFeature)
	engine.QueryDialect.Lexical = lexical
	if lexical.GetHeredocDollarTags() || lexical.GetDollarParameters() {
		description.Features = append(description.Features, provider.QueryLexicalDollarsFeature)
		engine.Features = append(engine.Features, provider.QueryLexicalDollarsFeature)
	}
	if lexical.GetIdentifierBackslashEscapes() {
		description.Features = append(description.Features, provider.QueryLexicalIdentifierEscapesFeature)
		engine.Features = append(engine.Features, provider.QueryLexicalIdentifierEscapesFeature)
	}
	if lexical.GetDollarNames() || lexical.GetLineCommentsEndAtLineFeed() {
		description.Features = append(description.Features, provider.QueryLexicalTextFeature)
		engine.Features = append(engine.Features, provider.QueryLexicalTextFeature)
	}
	if style, quoted := quoteStyles[os.Getenv("FIXTURE_LEXICAL")]; quoted {
		engine.Id = "fixture-" + os.Getenv("FIXTURE_LEXICAL")
		engine.QueryDialect.Quoting.Style = style
	}
	return description
}

// lexicalRules are the rules each FIXTURE_LEXICAL value states; any other
// value states the PostgreSQL family's.
var lexicalRules = map[string]*protocol.QueryLexical{
	"none":              nil,
	"postgres":          {EscapeStrings: true, ContinuedStrings: true, UnicodeStrings: true, NestedComments: true},
	"clickhouse":        {BackslashEscapes: true, HeredocDollarTags: true},
	"dollar-parameters": {EscapeStrings: true, ContinuedStrings: true, UnicodeStrings: true, NestedComments: true, DollarParameters: true},
	"backslash-names":   {BackslashEscapes: true, IdentifierBackslashEscapes: true},
	"literal-names":     {BackslashEscapes: true},
	"mysql-base":        {BackslashEscapes: true, DashCommentNeedsSpace: true, ExecutableComments: "bang"},
	"mysql-text": {BackslashEscapes: true, DashCommentNeedsSpace: true, ExecutableComments: "bang", LineComments: []string{"#"},
		LineCommentsEndAtLineFeed: true, DollarNames: true, DigitLeadingNames: true, NonAsciiNames: true},
	"clickhouse-text": {BackslashEscapes: true, IdentifierBackslashEscapes: true, HeredocDollarTags: true, NestedComments: true,
		LineComments: []string{"#", "//"}, LineCommentsEndAtLineFeed: true, UnicodeQuotes: true, ControlAndHexEscapes: true,
		Whitespace: "\u0085\u00a0\u180e\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a" +
			"\u200b\u200c\u200d\u2028\u2029\u202f\u205f\u2060\u3000\ufeff"},
	"oracle-text": {AlternativeQuoting: true, DollarNames: true},
}

// quoteStyles are the quote styles of the FIXTURE_LEXICAL values whose names
// are not quoted with double quotes. Such an engine is named fixture- and the
// value, since a process keeps the spelling of an engine name the first host
// registered for it, and the other values declare the double quotes.
var quoteStyles = map[string]string{
	"backslash-names": "backtick",
	"literal-names":   "backtick",
	"mysql-base":      "backtick",
	"mysql-text":      "backtick",
	"clickhouse-text": "backtick",
	"oracle-text":     "double",
}

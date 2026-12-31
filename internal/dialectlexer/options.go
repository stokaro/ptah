// Package dialectlexer provides shared SQL lexer configuration for database
// dialects used by internal parsing and analysis packages. It reads what a
// dialect's descriptor states about its text, descriptor.Lexical, and names no
// engine.
package dialectlexer

import (
	"slices"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/clientdelimiter"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/lexer"
	"ptah.run/internal/lexerext"
	"ptah.run/internal/lexerext/builtin"
	"ptah.run/internal/sqlcompound"
)

// Options returns the lexer behavior for dialect-sensitive SQL tokenization:
// the scanner a provider registered for dialect (lexerext.Provide), the
// rules a provider declared for it ([DeclareLexical]), or [FromDescriptor]
// over the descriptor the process registry holds for dialect. An empty or
// unknown dialect gets SQL-standard strings and nothing else.
func Options(dialect string) lexer.Options {
	if scanner := lexerext.Provided(dialect); scanner != nil {
		return lexer.Options{Scanner: scanner}
	}
	if options, found := declaredOptions(dialect); found {
		options.LineComments = slices.Clone(options.LineComments)
		return options
	}
	options := optionsByDialect.Get(dialect)
	options.LineComments = slices.Clone(options.LineComments)
	if platform.NormalizeDialect(dialect) == "" {
		// A blank or unknown name states no markers, and an empty list is a
		// statement too, so such text keeps the lexer's heuristic for #.
		options.LineCommentsDeclared, options.LineComments = false, nil
	}
	return options
}

// ForSession is [Options] for text a session with caps reads: a session whose
// sql_mode names NO_BACKSLASH_ESCAPES reads a backslash in a string as the
// character, whatever the dialect's descriptor says; see
// [backslashmode.Escapes]. A provider's own scanner is returned as Options
// returns it.
func ForSession(dialect string, caps capability.Capabilities) lexer.Options {
	options := Options(dialect)
	if options.Scanner == nil {
		options.BackslashEscapes = backslashmode.Escapes(options.BackslashEscapes, caps)
	}
	return options
}

// optionsByDialect holds the answer of [FromDescriptor] for every dialect.
// Options runs every time a lexer is built for a dialect, so the answers are
// derived once per registry rather than copied out of a descriptor per call.
var optionsByDialect = descriptortable.New(FromDescriptor)

// FromDescriptor returns the lexer behavior a dialect descriptor states in its
// Lexical section. Every dialect the shared lexer reads gets SQL-standard
// strings. A dialect whose descriptor names a lexer of its own that a service
// serves (internal/lexerext) gets that lexer's scanner alone: it reads none of
// the fields the other dialects set, so it sets none of them either, since a
// field that looked as if it applied would say something false about how the
// text is read.
//
// The line comment markers the descriptor lists are the whole rule: the lexer
// reads each as a comment wherever it stands, whatever follows it, and reads a
// # that is not listed as an operator character. A dialect that lists
// none, such as PostgreSQL, has no # comments.
//
// A backslash inside a backtick-quoted name is a character on an engine whose
// names are quoted with backticks and whose descriptor does not state
// IdentifierBackslashEscapes, as on MySQL; elsewhere it escapes the character
// after it, as the lexer reads it with no dialect.
//
// A dialect whose dollar signs are name characters and whose routine grammar
// lists languages other than SQL reads a dollar-quoted string after the AS of
// a routine that names such a language, as MySQL reads the source of a
// JavaScript routine ([lexer.Options.RoutineSourceDollarQuotes]).
//
// A name continues over the characters the descriptor's Identifiers.BareChars
// lists besides letters, digits and the underscore, so Oracle's `a#b` is one
// name, the one a writer of names writes bare ([lexer.Options.NameChars]).
//
// The shared lexer reads PostgreSQL's continued and U&'...' strings as one
// rule, so a descriptor that states one of the two has neither read as one
// constant, and such text is refused rather than read by a rule the server
// may not share.
func FromDescriptor(described descriptor.Dialect) lexer.Options {
	lexical := described.Lexical
	if scanner := builtin.Lookup(lexical.Lexer).Scanner; scanner != nil {
		return lexer.Options{Scanner: scanner}
	}
	return lexer.Options{
		StandardStrings:                true,
		BackslashEscapes:               lexical.BackslashEscapes,
		PostgreSQLEscapeStrings:        lexical.EscapeStrings,
		PostgreSQLStringConstants:      lexical.ContinuedStrings && lexical.UnicodeStrings,
		RequireWhitespaceAfterDashDash: lexical.DashCommentNeedsSpace,
		ExecutableComments:             executableComments(lexical.ExecutableComments),
		BracketIdentifiers:             lexical.BracketIdentifiers,
		LineCommentsDeclared:           true,
		LineComments:                   slices.Clone(lexical.LineComments),
		DisableHashComments:            lexical.HashNames,
		NestedBlockComments:            lexical.NestedComments,
		AlternativeQuoting:             lexical.AlternativeQuoting,
		DollarTags:                     DollarTags(lexical),
		DollarParameters:               lexical.DollarParameters,
		LineCommentsEndAtLineFeed:      lexical.LineCommentsEndAtLineFeed,
		UnicodeQuotes:                  lexical.UnicodeQuotes,
		Whitespace:                     lexical.Whitespace,
		ControlAndHexEscapes:           lexical.ControlAndHexEscapes,
		LiteralBacktickBackslashes:     described.Quoting.Style == descriptor.QuoteBacktick && !lexical.IdentifierBackslashEscapes,
		DollarNames:                    lexical.DollarNames,
		RoutineSourceDollarQuotes:      lexical.DollarNames && len(described.Grammar.Routines.ExternalLanguages) > 0,
		DigitLeadingNames:              lexical.DigitLeadingNames,
		NonASCIINames:                  lexical.NonASCIINames,
		NameChars:                      described.Identifiers.BareChars,
	}
}

// DollarTags is the [lexer.DollarTagRule] lexical states: the ClickHouse
// heredoc rule where it states heredoc tags, and the PostgreSQL rule
// otherwise, the zero descriptor of a text no dialect names included. Every
// reader of dollar-quoted strings takes its rule from here, so the lexer and
// the readers that keep a scanner of their own read one tag set per dialect.
func DollarTags(lexical descriptor.Lexical) lexer.DollarTagRule {
	if lexical.HeredocDollarTags {
		return lexer.HeredocDollarTags
	}
	return lexer.PostgreSQLDollarTags
}

// executableComments is the lexer's spelling of a descriptor's executable
// comments. A registry refuses a value the descriptor package does not
// declare, so an unknown one reaches here only from a descriptor nobody
// validated, and every block comment of such a dialect is a comment.
func executableComments(style descriptor.ExecutableComments) lexer.ExecutableCommentStyle {
	switch style {
	case descriptor.ExecutableCommentsBang:
		return lexer.ExecutableCommentsMySQL
	case descriptor.ExecutableCommentsMBang:
		return lexer.ExecutableCommentsMariaDB
	default:
		return lexer.ExecutableCommentsNone
	}
}

// ClientDelimiters reads the client delimiter directives of sql, a script
// written for dialect and run by a session with caps, as every reader of a
// script reads them: the statement splitter of core/sqlutil, the lint scanner
// and the SQL parser each call it, and each ends a statement the script
// delimits itself where [clientdelimiter.Script.Statement] says.
//
// A dialect whose descriptor says its scripts carry no directive
// (descriptor.Scripts.ClientDelimiters), and an engine an executable provider
// serves whose scanner its provider registered, read none: the script comes
// back as written, delimiting nothing. The rewrite reads strings and comments
// by the rules most dialects share, so on YQL it would rewrite a delimiter
// inside an @@...@@ literal and stop at a # it reads as a comment; no YDB
// client writes a directive. A blank or unknown dialect reads them with the
// permissive rules of [clientdelimiter.Read].
func ClientDelimiters(sql, dialect string, caps capability.Capabilities) clientdelimiter.Script {
	if !readsClientDelimiters(dialect) {
		return clientdelimiter.Script{Text: sql}
	}
	rules, ok := ClientDelimiterRules(dialect, caps)
	if !ok || !statesRules(dialect) {
		return clientdelimiter.Read(sql)
	}
	return clientdelimiter.ReadFor(sql, rules)
}

// statesRules reports whether a descriptor or a provider's declaration states how
// text of dialect is read. [Options] reads a # of any other name by the lexer's
// heuristic, and a script read here without that rule would take the apostrophe
// of `# it's` for the start of a string.
func statesRules(dialect string) bool {
	if scriptsByDialect.Get(dialect).described {
		return true
	}
	_, found := declaredOptions(dialect)
	return found
}

// readsClientDelimiters reports whether a script written for dialect may carry
// client delimiter directives; see [ClientDelimiters].
func readsClientDelimiters(dialect string) bool {
	if facts := scriptsByDialect.Get(dialect); facts.described {
		return facts.scripts.ClientDelimiters
	}
	return lexerext.Provided(dialect) == nil
}

// scriptsByDialect holds what each descriptor states about its dialect's
// scripts. A script is read once per split, and copying the whole descriptor
// through platform.Lookup costs as much as splitting a short one.
var scriptsByDialect = descriptortable.New(func(described descriptor.Dialect) describedScripts {
	return describedScripts{described: described.Name != "", scripts: described.Scripts}
})

// describedScripts is what [scriptsByDialect] holds for one dialect: whether
// the process registry describes it, and what it states about scripts.
type describedScripts struct {
	described bool
	scripts   descriptor.Scripts
}

// ClientDelimiterRules is how a script written for dialect spells its
// literals, for the client delimiter rewrite: where a literal or comment ends
// decides whether a line that reads like a directive stands inside one. The
// backslash rule is the session's ([ForSession]) and the line comment markers
// are the descriptor's. A `$tag$` body quotes in every dialect whose
// descriptor does not state DollarNames, as MySQL's, MariaDB's and Oracle's
// do: the shared lexer reads one for the rest, PostgreSQL's dollar quotes and
// ClickHouse's heredocs among them, and the rewrite reads its tag by the
// lexer's rule. A blank dialect has no rules to read; ok is false and the
// caller uses the permissive set [clientdelimiter.Normalize] reads with.
func ClientDelimiterRules(dialect string, caps capability.Capabilities) (rules clientdelimiter.Rules, ok bool) {
	if dialect == "" {
		return clientdelimiter.Rules{}, false
	}
	options := ForSession(dialect, caps)
	scripts := scriptsByDialect.Get(dialect).scripts
	rules = clientdelimiter.Rules{
		BackslashEscapes:     options.BackslashEscapes,
		EscapeStrings:        options.PostgreSQLEscapeStrings,
		DollarQuotes:         !options.DollarNames,
		LineComments:         options.LineComments,
		LineCommentsDeclared: true,
		BracketIdentifiers:   options.BracketIdentifiers,
		DollarTags:           options.DollarTags,
		DollarParameters:     options.DollarParameters,
		BatchSeparator:       scripts.BatchSeparator,
		TerminatorLine:       scripts.TerminatorLine,
	}
	if options.ExecutableComments != lexer.ExecutableCommentsNone {
		rules.ExecutableCommentEnd = func(text string) int {
			token := lexer.NewLexerWithOptions(text, options).NextToken()
			if token.Type == lexer.TokenUnknown {
				return token.End
			}
			return 0
		}
	}
	// PL/SQL is the grammar whose body lines begin with a name, so a line of
	// one may read like a directive after a semicolon.
	if scripts.Bodies == descriptor.BodiesPLSQL {
		rules.KeepsSemicolon = keepsSemicolon(dialect, options)
	}
	return rules, true
}

// keepsSemicolon reports, for a script of dialect read from the start of a
// statement, whether its last semicolon is a line of a compound body, as the
// statement splitter of core/sqlutil reads it.
func keepsSemicolon(dialect string, options lexer.Options) func(string) bool {
	return func(script string) bool {
		state := sqlcompound.New(dialect)
		lexr := lexer.NewLexerWithOptions(script, options)
		kept := false
		for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
			if token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment {
				continue
			}
			// Inline code, such as an MLE function's, is no SQL.
			if end, ok := state.InlineBody(script, token.Start); ok {
				lexr = lexr.Range(end, len(script))
				continue
			}
			switch token.Type {
			case lexer.TokenIdentifier:
				state.Word(token.Value)
			case lexer.TokenOperator:
				state.Symbol(token.Value)
			case lexer.TokenString:
				state.Literal()
			case lexer.TokenSemicolon:
				if kept = state.KeepSemicolonInsideStatement(); !kept {
					state.Reset()
				}
			}
		}
		return kept || state.Unterminated()
	}
}

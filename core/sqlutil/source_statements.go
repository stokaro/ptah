package sqlutil

import (
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/clientdelimiter"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/dumprestriction"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlcompound"
	"ptah.run/internal/sqlserverbatch"
)

// SourceStatement is one statement as it was written, rather than as an
// executor would normalize it.
type SourceStatement struct {
	// Text runs from the statement's first meaningful token through its
	// terminating semicolon, verbatim. Whitespace and comments that preceded
	// the first token are not part of it; whitespace inside it — including a
	// newline between the body and the terminator — is.
	Text string
	// Terminated reports whether a semicolon closed the statement, as opposed
	// to the input ending.
	Terminated bool
	// ClientDelimited reports whether a client delimiter the script declared
	// closed the statement, such as `$$` after `-- atlas:delimiter $$` or `//`
	// after `DELIMITER //`. Text then ends in the semicolon that delimiter is
	// read as, which the script does not hold. It is false for a semicolon the
	// script wrote, and for a statement the input ended.
	ClientDelimited bool
}

// SplitSourceStatements returns each statement's source text.
//
// [SplitSQLStatementsForDialect] answers a different question and cannot be
// post-processed into this one: it trims the statement on both sides, so
//
//	CREATE TABLE q (id int)
//	;
//
// comes back as `CREATE TABLE q (id int)`, indistinguishable from the same
// statement written with the semicolon flush against it. Anything that hashes
// statement text needs to tell those apart, because the two spell different
// bytes and therefore different digests.
//
// The statements are cut where [SplitSQLStatementsForDialect] cuts them, and
// a piece with nothing but comments in it is left out. On SQL Server that
// includes the GO lines: a GO line belongs to no statement, the statements of
// a batch GO repeats come back once per run, and those of a batch GO 0
// discards do not come back. A SQL Server piece that a statement opening its
// batch ends, with no semicolon before it, is not Terminated.
func SplitSourceStatements(sql, dialect string) []SourceStatement {
	if strings.TrimSpace(sql) == "" {
		return nil
	}
	if sqlserverbatch.Reads(dialect) {
		_, statements := splitTransactSQL(sql, lexicalDialect(dialect), capability.Capabilities{})
		return statements
	}

	normalized, origins := clientDelimitersFor(sql, dialect, capability.Capabilities{})
	options := dialectlexer.Options(dialect)
	lexr := lexer.NewLexerWithOptions(normalized, options)
	state := sqlcompound.New(dialect)
	terminatorLine := scriptFacts.Get(lexicalDialect(dialect)).scripts.TerminatorLine

	var statements []SourceStatement
	var current strings.Builder
	// A dump restriction line belongs to no statement, as it does in
	// [SplitSQLStatementsForDialect], so the two lists keep their positions.
	skippingLine, started := false, false
	for {
		token := lexr.NextToken()
		if token.Type == lexer.TokenEOF {
			break
		}
		if skippingLine {
			skippingLine = !endsLine(token)
			continue
		}
		if !started && dumprestriction.Opens(token, *lexr) {
			skippingLine = true
			continue
		}
		// A terminator line ends the statement before it, which no semicolon
		// closed when it is still open, and belongs to no statement.
		if endsAtTerminatorLine(normalized, token, terminatorLine) {
			statements = appendSourceStatement(statements, SourceStatement{Text: current.String()}, options)
			current.Reset()
			state.Reset()
			skippingLine, started = true, false
			continue
		}
		if end, ok := inlineBody(&state, normalized, token); ok {
			current.WriteString(normalized[token.Start:end])
			lexr = lexr.Range(end, len(normalized))
			started = true
			continue
		}
		started = started || !isTrivia(token)
		if token.Type == lexer.TokenSemicolon && !state.KeepSemicolonInsideStatement() {
			statements = appendSourceStatement(statements, SourceStatement{
				Text:            current.String() + token.Value,
				Terminated:      true,
				ClientDelimited: standsForClientDelimiter(sql, origins, token.Start),
			}, options)
			current.Reset()
			state.Reset()
			started = false
			continue
		}
		observeToken(&state, token)
		current.WriteString(token.Value)
	}
	return appendSourceStatement(statements, SourceStatement{Text: current.String()}, options)
}

// standsForClientDelimiter reports whether the semicolon at offset of the
// rewritten text replaced a client delimiter: the written text holds something
// other than a semicolon at the place origins maps it to.
func standsForClientDelimiter(sql string, origins clientdelimiter.Origins, offset int) bool {
	written := origins.Of(offset)
	return written < 0 || written >= len(sql) || sql[written] != ';'
}

// appendSourceStatement trims the leading trivia off one accumulated statement
// and keeps it when anything is left. options are the lexer's for the
// dialect, which say where a comment ends: a block comment holds block
// comments on SQL Server and PostgreSQL.
//
// Only the leading side is trimmed. The trailing side is the whole point: the
// bytes between the last token of the body and the terminator are part of what
// was written.
func appendSourceStatement(statements []SourceStatement, raw SourceStatement, options lexer.Options) []SourceStatement {
	raw.Text = trimLeadingSQLTrivia(raw.Text, options)
	// A terminated statement whose body is empty -- a stray `;`, or one
	// following nothing but a comment -- is trivia too, so the terminator alone
	// does not make it content.
	if strings.TrimSpace(strings.TrimSuffix(raw.Text, ";")) == "" {
		return statements
	}
	return append(statements, raw)
}

// trimLeadingSQLTrivia drops leading whitespace and comments, read with
// options, returning "" when nothing but trivia is left. The migrator drops the
// same comments from a statement it sends, so a statement that holds only
// comments is sent by neither and the two lists keep their positions.
func trimLeadingSQLTrivia(raw string, options lexer.Options) string {
	scanner := lexer.NewLexerWithOptions(raw, options)
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenComment && token.Type != lexer.TokenWhitespace {
			return raw[token.Start:]
		}
	}
	return ""
}

package sqlutil

import (
	"regexp"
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
	// Sensitive reports whether the script marks the statement with a
	// `-- atlas:sensitive` comment, which says that it holds a secret and that no
	// text about it may show its values. The comment stands anywhere between the
	// statement before and the end of this one. One in the comments that open the
	// script, with an empty line after it, marks every statement, as the other
	// directives of that place are the whole script's. Text is not changed.
	Sensitive bool
}

// sensitiveComment matches the comment that marks a statement. A comment that
// a dialect reads as something else, such as `--atlas:sensitive` on MySQL,
// matches too: the statement is refused, and its text stays hidden.
var sensitiveComment = regexp.MustCompile(`(?i)(?:--|#|/\*)[ \t]*atlas:sensitive(?:[\s*]|$)`)

// emptyLine matches the end of a line and an empty one after it.
var emptyLine = regexp.MustCompile(`\n[ \t\r]*\n`)

// marksScript reports whether sql opens with a comment that marks every
// statement of it.
func marksScript(sql string, options lexer.Options) bool {
	opening := strings.TrimSuffix(sql, trimLeadingSQLTrivia(sql, options))
	marked := sensitiveComment.FindStringIndex(opening)
	return marked != nil && emptyLine.MatchString(opening[marked[1]-1:])
}

// SplitSourceStatements returns each statement's source text.
//
// [SplitStatementsWithCommentsForDialect] answers a different question and
// cannot be post-processed into this one: it trims the statement on both
// sides, so
//
//	CREATE TABLE q (id int)
//	;
//
// comes back as `CREATE TABLE q (id int)`, indistinguishable from the same
// statement written with the semicolon flush against it. Anything that hashes
// statement text needs to tell those apart, because the two spell different
// bytes and therefore different digests.
//
// The statements are cut where [SplitStatementsWithCommentsForDialect] cuts
// them, and a piece with nothing but comments in it is left out. On SQL
// Server that includes the GO lines: a GO line belongs to no statement, the
// statements of a batch GO repeats come back once per run, and those of a
// batch GO 0 discards do not come back. A SQL Server piece that a statement
// opening its batch ends, with no semicolon before it, is not Terminated.
func SplitSourceStatements(sql, dialect string) []SourceStatement {
	statements := splitSourceStatements(sql, dialect)
	if marksScript(sql, dialectlexer.Options(dialect)) {
		for index := range statements {
			statements[index].Sensitive = true
		}
	}
	return statements
}

func splitSourceStatements(sql, dialect string) []SourceStatement {
	if strings.TrimSpace(sql) == "" {
		return nil
	}
	if sqlserverbatch.Reads(dialect) {
		return splitTransactSQL(sql, lexicalDialect(dialect), capability.Capabilities{}).sources
	}

	script := clientDelimitersFor(sql, dialect, capability.Capabilities{})
	normalized, origins := script.Text, script.Origins
	options := dialectlexer.Options(dialect)
	lexr := lexer.NewLexerWithOptions(normalized, options)
	state := sqlcompound.New(dialect)
	terminatorLine := scriptFacts.Get(lexicalDialect(dialect)).scripts.TerminatorLine

	var statements []SourceStatement
	var current strings.Builder
	// A dump restriction line belongs to no statement, as it does in
	// [SplitStatementsWithCommentsForDialect], so the two lists keep their positions.
	skippingLine, started := false, false
	// A statement the script delimits itself is cut where
	// [SplitStatementsWithCommentsForDialect] cuts it, at its delimiter.
	delimiters := delimitedCut{script: script}
	for {
		token := lexr.NextToken()
		if token.Type == lexer.TokenEOF {
			break
		}
		step := delimiters.at(token.Start)
		if step.ends || step.begins && started {
			statements = appendSourceStatement(statements, sourceAtDelimiter(sql, script, step, current.String()), options)
			current.Reset()
			state.Reset()
			started, skippingLine = false, false
		}
		if step.delimiter {
			continue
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
	if delimiters.inPiece && started {
		return appendSourceStatement(statements, delimitedStatement(sql, script, delimiters.piece, current.String()), options)
	}
	return appendSourceStatement(statements, SourceStatement{Text: current.String()}, options)
}

// sourceAtDelimiter is the source of the statement step ends: one its
// delimiter ends ([delimitedStatement]), or one a delimited statement after it
// ends, which runs to where that statement begins. Text of comments alone
// comes back as a statement [appendSourceStatement] leaves out.
func sourceAtDelimiter(sql string, script clientdelimiter.Script, step delimiterStep, text string) SourceStatement {
	if step.ends {
		return delimitedStatement(sql, script, step.ended, text)
	}
	return SourceStatement{Text: text}
}

// delimitedStatement is the source of the statement a delimiter the script
// declared ends, whose text the tracker had not ended, from the statement's
// start. A semicolon of its own before the delimiter, as in `END;//`, which a
// body the tracker holds open took as its text, ends it. Otherwise, where the
// rewrite wrote the semicolon the delimiter is read as, the statement ends in
// it, as one a semicolon closed does; and one a directive line or the end of
// the script ended is not Terminated.
func delimitedStatement(sql string, script clientdelimiter.Script, piece clientdelimiter.Piece, text string) SourceStatement {
	if strings.HasSuffix(strings.TrimSpace(text), ";") {
		return SourceStatement{Text: text, Terminated: true}
	}
	if piece.End < piece.Next && script.Text[piece.End] == ';' {
		return SourceStatement{
			Text:            text + ";",
			Terminated:      true,
			ClientDelimited: standsForClientDelimiter(sql, script.Origins, piece.End),
		}
	}
	return SourceStatement{Text: text, Terminated: strings.HasSuffix(text, ";")}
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
	raw.Sensitive = sensitiveComment.MatchString(raw.Text)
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

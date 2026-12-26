// Package sqlscript decides how a statement ends when a SQL script is written
// from a list of statements.
//
// Every writer that turns planned statements into a script -- the native
// migration generator, the Atlas `sql` template, plan files, split inspect
// output and the foreign migration layouts -- asks the same question of each
// statement: does a semicolon follow it? An executable statement needs one. A
// statement that is only comments does not: it is the planner's note or warning
// with nothing to run after it, and a semicolon there ends nothing and reads as
// a typo in a file a reviewer has to approve (stokaro/ptah#3903). And a
// statement that ends in a line comment takes its semicolon on the next line,
// since on the same line the comment would swallow it.
//
// The answer lives here, once, so that every writer gives it the same way.
package sqlscript

import (
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlbatch"
)

// CommentOnly reports whether statement holds nothing but comments and
// whitespace. An empty statement is comment-only too.
//
// The statement is scanned as SQL, so a comment marker inside a string literal
// does not make an executable statement look like a comment.
func CommentOnly(statement string) bool {
	return strings.TrimSpace(sqlutil.StripComments(statement)) == ""
}

// EndsInLineComment reports whether statement ends inside a line comment: its
// last token is a `--` or `#` comment with no line break after it. Whatever is
// written after such a statement on the same line is part of the comment, so a
// semicolon there ends nothing and the next statement runs into this one.
//
// A splitter that trims a statement leaves it in this shape when the statement
// was written with a comment between its last token and its semicolon, as a
// view body can be: the line break that ended the comment is trimmed with the
// rest of the trailing whitespace.
//
// The statement is scanned by the dialect-neutral rules [CommentOnly] uses, so
// a `#` that starts a SQL Server temporary table name reads as a comment too.
// Answering true there costs a line break before the semicolon and nothing
// else.
func EndsInLineComment(statement string) bool {
	scanner := lexer.NewLexer(statement)
	var last lexer.Token
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		last = token
	}
	return last.Type == lexer.TokenComment && !strings.HasPrefix(last.Value, "/*")
}

// Enclosed returns expression as it stands before a closing parenthesis:
// followed by a line break where it ends in a line comment, as
// [EndsInLineComment] reads it, and unchanged otherwise. Without the break the
// parenthesis is part of the comment, and the statement around it is broken.
func Enclosed(expression string) string {
	if EndsInLineComment(expression) {
		return expression + "\n"
	}
	return expression
}

// Terminator returns what a script writes after statement: a semicolon after
// an executable statement, and nothing after one that is only comments. An
// executable statement that ends in a line comment, as [EndsInLineComment]
// reads it, takes its semicolon on a line of its own.
//
// It does not look at whether statement already ends with a semicolon. Each
// writer keeps its own handling of that, so an executable statement is written
// exactly as before.
func Terminator(statement string) string {
	switch {
	case CommentOnly(statement):
		return ""
	case EndsInLineComment(statement):
		return "\n;"
	default:
		return ";"
	}
}

// BatchEnd returns what a script of dialect writes after statement and its
// terminator to end the batch: a line break and the dialect's batch separator
// (descriptor.Scripts.BatchSeparator) after an executable statement. It is
// empty after a statement that is only comments, which has nothing to run,
// and for a dialect whose scripts have no batches.
//
// SQL Server is the dialect that has one, GO. A CREATE TRIGGER, PROCEDURE,
// FUNCTION or VIEW must open its batch, and a trigger's or a routine's body
// runs to the end of its batch, so with nothing between them a module
// statement takes the statements after it into its body. Ptah runs every
// statement of a script as a batch of its own, so a separator after each one
// is the script that sqlcmd runs as Ptah does. Measured on SQL Server 2025, a
// separator after the module statements alone is not enough: sqlcmd refuses
// a CREATE VIEW that follows a CREATE TABLE in its batch with Msg 111.
func BatchEnd(dialect, statement string) string {
	if CommentOnly(statement) {
		return ""
	}
	described, ok := platform.Lookup(dialect)
	if !ok || described.Scripts.BatchSeparator == "" {
		return ""
	}
	return "\n" + described.Scripts.BatchSeparator
}

// StatementEnd returns what a script of dialect writes after a statement a
// splitter returned: [Terminator], then [BatchEnd].
//
// A statement that already ends in a semicolon takes no second one where a
// batch separator follows it, and where the dialect's bodies are PL/SQL. A
// splitter keeps the semicolon after the last statement of a T-SQL body that
// is not a BEGIN ... END block, since the body runs to the end of the batch,
// and the semicolon of the END that closes a PL/SQL block, which is part of
// the block. A second semicolon writes `;;`, and after a PL/SQL block it is
// not part of the block.
func StatementEnd(dialect, statement string) string {
	end := BatchEnd(dialect, statement)
	if (end != "" || plsqlBodies(dialect)) &&
		strings.HasSuffix(strings.TrimSpace(sqlutil.StripCommentsForDialect(statement, dialect)), ";") {
		return end
	}
	return Terminator(statement) + end
}

// Terminated returns text, a run of statements as its author wrote it, with
// the statement at its end closed, so text written after it starts a statement
// of its own. It adds [Terminator] where nothing closes that statement yet, and
// returns text as it is where a semicolon, a batch separator line or a
// terminator line already does, and where text holds only comments. An importer
// that puts texts another tool ran one by one into one file asks it of each.
//
// text is read by dialect's rules. An empty dialect says the engine is not
// known: the separator and terminator lines of every engine then count, since a
// semicolon beside a `GO` or a `/` would make the line something else.
func Terminated(dialect, text string) string {
	if lastStatementEnd(dialect, text) != endOpen {
		return text
	}
	body := strings.TrimRight(text, " \t\r\n")
	return body + Terminator(body)
}

// Separated is [Terminated] with [BatchEnd] after it: text written after the
// result starts a statement of its own on an engine whose routine bodies run
// to the end of their batch too. A text whose last line already ends the batch
// takes no second separator.
func Separated(dialect, text string) string {
	terminated := Terminated(dialect, text)
	if lastStatementEnd(dialect, text) == endLine {
		return terminated
	}
	return WithBatchEnd(dialect, terminated)
}

// statementEnd is what closes the last statement of a text.
type statementEnd int

const (
	// endOpen is a statement nothing closes.
	endOpen statementEnd = iota
	// endSemicolon is a statement a semicolon closes, or no statement at all.
	endSemicolon
	// endLine is a statement a batch separator or a terminator line closes.
	endLine
)

// lastStatementEnd reports what closes the last statement of text. Comments
// after that point belong to no statement.
func lastStatementEnd(dialect, text string) statementEnd {
	lines := scriptLinesOf(dialect)
	scanner := lexer.NewLexerWithOptions(text, dialectlexer.Options(dialect))
	end, skippingLine := endSemicolon, false
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		switch {
		case token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment:
			skippingLine = skippingLine && !strings.ContainsAny(token.Value, "\r\n")
		case skippingLine:
			// The repeat count of a batch separator.
		case token.Type == lexer.TokenSemicolon:
			end = endSemicolon
		case lines.standsAt(text, token):
			end, skippingLine = endLine, true
		default:
			end = endOpen
		}
	}
	return end
}

// scriptLines are the lines that close a statement without a semicolon.
type scriptLines struct {
	separators, terminators []string
}

// scriptLinesOf returns the lines of dialect, or those of every registered
// dialect when dialect is empty.
func scriptLinesOf(dialect string) scriptLines {
	var described []descriptor.Dialect
	if dialect == "" {
		described = platform.Dialects().Dialects()
	} else if found, ok := platform.Lookup(dialect); ok {
		described = append(described, found)
	}
	var lines scriptLines
	for _, one := range described {
		if separator := one.Scripts.BatchSeparator; separator != "" {
			lines.separators = append(lines.separators, separator)
		}
		if terminator := one.Scripts.TerminatorLine; terminator != "" {
			lines.terminators = append(lines.terminators, terminator)
		}
	}
	return lines
}

// standsAt reports whether token opens one of the lines in text.
func (l scriptLines) standsAt(text string, token lexer.Token) bool {
	if slices.ContainsFunc(l.separators, token.MatchIdentifierValue) {
		_, alone := sqlbatch.SeparatorAt(text, token.Start, token.End)
		return alone
	}
	return slices.ContainsFunc(l.terminators, func(terminator string) bool {
		return sqlbatch.TerminatorLineAt(text, token.Start, terminator)
	})
}

// plsqlBodies reports whether dialect's routine bodies are PL/SQL
// (descriptor.Scripts.Bodies).
func plsqlBodies(dialect string) bool {
	described, ok := platform.Lookup(dialect)
	return ok && described.Scripts.Bodies == descriptor.BodiesPLSQL
}

// WithBatchEnd returns a statement a renderer wrote, terminator included,
// with [BatchEnd] after it: the separator goes on the line after the
// statement's last line, and the line breaks the statement ended with follow
// the separator, so the layout around it stays as it was.
func WithBatchEnd(dialect, statement string) string {
	end := BatchEnd(dialect, statement)
	if end == "" {
		return statement
	}
	body := strings.TrimRight(statement, " \t\r\n")
	return body + end + statement[len(body):]
}

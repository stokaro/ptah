package sqlutil

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/clientdelimiter"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/dumprestriction"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sourcepos"
	"ptah.run/internal/sqlbatch"
	"ptah.run/internal/sqlcompound"
	"ptah.run/internal/sqlserverbatch"
)

// StripComments removes all SQL comments from the input string, scanning it as
// SQL rather than as text, so a comment marker inside a string literal is not
// mistaken for a comment and everything that is not a comment is preserved as
// written, whitespace included. Both line comments (-- comment) and block
// comments (/* comment */) are removed.
func StripComments(sql string) string {
	return stripComments(sql, "", capability.Capabilities{})
}

// StripCommentsForDialect removes SQL comments while preserving constructs
// whose lexical meaning depends on dialect, including SQL Server bracketed
// identifiers containing comment markers, and a YDB translation setting such
// as a leading `--!ansi_lexer`, which changes how the server reads the text
// after it. The dialect is folded through [platform.NormalizeDialect], and
// the text of an engine an executable provider serves is read with the scanner
// its provider registered; a blank or unrecognized one is not an error and
// strips exactly as [StripComments] does.
func StripCommentsForDialect(sql, dialect string) string {
	return stripComments(sql, lexicalDialect(dialect), capability.Capabilities{})
}

// StripCommentsForSession is [StripCommentsForDialect] for text a session with
// caps reads. A MySQL-family session whose sql_mode names NO_BACKSLASH_ESCAPES
// ([capability.NoBackslashEscapes]) reads a backslash in a string as the
// character, so `'x\'` is a whole string there and a comment after it is
// removed. The zero caps read the text as StripCommentsForDialect does.
func StripCommentsForSession(sql, dialect string, caps capability.Capabilities) string {
	return stripComments(sql, lexicalDialect(dialect), caps)
}

// lexicalDialect is the name the scan of a dialect's text is read under: the
// normalized name of a dialect a descriptor describes, and otherwise the
// trimmed lower-case name, so the text of an engine an executable provider
// serves is read with the scanner its provider registered under that name
// (internal/lexerext). A name nothing registered reads as a blank dialect
// does: every rule below that consults a descriptor finds none.
func lexicalDialect(dialect string) string {
	if normalized := platform.NormalizeDialect(dialect); normalized != "" {
		return normalized
	}
	return strings.ToLower(strings.TrimSpace(dialect))
}

func stripComments(sql, dialect string, caps capability.Capabilities) string {
	if strings.TrimSpace(sql) == "" {
		return sql
	}

	options := lexer.Options{}
	if dialect != "" {
		options = dialectlexer.ForSession(dialect, caps)
	}
	lexr := lexer.NewLexerWithOptions(sql, options)
	var result strings.Builder
	var gap bool

	for {
		token := lexr.NextToken()

		if token.Type == lexer.TokenEOF {
			break
		}

		// Skip comment tokens, include everything else
		if token.Type == lexer.TokenComment {
			gap = true
			continue
		}
		if gap && result.Len() > 0 && token.Value != "" {
			// Removing a comment must not turn two minus signs into a line comment.
			const spaces = " \t\r\n\v\f"
			if !strings.ContainsRune(spaces, rune(result.String()[result.Len()-1])) && !strings.ContainsRune(spaces, rune(token.Value[0])) {
				result.WriteByte(' ')
			}
		}
		gap = false
		result.WriteString(token.Value)
	}

	return result.String()
}

// SplitStatementsWithComments splits a SQL string into individual statements,
// scanning it as SQL rather than as text, so a semicolon inside a string
// literal, a comment, or a compound routine body does not start a new
// statement. MySQL DELIMITER and `-- atlas:delimiter` directives are honored
// first (see [NormalizeClientDelimiters]), so a script that declares its own
// terminator splits at that terminator. Each returned statement is
// whitespace-trimmed with its terminating semicolon dropped — anything that
// needs the statements as they were written, byte for byte, uses
// [SplitSourceStatements] instead — and statements with no content are not
// returned. Comments stay in the statements that carry them;
// [SplitStatementsWithoutComments] is the composition that also strips them.
// The result is never nil: input carrying no statement at all — empty,
// whitespace, or bare semicolons — yields an empty, non-nil slice.
//
// A `\restrict key` or `\unrestrict key` line before the first token of a
// statement belongs to no statement and is not returned: pg_dump 17.6 and 18
// write the pair around a plain dump, and they are psql meta-commands that no
// server receives. Any other meta-command, and such a line inside a
// statement, stays in the statement, and the server refuses it.
func SplitStatementsWithComments(sql string) []string {
	return splitSQLStatements(sql, "", capability.Capabilities{})
}

// SplitStatementsWithCommentsForDialect splits SQL using dialect-specific
// client statement boundaries where the generic splitter would be too
// aggressive, or not aggressive enough. The dialect is folded through
// [platform.NormalizeDialect], and the text of an engine an executable
// provider serves is read with the scanner its provider registered (see
// internal/lexerext); a blank or unrecognized dialect degrades to the generic
// scanning of [SplitStatementsWithComments] without error.
//
// The decisions a caller can see include these. SQL Server scripts are
// additionally split on the GO batch separator: a GO alone on its line ends the
// batch, an optional trailing count makes the batch come back that many times,
// and GO 0 discards the pending batch, matching SQL Server client tooling.
// Inside a batch, a SQL Server script is cut at the semicolon after a
// statement, where the server ends the statement, and never inside one: a
// BEGIN ... END block, a BEGIN TRY block with its CATCH block, and an IF or a
// WHILE with the statements it runs are one statement each, semicolons inside
// them included. A MERGE keeps the semicolon that ends it, which the server
// requires. Statements with no semicolon between them, such as `DECLARE @n int
// = 1 SELECT @n`, stay in one piece, so a variable stays in scope. A
// DECLARE, alone or inside a block, an IF or a WHILE, keeps the statements
// after it in its piece, semicolons included, through the last one that reads
// a variable, table variable or cursor it declares; the statements after that
// reader are cut as any others. CREATE
// PROCEDURE, FUNCTION, TRIGGER and VIEW, and CREATE SCHEMA, start a piece, since
// each must open its batch. The body of a procedure, function or trigger ends
// at the first semicolon after the END that closes its BEGIN ... END body; a
// body that opens with anything else runs to the end of its batch, or to a
// statement that must open one. A procedure or a trigger whose body is one
// block ends at the END with no semicolon too, where the next statement
// declares an object and no GO line follows. [VerifyRoutineBodiesEnd] reports a
// script that leaves the end of a body untold. A view, and the elements of
// CREATE SCHEMA, end at the first semicolon after them. The text after the
// piece is cut as a batch of its own. A batch whose statement boundaries Ptah
// cannot read is cut at each semicolon outside a routine body.
// MySQL, MariaDB and ClickHouse string literals are scanned with C-style
// backslash escapes, so a semicolon behind a backslash-escaped quote cannot
// leak out as a statement boundary. On MySQL a dollar sign is a name
// character, except that a CREATE FUNCTION or CREATE PROCEDURE naming a
// LANGUAGE other than SQL keeps the dollar-quoted source after its AS whole,
// semicolons included, as MySQL 26.10 reads it. And compound routine bodies are recognized
// per dialect: an Oracle PL/SQL routine keeps its internal semicolons AND its
// closing one — the terminator after the final END belongs to the block, so it
// stays part of the returned statement instead of being dropped like an
// ordinary terminator. On Oracle that holds for a function, a procedure, a
// trigger, a package, a package body and a type body, each of which ends at
// the END of its outermost block, past the END of every subprogram it holds;
// a compound trigger ends past the END of each of its timing points. A call
// spec, such as a function written AS LANGUAGE JAVA, holds no block and ends
// at its own semicolon, which it keeps. A line holding only `/` ends the
// statement before it, as SQL*Plus and SQLcl read it, and is not returned.
// [VerifyUnitsTerminated] reports a script that ends inside such a unit.
//
// A provider's scanner decides where the engine's strings end and which
// semicolons end a statement. The YDB provider's reads YQL: both quote styles
// are string literals with backslash escapes, and a DEFINE ACTION or DEFINE
// SUBQUERY body, a DO BEGIN block and a lambda body keep their semicolons.
// Such an engine has no client delimiter, so DELIMITER and
// `-- atlas:delimiter` lines are not honored there: the text is split as
// written, and the server refuses a terminator it does not know. YQL's named
// expressions and actions belong to the query that defines them, so a
// statement that uses one defined by an earlier statement runs only where the
// statements are sent as one query.
func SplitStatementsWithCommentsForDialect(sql, dialect string) []string {
	return splitSQLStatements(sql, lexicalDialect(dialect), capability.Capabilities{})
}

// SplitStatementsWithCommentsForSession is
// [SplitStatementsWithCommentsForDialect] for text a session with caps runs.
// A MySQL-family session whose sql_mode names NO_BACKSLASH_ESCAPES
// ([capability.NoBackslashEscapes]) reads a backslash in a string as the
// character, so `'a\'; DROP TABLE t` holds a string that ends after the
// backslash and a second statement after it, where the default rule reads one
// string that runs past the semicolon. Text bound for a session is cut with
// its rule, since the cut decides what the session receives. The zero caps
// split as SplitStatementsWithCommentsForDialect does.
func SplitStatementsWithCommentsForSession(sql, dialect string, caps capability.Capabilities) []string {
	return splitSQLStatements(sql, lexicalDialect(dialect), caps)
}

func splitSQLStatements(sql, dialect string, caps capability.Capabilities) []string {
	statements, _ := cutSQLStatements(sql, dialect, caps)
	return statements
}

// ErrUnterminatedUnit reports a script that ends inside a PL/SQL unit; see
// [VerifyUnitsTerminated].
var ErrUnterminatedUnit = errors.New("the script ends inside a PL/SQL unit")

// VerifyUnitsTerminated returns an error wrapping [ErrUnterminatedUnit] when
// sql, cut as [SplitStatementsWithCommentsForDialect] cuts it for dialect,
// ends inside a PL/SQL unit: an Oracle package body whose last END is
// missing, or a call spec without its semicolon. Cut anyway, the unit holds
// every statement after it, and the server compiles it with errors and
// reports it created, so a caller that runs a script refuses it before the
// first statement instead. The error names the first line of the unit.
// VerifyUnitsTerminated returns nil when every unit ends, at its semicolon or
// at a terminator line, and for a dialect whose descriptor declares no PL/SQL
// bodies.
func VerifyUnitsTerminated(sql, dialect string) error {
	dialect = lexicalDialect(dialect)
	_, unterminated := cutSQLStatements(sql, dialect, capability.Capabilities{})
	if unterminated == "" {
		return nil
	}
	// The comments above the unit are not its first line. The line is
	// followed by a semicolon of the sentence's own, so one it ends in would
	// be written twice.
	first, _, _ := strings.Cut(trimLeadingSQLTrivia(unterminated, dialectlexer.Options(dialect)), "\n")
	first = strings.TrimSuffix(strings.TrimSpace(first), ";")
	if line := scriptFacts.Get(dialect).scripts.TerminatorLine; line != "" {
		return fmt.Errorf("%w: %s; complete the unit and end it with a semicolon, or with a line holding only %s",
			ErrUnterminatedUnit, first, line)
	}
	return fmt.Errorf("%w: %s; complete the unit and end it with a semicolon", ErrUnterminatedUnit, first)
}

// ErrUnterminatedComment reports a script that ends inside a block comment;
// see [VerifyCommentsTerminated].
var ErrUnterminatedComment = errors.New("the script ends inside a block comment")

// ErrCarriageReturnInLineComment reports a line comment that holds a carriage
// return no line feed follows; see [VerifyLineCommentEnds].
var ErrCarriageReturnInLineComment = errors.New("a line comment holds a carriage return that no line feed follows")

// ErrAmbiguousRoutineBody reports a SQL Server script that leaves untold where
// the body of a routine ends; see [VerifyRoutineBodiesEnd].
var ErrAmbiguousRoutineBody = sqlserverbatch.ErrAmbiguousBody

// PositionError is the error [VerifyCommentsTerminated],
// [VerifyLineCommentEnds] and [VerifyRoutineBodiesEnd] return: the sentinel
// that says what is wrong, which it matches with [errors.Is], and the line and
// column where it stands, each counted from 1 as internal/sourcepos counts
// them.
type PositionError struct {
	// Err is [ErrUnterminatedComment], [ErrCarriageReturnInLineComment] or
	// [ErrAmbiguousRoutineBody].
	Err error
	// Line and Column locate the start of the open comment, the carriage
	// return, or the declaration that may or may not be part of the body.
	Line, Column int
	// remedy says how the script reads and how to change it.
	remedy string
}

func (e *PositionError) Error() string {
	switch {
	case errors.Is(e.Err, ErrAmbiguousRoutineBody):
		return fmt.Sprintf("line %d, column %d: %v: %s", e.Line, e.Column, e.Err, e.remedy)
	case errors.Is(e.Err, ErrUnterminatedComment):
		return fmt.Sprintf("%v that begins at line %d, column %d: %s", e.Err, e.Line, e.Column, e.remedy)
	default:
		return fmt.Sprintf("%v at line %d, column %d: %s", e.Err, e.Line, e.Column, e.remedy)
	}
}

// Unwrap returns the sentinel e reports.
func (e *PositionError) Unwrap() error { return e.Err }

// VerifyCommentsTerminated returns a [*PositionError] wrapping
// [ErrUnterminatedComment] when sql, read as
// [SplitStatementsWithCommentsForDialect] reads it for dialect, ends inside a
// block comment. In the PostgreSQL family, ClickHouse and SQL Server, block
// comments nest, so a /* inside one, such as the glob in
// `/* load logs/*.csv */`, opens a comment that needs a */ of its own, and the
// outer comment runs to the end of the script with every statement after it.
// Cut anyway, those statements are comment text that nothing runs, and the
// script reads as run, so a caller that runs a script refuses it before the
// first statement instead. The error names the line and column, each counted
// from 1 as internal/sourcepos counts them, where the open comment begins. On
// dialects without nesting, the first */ closes the comment.
func VerifyCommentsTerminated(sql, dialect string) error {
	dialect = lexicalDialect(dialect)
	options := dialectlexer.Options(dialect)
	if options.Scanner != nil {
		return nil
	}
	script := clientDelimitersFor(sql, dialect, capability.Capabilities{})
	scanner := lexer.NewLexerWithOptions(script.Text, options)
	var last lexer.Token
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenWhitespace {
			last = token
		}
	}
	if last.Type != lexer.TokenComment || !strings.HasPrefix(last.Value, "/*") || lexer.BlockCommentClosed(last.Value, options) {
		return nil
	}
	line, column := sourcepos.Locate(sql, script.Origins.Of(last.Start))
	remedy := "close it with */ before the remaining SQL"
	if options.NestedBlockComments {
		remedy = "each /* inside a block comment opens a comment that needs a */ of its own, " +
			"so the statements after it are comment text; close it, or take the /* out"
	}
	return &PositionError{
		Err: ErrUnterminatedComment, Line: line, Column: column, remedy: remedy,
	}
}

// VerifyLineCommentEnds returns a [*PositionError] wrapping
// [ErrCarriageReturnInLineComment] when sql, read as
// [SplitStatementsWithCommentsForDialect] reads it for dialect, holds a line
// comment with a carriage return that no line feed follows, for a dialect
// whose line comments end at a line feed alone: ClickHouse, MySQL, MariaDB
// and SQLite. Such a server reads the text after the carriage return as part
// of the comment, up to the next line feed, so in a file whose lines end in a
// carriage return alone, `-- create the table\rCREATE TABLE a ...;\r` is one
// comment: cut anyway, nothing runs, and the script reads as run. A caller
// that runs a script refuses it before the first statement instead. The error
// names the line and column of the carriage return. VerifyLineCommentEnds
// returns nil for a script whose every carriage return in a line comment ends
// a line with the line feed after it, and for a dialect where a carriage
// return ends a line comment.
func VerifyLineCommentEnds(sql, dialect string) error {
	dialect = lexicalDialect(dialect)
	options := dialectlexer.Options(dialect)
	if !options.LineCommentsEndAtLineFeed || options.Scanner != nil {
		return nil
	}
	script := clientDelimitersFor(sql, dialect, capability.Capabilities{})
	scanner := lexer.NewLexerWithOptions(script.Text, options)
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenComment || strings.HasPrefix(token.Value, "/*") {
			continue
		}
		for offset, char := range []byte(token.Value) {
			at := token.Start + offset
			if char != '\r' || at+1 < len(script.Text) && script.Text[at+1] == '\n' {
				continue
			}
			line, column := sourcepos.Locate(sql, script.Origins.Of(at))
			return &PositionError{
				Err: ErrCarriageReturnInLineComment, Line: line, Column: column,
				remedy: "the server reads the text after it as part of the comment, up to the next line feed, " +
					"so the statements there do not run; end the line with a line feed",
			}
		}
	}
	return nil
}

// VerifyCommentsEnd returns the error of [VerifyCommentsTerminated] for sql
// and dialect, or the error of [VerifyLineCommentEnds] where that one is nil:
// a [*PositionError] when a comment holds statements the server reads as
// comment text, and nil when every comment ends where the split ends it. It
// is the one check a caller that runs a script and a linter that reports what
// a run would refuse both make, so the two agree on which scripts a run
// refuses.
func VerifyCommentsEnd(sql, dialect string) error {
	if err := VerifyCommentsTerminated(sql, dialect); err != nil {
		return err
	}
	return VerifyLineCommentEnds(sql, dialect)
}

// VerifyRoutineBodiesEnd returns a [*PositionError] wrapping
// [ErrAmbiguousRoutineBody] when sql, cut as
// [SplitStatementsWithCommentsForDialect] cuts it for dialect, leaves untold
// where the body of a procedure or a trigger ends, for a dialect whose
// descriptor names Transact-SQL bodies, such as SQL Server. The server reads
// a body to the end of its batch, so in
//
//	CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;
//	CREATE TABLE t (id int);
//
// the CREATE TABLE is part of the body: sent as written, the script creates p,
// reports success and creates no table. A caller that runs a script refuses it
// before the first statement instead. The error names the line and column of
// the declaration, and says to write GO where the body ends: a GO before the
// declaration makes it a statement of its own, and one after it part of the
// body.
//
// The rule is the one a SQL schema file is read by. A CREATE, a GRANT, a DENY,
// a REVOKE, an ALTER of a table, schema, sequence, role, authorization or
// security policy, and an sp_addextendedproperty call are declarations, and one
// is refused in any statement after the first of a body, also inside a block of
// that statement. VerifyRoutineBodiesEnd returns nil where a GO line or a
// delimiter the script declared ends the batch after the declaration, for a
// declaration of a temporary table, for one in the first statement of a body,
// such as the block that is the whole body or an IF with its ELSE, and for one
// right after a body that is one block, which ends at its END.
func VerifyRoutineBodiesEnd(sql, dialect string) error {
	dialect = lexicalDialect(dialect)
	if !sqlserverbatch.Reads(dialect) {
		return nil
	}
	if ambiguous := splitTransactSQL(sql, dialect, capability.Capabilities{}).ambiguous; ambiguous != nil {
		return ambiguous
	}
	return nil
}

// ambiguousRoutineBody is ambiguous, whose offset is in the text sql was
// rewritten into, at its place in sql.
func ambiguousRoutineBody(sql string, origins clientdelimiter.Origins, ambiguous *sqlserverbatch.AmbiguousBodyError) *PositionError {
	line, column := sourcepos.Locate(sql, origins.Of(ambiguous.Offset))
	return &PositionError{Err: ErrAmbiguousRoutineBody, Line: line, Column: column, remedy: ambiguous.Remedy()}
}

// cutSQLStatements is [splitSQLStatements], and also returns the text of a
// PL/SQL unit the script ends inside, or "" when it ends inside none.
func cutSQLStatements(sql, dialect string, caps capability.Capabilities) ([]string, string) {
	if strings.TrimSpace(sql) == "" {
		return make([]string, 0), ""
	}
	if sqlserverbatch.Reads(dialect) {
		return splitTransactSQL(sql, dialect, caps).sent, ""
	}

	script := clientDelimitersFor(sql, dialect, caps)
	sql = script.Text
	// Use SQL-standard string scanning so a semicolon inside a string literal
	// cannot leak out and be mis-split into an extra statement. Backslash
	// escapes are only honored for the dialects that actually process them;
	// the no-dialect path stays PostgreSQL-safe (backslash is literal).
	options := dialectlexer.ForSession(dialect, caps)
	lexr := lexer.NewLexerWithOptions(sql, options)
	statements := make([]string, 0)
	var currentStatement strings.Builder
	state := sqlcompound.New(dialect)
	separator := batchSeparator(dialect)
	terminatorLine := scriptFacts.Get(dialect).scripts.TerminatorLine
	// skippingLine drops the rest of a line: a batch separator's, a
	// terminator line's, and a dump restriction's ([dumprestriction.Opens]).
	skippingLine := false
	// started reports a token of the current statement other than whitespace
	// and comments, so a dump restriction is recognized only before one.
	started := false
	batchStart := 0
	delimiters := delimitedCut{script: script}

	for {
		token := lexr.NextToken()

		if token.Type == lexer.TokenEOF {
			break
		}
		// The semicolon a delimiter is read as reaches the statement after
		// it, which it ends while it holds nothing.
		var cut bool
		if statements, cut = endAtDelimiter(delimiters.at(token.Start), statements, &currentStatement, &state, started); cut {
			started, skippingLine = false, false
		}
		if skippingLine {
			skippingLine = !endsLine(token)
			continue
		}
		if !started && dumprestriction.Opens(token, *lexr) {
			skippingLine = true
			continue
		}
		if endsAtTerminatorLine(sql, token, terminatorLine) {
			statements = endStatement(statements, &currentStatement, &state)
			skippingLine, started = true, false
			continue
		}
		if end, ok := inlineBody(&state, sql, token); ok {
			currentStatement.WriteString(sql[token.Start:end])
			lexr = lexr.Range(end, len(sql))
			started = true
			continue
		}
		started = started || !isTrivia(token)
		if separator != "" && token.MatchIdentifierValue(separator) {
			var handled bool
			statements, batchStart, handled = handleBatchSeparator(
				sql,
				token,
				statements,
				&currentStatement,
				&state,
				batchStart,
			)
			if !handled {
				observeToken(&state, token)
				currentStatement.WriteString(token.Value)
				continue
			}
			skippingLine = true
			started = false
			continue
		}

		if token.Type == lexer.TokenSemicolon {
			if consumeSemicolon(&state, token, &currentStatement) {
				continue
			}

			// Found a statement terminator - add current statement if not empty
			statements = endStatement(statements, &currentStatement, &state)
			started = false
		} else {
			observeToken(&state, token)
			// Add token to current statement
			currentStatement.WriteString(token.Value)
		}
	}

	// Add any remaining statement
	unterminated := ""
	if state.Unterminated() {
		unterminated = strings.TrimSpace(currentStatement.String())
	}
	return endStatement(statements, &currentStatement, &state), unterminated
}

// delimitedCut follows the statements a script delimits itself
// ([clientdelimiter.Script.Statement]) while a reader walks the rewritten
// text token by token. Under a delimiter the script declared, a statement runs
// to the delimiter, whatever a compound body the block tracker reads in it
// holds open, and the next statement starts with no body open.
type delimitedCut struct {
	script clientdelimiter.Script
	// piece is the delimited statement the token before stands in, when
	// inPiece.
	piece   clientdelimiter.Piece
	inPiece bool
}

// delimiterStep is what the script's delimiters do at one token.
type delimiterStep struct {
	// ended is the statement whose delimiter the token stands at or past,
	// when ends.
	ended clientdelimiter.Piece
	// ends reports that the delimiter ends the statement being read before
	// the token.
	ends bool
	// delimiter reports a token of the delimiter itself: the semicolon the
	// rewrite wrote for it, or the white space between the statement's own
	// semicolon and it. It belongs to no statement.
	delimiter bool
	// begins reports that a delimited statement begins at the token, so the
	// statement read before it ends there, as at an Atlas directive.
	begins bool
}

// at is the step at the token that starts at offset of the rewritten text.
// Offsets must not decrease from one call to the next.
func (c *delimitedCut) at(offset int) delimiterStep {
	var step delimiterStep
	if c.inPiece && offset >= c.piece.End {
		step = delimiterStep{ended: c.piece, ends: true, delimiter: offset < c.piece.Next}
		c.inPiece = false
		if step.delimiter {
			return step
		}
	}
	if !c.inPiece {
		c.piece, c.inPiece = c.script.Statement(offset)
		step.begins = c.inPiece && !step.ends
	}
	return step
}

// endAtDelimiter ends the statement being read where step says a delimiter
// ends it, or where a delimited statement begins after a statement that
// started, and reports whether it ended one. A statement of comments alone is
// kept before a delimited statement: they stand above it.
func endAtDelimiter(step delimiterStep, statements []string, current *strings.Builder, state *sqlcompound.State, started bool) ([]string, bool) {
	switch {
	case step.ends:
		return endDelimitedStatement(statements, current, state), true
	case step.begins && started:
		return endStatement(statements, current, state), true
	}
	return statements, false
}

// endDelimitedStatement is [endStatement] at a delimiter the script declared.
// A semicolon the statement ends with is the one written before the delimiter,
// as in `END;//`, which a body the tracker holds open took as its text; the
// statement goes without it, as one a semicolon ends does.
func endDelimitedStatement(statements []string, current *strings.Builder, state *sqlcompound.State) []string {
	text := strings.TrimSuffix(strings.TrimSpace(current.String()), ";")
	current.Reset()
	current.WriteString(text)
	return endStatement(statements, current, state)
}

// endStatement appends the statement current holds to statements, unless it
// holds only white space, and starts the next one.
func endStatement(statements []string, current *strings.Builder, state *sqlcompound.State) []string {
	if stmt := strings.TrimSpace(current.String()); stmt != "" {
		statements = append(statements, stmt)
	}
	current.Reset()
	state.Reset()
	return statements
}

// clientDelimitersFor reads the client delimiter directives of sql as every
// reader of a script reads them ([dialectlexer.ClientDelimiters]): the text
// rewritten into semicolon-terminated SQL, where each part of it stands in
// sql, and the statements sql delimits itself. A directive stands only outside
// a literal, and where a literal ends is the dialect's rule, the one the lexer
// reads the rewritten text with.
func clientDelimitersFor(sql, dialect string, caps capability.Capabilities) clientdelimiter.Script {
	return dialectlexer.ClientDelimiters(sql, dialect, caps)
}

// batchSeparator is the word that ends a batch in the dialect's scripts
// (descriptor.Scripts.BatchSeparator), such as SQL Server's GO, or "" for a
// dialect without one, a blank one and an unknown one.
func batchSeparator(dialect string) string {
	return scriptFacts.Get(dialect).scripts.BatchSeparator
}

// scriptFacts holds what each descriptor states about its dialect's scripts.
// A split asks once per script, and copying the whole descriptor through
// platform.Lookup costs as much as splitting a short one.
var scriptFacts = descriptortable.New(func(described descriptor.Dialect) describedScripts {
	return describedScripts{scripts: described.Scripts}
})

// describedScripts is what [scriptFacts] holds for one dialect: what its
// descriptor states about scripts.
type describedScripts struct {
	scripts descriptor.Scripts
}

// handleBatchSeparator ends the batch at a separator token that stands alone
// on its line, and reports false for one that does not, which is an ordinary
// word of the statement.
func handleBatchSeparator(
	sql string,
	token lexer.Token,
	statements []string,
	currentStatement *strings.Builder,
	state *sqlcompound.State,
	batchStart int,
) ([]string, int, bool) {
	repeatCount, ok := sqlbatch.SeparatorAt(sql, token.Start, token.End)
	if !ok {
		return statements, batchStart, false
	}
	statements, batchStart = appendBatch(statements, batchStart, currentStatement.String(), repeatCount)
	currentStatement.Reset()
	state.Reset()
	return statements, batchStart, true
}

func appendBatch(statements []string, batchStart int, currentStatement string, repeatCount int) ([]string, int) {
	stmt := strings.TrimSpace(currentStatement)
	if stmt != "" {
		statements = append(statements, stmt)
	}
	batch := slices.Clone(statements[batchStart:])
	switch {
	case repeatCount == 0:
		statements = statements[:batchStart]
	case repeatCount > 1:
		for range repeatCount - 1 {
			statements = append(statements, batch...)
		}
	}
	return statements, len(statements)
}

// consumeSemicolon writes a semicolon where it belongs and reports whether the
// statement continues past it.
//
// There are three answers rather than two. Inside a compound body the semicolon
// is body text and the statement goes on. At the end of an ordinary statement
// it is the client's terminator and is dropped. And at the end of a PL/SQL
// routine it is BOTH -- see [sqlcompound.State.TerminatorBelongsToStatement].
func consumeSemicolon(state *sqlcompound.State, token lexer.Token, current *strings.Builder) bool {
	if state.KeepSemicolonInsideStatement() {
		current.WriteString(token.Value)
		return true
	}
	if state.TerminatorBelongsToStatement() {
		current.WriteString(token.Value)
	}
	return false
}

// observeToken feeds an identifier, an operator or a string literal to the
// compound-body state.
// Identifiers carry the keywords the state reads, and a quoted `"BEGIN"`
// arrives with its quotes and is therefore not the keyword. Operators carry
// the braces around a YQL lambda's body; see [sqlcompound.State.Symbol].
func observeToken(state *sqlcompound.State, token lexer.Token) {
	switch token.Type {
	case lexer.TokenIdentifier:
		state.Word(token.Value)
	case lexer.TokenOperator:
		state.Symbol(token.Value)
	case lexer.TokenString:
		state.Literal()
	}
}

// inlineBody reports whether token opens the code of an inline MLE call spec,
// and returns the offset past the code's closing delimiter in sql, the text
// the lexer reads; see [sqlcompound.State.InlineBody]. The code is no SQL, so
// the caller takes it into the statement whole and lexes on from there.
func inlineBody(state *sqlcompound.State, sql string, token lexer.Token) (int, bool) {
	if isTrivia(token) {
		return 0, false
	}
	return state.InlineBody(sql, token.Start)
}

// endsAtTerminatorLine reports whether token opens the dialect's terminator
// line (descriptor.Scripts.TerminatorLine), such as the `/` alone on its line
// that ends a statement in SQL*Plus. The statement before it ends there, and
// the line is sent nowhere.
func endsAtTerminatorLine(sql string, token lexer.Token, terminator string) bool {
	return terminator != "" && !isTrivia(token) && sqlbatch.TerminatorLineAt(sql, token.Start, terminator)
}

// endsLine reports whether token ends a line: whitespace or a comment that
// holds a line break.
func endsLine(token lexer.Token) bool {
	return (token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment) &&
		strings.ContainsAny(token.Value, "\r\n")
}

// isTrivia reports whether token is whitespace or a comment, which start no
// statement.
func isTrivia(token lexer.Token) bool {
	return token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment
}

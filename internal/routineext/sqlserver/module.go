package sqlserver

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/routineext"
	"ptah.run/internal/sqlbatch"
	"ptah.run/internal/sqlcompound"
	"ptah.run/internal/sqlserverbatch"
)

// moduleBody follows the body of a procedure or a trigger to its end. The
// server stores the whole batch as the body, so the END of a block ends it
// only where nothing of the batch follows, or where the file states a
// statement of its own after it.
type moduleBody struct {
	// header reports that the AS that opens a procedure's body is not read
	// yet, and parens counts the parentheses open before it.
	header bool
	parens int
	// previous and beforePrevious are the last two significant tokens read,
	// in upper case.
	previous, beforePrevious string
	blocks, cases            int
	// started reports that the body has a token, and opensWithBlock that the
	// first one opened a block.
	started, opensWithBlock bool
	// closed is the offset after the END that closed the last open block, or
	// 0 while none has, and trailing reports a token other than a semicolon
	// after it.
	closed   int
	trailing bool
	// firstClosed is closed for the first such END, and extended reports a
	// token other than a semicolon after it, so that the body is more than
	// one block.
	firstClosed int
	extended    bool
	// catch reports an END whose CATCH completes the block it closes.
	catch bool
	// lastEnd is the offset after the last significant token.
	lastEnd int
	// bodyStart is where the body's first token stands.
	bodyStart int
}

// collectModule reads a procedure or a trigger from statementStart through the
// end of its body. A procedure's caller stands before its header's AS, a
// trigger's at the first token of its body.
//
// The body runs to a GO line, to the delimiter a script declared or to the end
// of the input. It ends sooner in two places: before a statement that must
// open its batch, which no body holds, and at the END of a body that is one
// BEGIN ... END block, where the statement right after it declares an object
// and no GO line follows, as in a file that writes one object after another.
// A declaration further down such a file, after other statements that follow
// an END, leaves the end untold, and the body is refused. So is a body Ptah
// could not send whole; see [moduleBody.fragment].
func collectModule(p routineext.Cursor, statementStart int, header bool) (string, error) {
	body := &moduleBody{header: header}
	for !p.AtEnd() {
		if err := p.CheckTimeout(); err != nil {
			return "", err
		}
		tok := *p.Current()
		switch {
		case p.Delimited(statementStart):
			return body.fragment(p, statementStart, body.end(tok.Start))
		case p.BatchSeparator() && body.blocks == 0:
			sql, err := body.fragment(p, statementStart, body.end(tok.Start))
			p.Advance()
			return sql, err
		case isSQLServerRoutineTrivia(tok):
			p.Advance()
		case tok.MatchOperatorValue("["):
			body.note("[", tok.End)
			skipSQLServerBracketedIdentifier(p)
			body.lastEnd = p.Previous().End
		case tok.Type == lexer.TokenSemicolon:
			body.previous, body.lastEnd = ";", tok.End
			p.Advance()
		default:
			end, ends, err := body.endsBefore(p, statementStart, tok)
			if err != nil {
				return "", err
			}
			if ends {
				return body.fragment(p, statementStart, end)
			}
			body.read(p.Input(), tok)
			p.Advance()
		}
	}

	if body.blocks > 0 {
		return "", ptaherr.At(p.Current().Start, fmt.Errorf("unterminated CREATE routine body"))
	}
	return body.fragment(p, statementStart, body.end(p.Previous().End))
}

// fragment is the statement from statementStart to end, refused where the
// statement splitter would cut the body: it ends a routine that opens with a
// block at the first semicolon after the END of it, so the statements after
// that semicolon would run on their own when the routine is applied.
func (b *moduleBody) fragment(p routineext.Cursor, statementStart, end int) (string, error) {
	if b.started && !p.SingleBatch() {
		if at, cut := cutInBody(p.Dialect(), p.Input()[b.bodyStart:end]); cut {
			return "", ptaherr.At(b.bodyStart+at, fmt.Errorf("the routine body goes on after a semicolon that follows the END "+
				"of its first block, where `ptah schema apply` and `ptah migrations up` would cut it and run the rest on its own; "+
				"put the whole body inside one BEGIN ... END block, or write GO after the END if the rest is not part of it"))
		}
	}
	return p.Fragment(statementStart, end), nil
}

// cutInBody reports whether the statement splitter would cut a routine with
// this body before its end, and where the first statement it would send on its
// own starts. It reads the body as the splitter does, behind a header.
func cutInBody(dialect, body string) (int, bool) {
	state := sqlcompound.New(dialect)
	for _, word := range []string{"CREATE", "PROCEDURE", "p", "AS"} {
		state.Word(word)
	}
	cut := false
	lexr := lexer.NewLexerWithOptions(body, dialectlexer.Options(dialect))
	for tok := lexr.NextToken(); tok.Type != lexer.TokenEOF; tok = lexr.NextToken() {
		switch {
		case isSQLServerRoutineTrivia(tok):
		case tok.Type == lexer.TokenSemicolon:
			cut = cut || !state.KeepSemicolonInsideStatement()
		case cut:
			return tok.Start, true
		case tok.Type == lexer.TokenIdentifier:
			state.Word(tok.Value)
		case tok.Type == lexer.TokenOperator:
			state.Symbol(tok.Value)
		case tok.Type == lexer.TokenString:
			state.Literal()
		}
	}
	return 0, false
}

// end is where a body that runs to limit ends: at the END of its last block
// where nothing but semicolons and comments follows it.
func (b *moduleBody) end(limit int) int {
	if b.closed > 0 && !b.trailing {
		return b.closed
	}
	return limit
}

// endsBefore reports whether the body ends before the statement tok starts,
// and where.
func (b *moduleBody) endsBefore(p routineext.Cursor, statementStart int, tok lexer.Token) (int, bool, error) {
	if p.SingleBatch() || b.header || !b.started || b.blocks > 0 || b.cases > 0 || !b.statementMayStart() {
		return 0, false, nil
	}
	keyword := strings.ToUpper(tok.Value)
	if !slices.Contains(boundaryKeywords, keyword) {
		return 0, false, nil
	}
	switch {
	case sqlserverbatch.OpensBatch(p.Input()[tok.Start:]):
		return b.end(b.lastEnd), true, nil
	case !declaresObject(p, keyword, tok):
		return 0, false, nil
	// A declaration after an END is one the file may mean on its own. With a
	// GO line or a delimiter further on, the server's reading holds: it is
	// part of the body.
	case b.firstClosed == 0 || p.Terminated(statementStart) || batchEnds(p, tok.Start):
		return 0, false, nil
	case b.opensWithBlock && !b.extended:
		return b.firstClosed, true, nil
	default:
		return 0, false, ptaherr.At(tok.Start, fmt.Errorf("cannot tell where the routine body ends: "+
			"%s follows the END of a block that is not the whole body, and no GO line follows. "+
			"SQL Server reads it as part of the body; write GO where the body ends", keyword))
	}
}

// statementMayStart reports whether the token before the current one leaves
// room for a statement to start: GRANT CREATE TABLE names a permission, and
// WITH GRANT OPTION a clause.
func (b *moduleBody) statementMayStart() bool {
	return !slices.Contains([]string{"GRANT", "DENY", "REVOKE", "WITH", ",", "@", ".", "("}, b.previous)
}

// note records a significant token of value that ends at end.
func (b *moduleBody) note(value string, end int) {
	b.started = b.started || !b.header
	if b.closed > 0 {
		b.trailing = true
	}
	if b.firstClosed > 0 {
		b.extended = true
	}
	b.beforePrevious, b.previous = b.previous, value
	b.lastEnd = end
}

// read takes the significant token tok of input into the body.
func (b *moduleBody) read(input string, tok lexer.Token) {
	value := strings.ToUpper(tok.Value)
	variable := b.previous == "@"
	if b.catch && value == "CATCH" {
		b.note(value, tok.End)
		b.catch = false
		b.close(tok.End)
		return
	}
	first := !b.started && !b.header
	if first {
		b.bodyStart = tok.Start
	}
	previous, beforePrevious := b.previous, b.beforePrevious
	b.note(value, tok.End)
	switch {
	case b.header:
		b.readHeader(value, previous, beforePrevious)
	case tok.Type != lexer.TokenIdentifier || variable:
		return
	default:
		next := sqlServerRawRoutineNextSignificantValue(input, tok.End)
		if first && value == "BEGIN" && sqlcompound.SQLServerBeginOpensBlock(next) {
			b.opensWithBlock = true
		}
		if !trackSQLServerRawRoutineKeyword(value, next, &b.blocks, &b.cases) {
			return
		}
		// END TRY is followed by its CATCH block, and END CATCH closes with
		// the word after it.
		switch next {
		case "TRY":
		case "CATCH":
			b.catch = true
		default:
			b.close(tok.End)
		}
	}
}

// readHeader follows a procedure's header to the AS that opens its body,
// which is neither the AS of EXECUTE AS nor one that precedes a parameter's
// type, as in @a AS INT.
func (b *moduleBody) readHeader(value, previous, beforePrevious string) {
	switch value {
	case "(":
		b.parens++
	case ")":
		b.parens--
	case "AS":
		b.header = b.parens > 0 || previous == "EXECUTE" || previous == "EXEC" || beforePrevious == "@"
	}
}

// close records the END of a block that left none open.
func (b *moduleBody) close(end int) {
	b.closed, b.trailing = end, false
	if b.firstClosed == 0 {
		b.firstClosed = end
	}
}

// batchEnds reports whether a GO line follows the offset from.
func batchEnds(p routineext.Cursor, from int) bool {
	rest := p.Input()[from:]
	batches := sqlbatch.Batches(rest, dialectlexer.Options(p.Dialect()), "GO")
	return len(batches) > 0 && batches[0].End < len(rest)
}

// boundaryKeywords are the words a statement starts with that can end the
// body before it: the ones that open a batch and the declarations.
var boundaryKeywords = []string{"CREATE", "ALTER", "GRANT", "DENY", "REVOKE", "EXEC", "EXECUTE"}

// declaresObject reports whether the statement that starts at tok with
// keyword, one of [boundaryKeywords], is one a schema file may state on its
// own.
func declaresObject(p routineext.Cursor, keyword string, tok lexer.Token) bool {
	switch keyword {
	case "GRANT", "DENY", "REVOKE":
		return true
	}
	words := leadingWords(p.Input()[tok.End:], p.Dialect(), 8)
	switch keyword {
	case "CREATE":
		return len(words) > 0 && !namesTemporary(words)
	case "ALTER":
		return len(words) > 0 &&
			slices.Contains([]string{"TABLE", "SCHEMA", "SEQUENCE", "ROLE", "AUTHORIZATION", "SECURITY"}, words[0]) &&
			!namesTemporary(words)
	default:
		return slices.ContainsFunc(words, declaringCall)
	}
}

// declaringCall reports a word of an EXEC that a schema file declares with:
// the comment procedure, or the text of a CREATE SCHEMA.
func declaringCall(word string) bool {
	return strings.Trim(word, "[]") == "SP_ADDEXTENDEDPROPERTY" || strings.HasPrefix(word, "'CREATE SCHEMA")
}

// namesTemporary reports a temporary table's name, which declares nothing.
func namesTemporary(words []string) bool {
	return slices.ContainsFunc(words, func(word string) bool {
		return strings.HasPrefix(word, "#") || strings.HasPrefix(word, "[#")
	})
}

// leadingWords returns up to limit significant tokens of text, in upper case,
// through the first semicolon.
func leadingWords(text, dialect string, limit int) []string {
	words := make([]string, 0, limit)
	lexr := lexer.NewLexerWithOptions(text, dialectlexer.Options(dialect))
	for tok := lexr.NextToken(); tok.Type != lexer.TokenEOF && len(words) < limit; tok = lexr.NextToken() {
		if tok.Type == lexer.TokenSemicolon {
			break
		}
		if !isSQLServerRoutineTrivia(tok) {
			words = append(words, strings.ToUpper(tok.Value))
		}
	}
	return words
}

package sqlserver

import (
	"fmt"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/routineext"
	"ptah.run/internal/sqlbatch"
	"ptah.run/internal/sqlcompound"
	"ptah.run/internal/sqlserverbatch"
)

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
// could not send whole; see [moduleFragment].
func collectModule(p routineext.Cursor, statementStart int, header bool) (string, error) {
	body := sqlserverbatch.NewBody(header)
	for !p.AtEnd() {
		if err := p.CheckTimeout(); err != nil {
			return "", err
		}
		tok := *p.Current()
		switch {
		case p.Delimited(statementStart):
			return moduleFragment(p, body, statementStart, body.End(tok.Start))
		case p.BatchSeparator() && !body.InBlock():
			sql, err := moduleFragment(p, body, statementStart, body.End(tok.Start))
			p.Advance()
			return sql, err
		}
		end, ends, err := endsBefore(p, body, statementStart, tok)
		if err != nil {
			return "", err
		}
		if ends {
			return moduleFragment(p, body, statementStart, end)
		}
		body.Read(p.Input(), tok)
		p.Advance()
	}

	if body.InBlock() {
		return "", ptaherr.At(p.Current().Start, fmt.Errorf("unterminated CREATE routine body"))
	}
	return moduleFragment(p, body, statementStart, body.End(p.Previous().End))
}

// endsBefore reports whether body ends before the statement tok starts, and
// where ([sqlserverbatch.Body.EndsBefore]). Text that is one batch already
// ends where it does.
func endsBefore(p routineext.Cursor, body *sqlserverbatch.Body, statementStart int, tok lexer.Token) (int, bool, error) {
	if p.SingleBatch() {
		return 0, false, nil
	}
	end, ends, err := body.EndsBefore(p.Input(), tok, func() bool {
		return p.Terminated(statementStart) || batchEnds(p, tok.Start)
	})
	if err != nil {
		return 0, false, ptaherr.At(tok.Start, err)
	}
	return end, ends, nil
}

// moduleFragment is the statement from statementStart to end, refused where
// the statement splitter would cut its body: it ends a routine that opens with
// a block at the first semicolon after the END of it, so the statements after
// that semicolon would run on their own when the routine is applied.
func moduleFragment(p routineext.Cursor, body *sqlserverbatch.Body, statementStart, end int) (string, error) {
	if start, started := body.Start(); started && !p.SingleBatch() {
		if at, cut := cutInBody(p.Dialect(), p.Input()[start:end]); cut {
			return "", ptaherr.At(start+at, fmt.Errorf("the routine body goes on after a semicolon that follows the END "+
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

// batchEnds reports whether a GO line follows the offset from.
func batchEnds(p routineext.Cursor, from int) bool {
	rest := p.Input()[from:]
	batches := sqlbatch.Batches(rest, dialectlexer.Options(p.Dialect()), "GO")
	return len(batches) > 0 && batches[0].End < len(rest)
}

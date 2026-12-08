package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlcompound"
)

// collectTriggerBody reads a trigger's body: a BEGIN ... END block, or, on
// MySQL and MariaDB and in a document read with no dialect, one statement.
//
// MySQL's grammar is `FOR EACH ROW [trigger_order] trigger_body`, where the
// body is any single statement and a compound BEGIN ... END is one form of it.
// Measured on MySQL 8.4.11 and MariaDB 11.8.9, `CREATE TRIGGER tr BEFORE
// INSERT ON a FOR EACH ROW SET NEW.n = NEW.id;` runs, and Atlas CE v1.3.0
// reports the file synced with the database it builds, where the reader
// refused it for want of BEGIN (stokaro/ptah#3915). SQLite's body is always a
// BEGIN ... END block.
func (p *Parser) collectTriggerBody() (string, error) {
	p.skipWhitespace()
	if !p.atTriggerBlock() && (p.dialect == "" || p.target.grammar.Routines.TriggerStatementBody) {
		body := p.collectStatementBody()
		if body == "" {
			return "", ptaherr.At(p.current.Start, fmt.Errorf("expected trigger body"))
		}
		return body, nil
	}
	return p.collectTriggerBlock()
}

// atTriggerBlock reports whether the current token opens a trigger's BEGIN
// ... END block: BEGIN itself, or a label and a colon before it. MySQL 26.10.0
// and MariaDB 12.3.3 create `FOR EACH ROW body: BEGIN ... END body` and store
// the label in ACTION_STATEMENT. Only a dialect whose trigger body may be one
// statement asks it, so a label is read where a block may carry one.
func (p *Parser) atTriggerBlock() bool {
	if p.current.MatchIdentifierValue("BEGIN") {
		return true
	}
	if p.current.Type != lexer.TokenIdentifier {
		return false
	}
	scan := *p.lexer
	colon := nextSignificantToken(&scan)
	begin := nextSignificantToken(&scan)
	return colon.MatchOperatorValue(":") && begin.MatchIdentifierValue("BEGIN")
}

// collectTriggerBlock reads a BEGIN ... END block from the current token up to
// the semicolon that ends the CREATE TRIGGER, and leaves the parser on that
// semicolon. On SQLite the text before BEGIN may hold a WHEN condition written
// without parentheses, which stays in the body.
//
// The block ends where the statement splitter ends the statement, because the
// block tracker of package sqlcompound decides for both which semicolon is
// body text, so the reader and the executor of one script agree on it. An END
// IF, END CASE, END LOOP, END WHILE or END REPEAT closes no block, the END of
// a CASE expression closes the CASE, and an END followed by a label closes the
// block the label names. Ending the block at the first END would cut a body
// holding END IF there and read the words after it as a statement of their
// own.
func (p *Parser) collectTriggerBlock() (string, error) {
	state := sqlcompound.AtTriggerBody(p.dialect)
	var body strings.Builder
	opened := false
	for !p.isAtEnd() {
		if err := p.checkTimeout(); err != nil {
			return "", err
		}
		if p.current.Type == lexer.TokenSemicolon && !state.KeepSemicolonInsideStatement() {
			break
		}
		opened = opened || p.current.MatchIdentifierValue("BEGIN")
		observeCompound(&state, p.current)
		body.WriteString(p.current.Value)
		p.advance()
	}
	if !opened {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected trigger body BEGIN"))
	}
	if state.InsideBody() {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("unterminated trigger body"))
	}
	return strings.TrimSpace(body.String()), nil
}

// observeCompound feeds the block tracker the words and the operators of a
// token.
func observeCompound(state *sqlcompound.State, token lexer.Token) {
	switch token.Type {
	case lexer.TokenIdentifier:
		state.Word(token.Value)
	case lexer.TokenOperator:
		state.Symbol(token.Value)
	}
}

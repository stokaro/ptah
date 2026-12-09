package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlcompound"
)

// collectTriggerBody reads a trigger's body up to the semicolon that ends the
// CREATE TRIGGER, and leaves the parser on that semicolon. The body is a BEGIN
// ... END block, or, on MySQL and MariaDB and in a document read with no
// dialect, one statement, which may be a compound statement written without
// BEGIN.
//
// MySQL's grammar is `FOR EACH ROW [trigger_order] trigger_body`, where the
// body is any single statement and a compound BEGIN ... END is one form of it.
// Measured on MySQL 8.4.11 and MariaDB 11.8.9, `CREATE TRIGGER tr BEFORE
// INSERT ON a FOR EACH ROW SET NEW.n = NEW.id;` runs, and Atlas CE v1.3.0
// reports the file synced with the database it builds (stokaro/ptah#3915). An
// IF, CASE, LOOP, WHILE or REPEAT is a statement too, and MySQL 26.10 and
// MariaDB 12.3 store `FOR EACH ROW IF ... END IF` as written
// (stokaro/ptah#7253). SQLite's body is always a BEGIN ... END block, and the
// text before its BEGIN may hold a WHEN condition written without
// parentheses, which stays in the body.
//
// The body ends where the statement splitter ends the statement, because the
// block tracker of package sqlcompound decides for both which semicolon is
// body text, so the reader and the executor of one script agree on it. An END
// IF, END CASE, END LOOP, END WHILE or END REPEAT closes no BEGIN block, the
// END of a CASE expression closes the CASE, and an END followed by a label
// closes the block the label names. Ending the body at the first END would cut
// a body holding END IF there and read the words after it as a statement of
// their own.
func (p *Parser) collectTriggerBody() (string, error) {
	p.skipWhitespace()
	statementBody := p.dialect == "" || p.target.grammar.Routines.TriggerStatementBody
	state := sqlcompound.AtTriggerBody(p.dialect)
	var body strings.Builder
	opened := false
	bodyStart := p.current.Start
	for !p.isAtEnd() && !p.atBatchEnd() && !p.atDeclaredDelimiter(bodyStart) {
		if err := p.checkTimeout(); err != nil {
			return "", err
		}
		if p.current.Type == lexer.TokenSemicolon && !state.KeepSemicolonInsideStatement() {
			break
		}
		observeCompound(&state, p.current)
		opened = opened || state.BodyOpened()
		body.WriteString(p.current.Value)
		p.advance()
	}
	text := strings.TrimSpace(body.String())
	switch {
	case !statementBody && !opened:
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected trigger body BEGIN"))
	case text == "":
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected trigger body"))
	case state.InsideBody() && !p.atDeclaredDelimiter(bodyStart):
		// A delimiter the script declared ends the body whatever the
		// tracker holds open, as it ends the statement `migrations up`
		// sends.
		return "", ptaherr.At(p.current.Start, fmt.Errorf("unterminated trigger body"))
	}
	return text, nil
}

// observeCompound feeds the block tracker the words, the operators and the
// string literals of a token. A literal completes an operand, after which an
// END closes a CASE expression.
func observeCompound(state *sqlcompound.State, token lexer.Token) {
	switch token.Type {
	case lexer.TokenIdentifier:
		state.Word(token.Value)
	case lexer.TokenOperator:
		state.Symbol(token.Value)
	case lexer.TokenString:
		state.Literal()
	}
}

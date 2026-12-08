// Package compound follows the blocks of a compound statement in the SQL/PSM
// form: the bodies of MySQL and MariaDB routines and triggers, and SQL-standard
// BEGIN ATOMIC function bodies. The statement splitter's reader of a trigger
// body written without BEGIN, the SQL parser's BEGIN ATOMIC reader, the MySQL
// routine reader and the MySQL routine statement splitter all read a body's
// blocks through [Blocks], so none of them closes a block another leaves
// open.
package compound

import (
	"strings"

	"ptah.run/internal/lexer"
)

// construct is a compound construct open in a body.
type construct uint8

const (
	// constructBlock is BEGIN, IF, LOOP, REPEAT, or a WHILE or FOR past its
	// DO: END closes it, followed by the keyword that opened it except after
	// BEGIN.
	constructBlock construct = iota
	// constructLoopHeader is a WHILE or a FOR whose header has not reached its
	// DO.
	constructLoopHeader
	// constructCaseStatement is a CASE that starts a statement, closed by END
	// CASE.
	constructCaseStatement
	// constructCaseExpression is a CASE inside an expression, closed by END
	// alone. Its THEN and ELSE start no statement, so an IF or a REPEAT after
	// one is the function.
	constructCaseExpression
)

// Blocks follows the blocks a compound statement opens and closes, word by
// word, from the first word of a body. Its zero value is not ready: start
// from [NewBlocks].
//
// A BEGIN, an IF, a REPEAT, a CASE statement and a MariaDB FOR open a block
// only where a statement starts, which a word's position decides without
// reading ahead:
// at the body's first word, after a semicolon, after BEGIN, LOOP, REPEAT and
// the DO of a WHILE or a FOR, after a label's colon, after a THEN or an ELSE
// outside a CASE expression, and at the statement of a DECLARE ... HANDLER.
// So the functions IF(a, b, c) and REPEAT(s, n), the guard of DROP TABLE IF
// EXISTS, and an IF whose condition starts with a parenthesis, IF (SELECT
// COUNT(*) FROM t) > 0 THEN, are each read for what they are. A reader that
// told the IF() function from an IF statement by the THEN after a closing
// parenthesis read `IF (a) OR (b) THEN` as the function, and the routine's
// END IF closed a block that was not open (stokaro/ptah#7262).
//
// An END closes the innermost open construct where a statement starts, inside
// a CASE expression, and after the UNTIL of a REPEAT. The IF, CASE, LOOP,
// WHILE, REPEAT or FOR right after it names what it closed and opens nothing;
// after a comma or an operator, a CASE opens the next expression. BEGIN and
// END are not reserved in MySQL or MariaDB, so either may name a column:
// `SELECT begin FROM t` opens nothing, and `SET x = (SELECT end FROM t)`
// closes nothing (stokaro/ptah#7282). Inside a CASE expression and an UNTIL
// condition an END closes only after a complete operand: where an operand
// starts, after a word that [takesOperand] lists or a punctuation token other
// than a closing parenthesis, it is a column, as in `CASE WHEN end < NOW()`.
// A word after an @ or a dot is a name and never a keyword: `SET @case = 1`
// opens nothing, and `t.end` closes nothing. So an END closes after a literal,
// and a reader feeds every literal through [Blocks.Literal] or [Blocks.Token];
// a reader that dropped the string of `ELSE 'y' END` would read the END as a
// column.
type Blocks struct {
	open []construct
	// start records that the next word starts a statement.
	start bool
	// labelable records that the last word started a statement, so a colon
	// after it ends a label.
	labelable bool
	// afterBegin records that the last word was BEGIN or BEGIN NOT, so an
	// ATOMIC or a NOT after it leaves the first statement still to start.
	afterBegin bool
	// trailer records an END that closed a construct, so an IF, CASE, LOOP,
	// WHILE, REPEAT or FOR after it names what the END closed and opens
	// nothing.
	trailer bool
	// untilDepth is the depth of the REPEAT whose UNTIL condition is being
	// read, zero outside one. The REPEAT's END follows the condition with no
	// statement start before it, and an END of a CASE expression inside the
	// condition stands deeper, so only an END at this depth closes the REPEAT.
	untilDepth int
	// name records an @ or a dot as the last token, after which a word names a
	// variable, a host or a column.
	name bool
	// operand records that the last token leaves an operand to read, so an END
	// next is a column.
	operand bool
	handler handlerHeader
}

// NewBlocks returns a Blocks that stands at the first word of a body, where a
// statement starts.
func NewBlocks() Blocks {
	return Blocks{start: true}
}

// Depth returns the number of constructs open: zero before the first one opens
// and after the END that closes the outermost one.
func (b *Blocks) Depth() int {
	return len(b.open)
}

// Word reads one word of the body, in upper case. A quoted name is a word
// that no keyword this reads matches, and it completes an operand as a column
// does.
func (b *Blocks) Word(value string) {
	if b.name {
		b.name = false
		b.operand = false
		return
	}
	operand := b.operand
	b.operand = takesOperand(value)
	start := b.handler.word(value) || b.start
	b.start = false
	b.labelable = start
	afterBegin := b.afterBegin
	b.afterBegin = false
	if b.trailer {
		b.trailer = false
		if closesWithKeyword(value) {
			return
		}
	}
	if start && value == "DECLARE" {
		b.handler.stage = handlerDeclare
	}
	switch value {
	case "ATOMIC", "NOT":
		// BEGIN ATOMIC and MariaDB's BEGIN NOT ATOMIC.
		b.start = afterBegin
		b.afterBegin = afterBegin && value == "NOT"
	case "DO":
		if b.top() == constructLoopHeader {
			b.open[len(b.open)-1] = constructBlock
			b.start = true
		}
	case "THEN", "ELSE":
		b.start = b.top() != constructCaseExpression
	case "UNTIL":
		// The UNTIL of a REPEAT follows a semicolon. Anywhere else it names a
		// column, and `SELECT until FROM t ORDER BY end` holds no condition.
		if start {
			b.untilDepth = len(b.open)
		}
	case "END":
		if start || (!operand && b.endable()) {
			b.closeInnermost()
		}
	default:
		if start {
			b.openStatement(value)
		} else {
			b.openWithin(value)
		}
	}
}

// endable reports whether an END after a complete operand closes the innermost
// construct: inside a CASE expression, and at the depth of the REPEAT whose
// UNTIL condition is being read. Elsewhere only an END that starts a statement
// closes one.
func (b *Blocks) endable() bool {
	return b.top() == constructCaseExpression || (b.untilDepth > 0 && len(b.open) == b.untilDepth)
}

// closeInnermost closes the innermost open construct at its END.
func (b *Blocks) closeInnermost() {
	b.open = b.open[:max(len(b.open)-1, 0)]
	b.trailer = true
	if len(b.open) < b.untilDepth {
		b.untilDepth = 0
	}
}

// openStatement opens the construct value opens where it starts a statement.
func (b *Blocks) openStatement(value string) {
	switch value {
	case "BEGIN":
		b.open = append(b.open, constructBlock)
		b.start = true
		b.afterBegin = true
	case "FOR":
		b.open = append(b.open, constructLoopHeader)
	case "IF":
		b.open = append(b.open, constructBlock)
	case "REPEAT":
		b.open = append(b.open, constructBlock)
		b.start = true
	case "CASE":
		b.open = append(b.open, constructCaseStatement)
	default:
		b.openAnywhere(value)
	}
}

// openWithin opens the construct value opens inside a statement: a CASE there
// is an expression, and a BEGIN, an IF, a REPEAT or a FOR opens nothing.
func (b *Blocks) openWithin(value string) {
	if value == "CASE" {
		b.open = append(b.open, constructCaseExpression)
		return
	}
	b.openAnywhere(value)
}

// openAnywhere opens the construct a LOOP or a WHILE opens wherever it
// stands. Both are reserved, so neither names a column.
func (b *Blocks) openAnywhere(value string) {
	switch value {
	case "LOOP":
		b.open = append(b.open, constructBlock)
		b.start = true
	case "WHILE":
		b.open = append(b.open, constructLoopHeader)
	}
}

// Token reads one lexer token of the body: a word, a punctuation token, a
// string literal or a semicolon. Whitespace and comments change nothing.
func (b *Blocks) Token(tok lexer.Token) {
	switch tok.Type {
	case lexer.TokenIdentifier:
		b.Word(strings.ToUpper(tok.Value))
	case lexer.TokenOperator:
		b.Symbol(tok.Value)
	case lexer.TokenString:
		b.Literal()
	case lexer.TokenSemicolon:
		b.Semicolon()
	}
}

// Symbol reads one punctuation token other than a semicolon. A colon after a
// word that started a statement ends a label, and the statement it names
// starts next. So does a colon where a statement starts: a scanner that does
// not feed quoted names gives no word for a label written `l`. No END keyword
// follows punctuation, so after `END,` a CASE opens the next expression.
func (b *Blocks) Symbol(value string) {
	b.start = value == ":" && (b.labelable || b.start)
	b.labelable = false
	b.afterBegin = false
	b.trailer = false
	b.name = value == "@" || value == "."
	b.operand = value != ")"
	b.handler.symbol(value)
}

// Literal reads one string literal, which completes an operand: the END of
// `ELSE 'y' END` closes the CASE expression.
func (b *Blocks) Literal() {
	b.start = false
	b.labelable = false
	b.afterBegin = false
	b.trailer = false
	b.name = false
	b.operand = false
}

// Semicolon reads a semicolon, after which a statement starts.
func (b *Blocks) Semicolon() {
	b.start = true
	b.labelable = false
	b.afterBegin = false
	b.trailer = false
	b.name = false
	b.operand = false
	b.untilDepth = 0
	b.handler = handlerHeader{}
}

// top returns the innermost open construct, or constructBlock when none is.
func (b *Blocks) top() construct {
	if len(b.open) == 0 {
		return constructBlock
	}
	return b.open[len(b.open)-1]
}

// takesOperand reports whether value is a reserved word that an operand
// follows: the words of a CASE expression and of an UNTIL condition, the word
// operators of a condition, and the SELECT of a subquery. None of them ends an
// operand, so the closing
// END of a CASE expression never follows one, and an END there is a column.
// MySQL 8.4 and MariaDB 11.8 create `CASE end WHEN NULL THEN 1 ELSE end END`
// and `CASE WHEN a = 1 AND end IS NULL THEN 1 END` whole.
func takesOperand(value string) bool {
	switch value {
	case "CASE", "WHEN", "THEN", "ELSE", "UNTIL", "AND", "OR", "XOR", "NOT", "LIKE", "REGEXP", "RLIKE", "BETWEEN", "DIV", "SELECT":
		return true
	default:
		return false
	}
}

// closesWithKeyword reports whether value, read after an END, names the kind
// of construct that END closed.
func closesWithKeyword(value string) bool {
	switch value {
	case "IF", "CASE", "LOOP", "WHILE", "REPEAT", "FOR":
		return true
	default:
		return false
	}
}

// handlerStage is where a DECLARE stands relative to the statement a handler
// runs.
type handlerStage uint8

const (
	// handlerNone is outside a DECLARE ... HANDLER header.
	handlerNone handlerStage = iota
	// handlerDeclare follows a DECLARE that starts a statement.
	handlerDeclare
	// handlerFor follows the HANDLER of a DECLARE.
	handlerFor
	// handlerConditions follows the FOR of a handler, among its conditions.
	handlerConditions
)

// handlerHeader follows `DECLARE {CONTINUE | EXIT | UNDO} HANDLER FOR
// condition [, condition] ... statement` to the statement, which may be an IF,
// a CASE or a loop written without BEGIN. A condition is an error number, a
// SQLSTATE [VALUE] string, SQLWARNING, NOT FOUND, SQLEXCEPTION or a condition
// name, and every scanner gives an error number as a word.
//
// The statement starts at the first word after a whole condition with no comma
// between them, and at any word that starts a statement and names no
// condition: IF, CASE, LOOP, WHILE, REPEAT, FOR, BEGIN and the words
// [handlerStatementWord] lists. Read as a condition name, the SELECT of
// `FOR SQLEXCEPTION SELECT IF(1, 2, 3)` leaves the IF() call to open a block
// that no END closes.
type handlerHeader struct {
	stage handlerStage
	// whole records a whole condition since the last comma: a condition name,
	// an error number, SQLWARNING, SQLEXCEPTION or NOT FOUND.
	whole bool
}

// word reads one word and reports whether it starts the handler's statement.
func (h *handlerHeader) word(value string) bool {
	switch h.stage {
	case handlerDeclare:
		if value == "HANDLER" {
			h.stage = handlerFor
		}
	case handlerFor:
		h.stage = handlerNone
		if value == "FOR" {
			h.stage = handlerConditions
			h.whole = false
		}
	case handlerConditions:
		switch {
		case h.whole || value == "BEGIN" || closesWithKeyword(value) || handlerStatementWord(value):
			h.stage = handlerNone
			return true
		case handlerConditionWord(value):
			h.whole = value == "SQLWARNING" || value == "SQLEXCEPTION" || value == "FOUND"
		default:
			h.whole = true
		}
	}
	return false
}

// symbol reads one punctuation token: a comma starts the next condition.
func (h *handlerHeader) symbol(value string) {
	if value == "," {
		h.whole = false
	}
}

// handlerConditionWord reports whether value is a keyword of a handler's
// condition rather than a condition name.
func handlerConditionWord(value string) bool {
	switch value {
	case "SQLSTATE", "VALUE", "SQLWARNING", "NOT", "FOUND", "SQLEXCEPTION":
		return true
	default:
		return false
	}
}

// handlerStatementWord reports whether value starts a statement a handler may
// run. Each is reserved in MySQL and MariaDB, so none names a condition, except
// DO, which a condition is not named in practice. A statement after a SQLSTATE
// string starts with no comma and no whole condition before it, since the
// handler does not read the string.
func handlerStatementWord(value string) bool {
	switch value {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE", "SET", "CALL", "RETURN", "DO",
		"LEAVE", "ITERATE", "SIGNAL", "RESIGNAL", "WITH", "VALUES", "TABLE", "FETCH":
		return true
	default:
		return false
	}
}

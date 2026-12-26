package sqlcompound

import "ptah.run/core/platform/descriptor"

// plainBlock follows a BEGIN ... END body that holds plain SQL statements,
// each ended by a semicolon: a PostgreSQL routine's BEGIN ATOMIC body and a
// SQLite trigger's body. No block nests in one, so BEGIN is a name wherever it
// stands, and an END closes the body only as the first word of a statement.
// Anywhere else an END ends a CASE expression or is a name, as in NEW.end.
type plainBlock struct {
	open bool
	// started records that a statement of the body has a token.
	started bool
	closed  bool
}

// word reads one word of the body.
func (b *plainBlock) word(value string) {
	b.closed = b.closed || !b.started && value == "END"
	b.started = true
}

// token reads a token of the body that is no word.
func (b *plainBlock) token() { b.started = true }

// semicolon reads a semicolon and reports whether it is body text.
func (b *plainBlock) semicolon() bool {
	b.started = false
	return !b.closed
}

// openPlainBlock enters the body of a CREATE whose bodies are plain blocks.
func (s *State) openPlainBlock() {
	s.inCompoundCreate = true
	s.plain = plainBlock{open: true}
}

// observePlainBlockHeader watches the header of a CREATE in a grammar whose
// bodies are plain blocks for the word that opens one. begin is not reserved
// on these engines, so it may name a parameter, a column or a table there,
// and only its position makes it a keyword.
//
// A routine's body starts with BEGIN ATOMIC, outside the parentheses that
// hold its parameters. A trigger's body starts with the BEGIN after its table:
// after ON and the table's name, outside parentheses, and not as the column of
// a NEW.begin in the WHEN condition between the two.
func (s *State) observePlainBlockHeader(value string) {
	if s.headerParens > 0 {
		return
	}
	switch s.bodies {
	case descriptor.BodiesSQLStandard:
		if value == "ATOMIC" && s.before == wordToken("BEGIN") {
			s.openPlainBlock()
		}
	case descriptor.BodiesTriggerBlock:
		switch {
		case !s.triggerTable:
			s.triggerTable = value == "ON"
		case value == "BEGIN" && !s.before.precedesName():
			s.openPlainBlock()
		}
	}
}

// plainBlocks reports whether the dialect's bodies are plain blocks.
func (s State) plainBlocks() bool {
	return s.bodies == descriptor.BodiesSQLStandard || s.bodies == descriptor.BodiesTriggerBlock
}

// token is one word, upper-cased, or one punctuation token. The zero value is
// the start of a statement, and any literal.
type token struct {
	text   string
	symbol bool
	// variable marks the name of a T-SQL variable, the word after an @, which
	// is no keyword: @end closes no block.
	variable bool
}

func wordToken(text string) token { return token{text: text} }

// precedesName reports whether the word after t names something, so a BEGIN
// or an END there is no keyword: after a dot, a comma, an opening parenthesis
// or an operator, and after a word that a name or an expression follows. A
// closing parenthesis ends an expression, and a colon ends a label.
func (t token) precedesName() bool {
	if t.symbol {
		return t.text != ")" && t.text != ":"
	}
	switch t.text {
	case "OF", "ON", "EXISTS", "SELECT", "DISTINCT", "SET", "WHERE", "AND", "OR", "NOT", "BY", "FROM", "JOIN", "INTO", "UPDATE", "TABLE":
		return true
	default:
		return false
	}
}

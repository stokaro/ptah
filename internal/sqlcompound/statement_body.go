package sqlcompound

// MySQL's trigger grammar is `FOR EACH ROW [{FOLLOWS | PRECEDES} name]
// trigger_body`, where the body is any one statement. A compound statement is
// one, so the body may be an IF, a CASE, a LOOP, a WHILE or a REPEAT written
// without BEGIN, the last three with a label, and its semicolons are body
// text up to the END that closes it. MySQL 26.10 and MariaDB 12.3 create
// `FOR EACH ROW IF NEW.a > 1 THEN SET NEW.n = 'x'; END IF` and store the
// statement in ACTION_STATEMENT. A splitter that reads only BEGIN ... END
// bodies ends that trigger at its first semicolon and sends `END IF` as a
// statement of its own (stokaro/ptah#7253).

// triggerStage is where a CREATE TRIGGER's header stands relative to the
// first word of its body.
type triggerStage uint8

const (
	// triggerBeforeRow is anywhere before FOR EACH ROW.
	triggerBeforeRow triggerStage = iota
	// triggerFor and triggerEach follow FOR and FOR EACH.
	triggerFor
	triggerEach
	// triggerBody stands at the first word of the body.
	triggerBody
	// triggerOrder follows FOLLOWS or PRECEDES, whose trigger name comes next.
	triggerOrder
	// triggerWord follows a first word that a colon would make a label.
	triggerWord
	// triggerLabel follows a label and its colon.
	triggerLabel
	// triggerRead has read the first word of the body, or the colon that ends
	// a label, and watches nothing more.
	triggerRead
)

// triggerHeader follows a CREATE TRIGGER's header to the first word of its
// body, to tell a body that is one compound statement from one that is a plain
// statement.
type triggerHeader struct {
	stage triggerStage
}

// word reads one word of the header and reports whether it opens a body that
// is one compound statement. A BEGIN is not one: the caller opens it as a block
// wherever the header has it.
//
// A trigger named after FOLLOWS or PRECEDES may be quoted, and a scanner that
// does not feed quoted names gives the body's first word next. IF, CASE, LOOP,
// WHILE and REPEAT are reserved, so no unquoted trigger name is one of them,
// and read there each opens the body.
func (h *triggerHeader) word(value string) bool {
	switch h.stage {
	case triggerBody:
		switch {
		case opensCompoundStatement(value):
			h.stage = triggerRead
			return true
		case value == "FOLLOWS" || value == "PRECEDES":
			h.stage = triggerOrder
		default:
			h.stage = triggerWord
		}
	case triggerOrder:
		if opensCompoundStatement(value) {
			h.stage = triggerRead
			return true
		}
		h.stage = triggerBody
	case triggerLabel:
		h.stage = triggerRead
		return opensCompoundStatement(value)
	case triggerWord, triggerRead:
		h.stage = triggerRead
	default:
		h.stage = nextRowStage(h.stage, value)
	}
	return false
}

// symbol reads one punctuation token of the header. A colon after the body's
// first word makes that word a label. It may also follow a quoted trigger
// name that a scanner did not feed, where the word before it was read as the
// name; MySQL's body starts with no colon, so the colon still ends a label.
func (h *triggerHeader) symbol(value string) {
	switch h.stage {
	case triggerWord, triggerBody:
		if value == ":" {
			h.stage = triggerLabel
			return
		}
		h.stage = triggerRead
	case triggerLabel:
		h.stage = triggerRead
	}
}

// nextRowStage advances the search for FOR EACH ROW by one word.
func nextRowStage(stage triggerStage, value string) triggerStage {
	switch {
	case value == "FOR":
		return triggerFor
	case stage == triggerFor && value == "EACH":
		return triggerEach
	case stage == triggerEach && value == "ROW":
		return triggerBody
	default:
		return triggerBeforeRow
	}
}

// opensCompoundStatement reports whether a trigger body that starts with
// value, or with a label and value, is one compound statement without BEGIN.
// A BEGIN is opened as every BEGIN is. MySQL labels only LOOP, WHILE and
// REPEAT among these, and refuses a labeled IF or CASE whatever this reads.
func opensCompoundStatement(value string) bool {
	switch value {
	case "IF", "CASE", "LOOP", "WHILE", "REPEAT":
		return true
	default:
		return false
	}
}

// construct is a compound construct open in a statement body.
type construct uint8

const (
	// constructBlock is BEGIN, IF, LOOP or REPEAT: END closes it, followed by
	// the keyword that opened it except after BEGIN.
	constructBlock construct = iota
	// constructWhile is a WHILE whose condition has not reached its DO.
	constructWhile
	// constructCaseStatement is a CASE that starts a statement, closed by END
	// CASE.
	constructCaseStatement
	// constructCaseExpression is a CASE inside an expression, closed by END
	// alone. Its THEN and ELSE start no statement, so an IF or a REPEAT after
	// one is the function. No IF, CASE, LOOP, WHILE or REPEAT can follow its
	// END, so reading one there as a trailer changes nothing.
	constructCaseExpression
)

// statementBody follows a body that is one compound statement, from its first
// word to the END that closes it.
//
// Every END that does not close a CASE expression closes the innermost open
// construct, so the body ends when that END empties the stack; the IF, CASE,
// LOOP, WHILE or REPEAT after it names what it closed and opens nothing. IF and
// REPEAT open a block only where a statement starts: the function IF(a, b, c),
// the function REPEAT(s, n) and the guard of DROP TABLE IF EXISTS stand
// inside a statement. A statement starts at the body's first word, after a
// semicolon, after BEGIN, LOOP, REPEAT, a WHILE's DO, a label's colon, and
// after a THEN or an ELSE outside a CASE expression. Inside parentheses only a
// CASE expression has a THEN, so no statement starts there.
type statementBody struct {
	open []construct
	// start records that the next word starts a statement.
	start bool
	// labelable records that the last word started a statement, so a colon
	// after it ends a label.
	labelable bool
	// trailer records an END, so an IF, CASE, LOOP, WHILE or REPEAT after it
	// names what the END closed and opens nothing.
	trailer bool
	closed  bool
}

// word reads one word of the body.
func (b *statementBody) word(value string) {
	start := b.start
	b.start = false
	b.labelable = start
	if b.closed {
		return
	}
	if b.trailer {
		b.trailer = false
		if isEndContinuationKeyword(value) {
			return
		}
	}
	switch value {
	case "BEGIN", "LOOP":
		b.open = append(b.open, constructBlock)
		b.start = true
	case "WHILE":
		b.open = append(b.open, constructWhile)
	case "DO":
		if b.top() == constructWhile {
			b.open[len(b.open)-1] = constructBlock
			b.start = true
		}
	case "IF":
		if start {
			b.open = append(b.open, constructBlock)
		}
	case "REPEAT":
		if start {
			b.open = append(b.open, constructBlock)
			b.start = true
		}
	case "CASE":
		if start {
			b.open = append(b.open, constructCaseStatement)
		} else {
			b.open = append(b.open, constructCaseExpression)
		}
	case "THEN", "ELSE":
		b.start = b.top() != constructCaseExpression
	case "END":
		b.end()
	}
}

// end closes the innermost open construct.
func (b *statementBody) end() {
	b.open = b.open[:max(len(b.open)-1, 0)]
	b.trailer = true
	b.closed = len(b.open) == 0
}

// top returns the innermost open construct, or constructBlock when none is.
func (b *statementBody) top() construct {
	if len(b.open) == 0 {
		return constructBlock
	}
	return b.open[len(b.open)-1]
}

// symbol reads one punctuation token of the body. A colon after a word that
// started a statement ends a label, and the statement it names starts next.
func (b *statementBody) symbol(value string) {
	b.start = value == ":" && b.labelable
	b.labelable = false
}

// semicolon reads a semicolon and reports whether it is body text: one that
// ends a statement inside the body rather than the trigger after it.
func (b *statementBody) semicolon() bool {
	if b.closed {
		return false
	}
	b.start = true
	b.labelable = false
	b.trailer = false
	return true
}

package sqlcompound

import "ptah.run/internal/routineext/compound"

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
	// eventBeforeDo is anywhere in an event's header before its DO, after
	// which the event's body starts as a trigger's does after FOR EACH ROW.
	eventBeforeDo
)

// triggerHeader follows a CREATE TRIGGER's header to the first word of its
// body, to tell a body that is one compound statement from one that is a
// BEGIN block and from one that is a plain statement. It reads the header of a
// MySQL CREATE EVENT or ALTER EVENT the same way, from the DO.
type triggerHeader struct {
	stage triggerStage
}

// word reads one word of the header and reports what it opens.
//
// A trigger named after FOLLOWS or PRECEDES may be quoted, and a scanner that
// does not feed quoted names gives the body's first word next. IF, CASE, LOOP,
// WHILE, REPEAT and BEGIN are reserved, so no unquoted trigger name is one of
// them, and read there each opens the body.
func (h *triggerHeader) word(value string) bodyOpening {
	switch h.stage {
	case triggerBody:
		if opening := openingOf(value); opening != opensNothing {
			h.stage = triggerRead
			return opening
		}
		h.stage = triggerWord
		if value == "FOLLOWS" || value == "PRECEDES" {
			h.stage = triggerOrder
		}
	case triggerOrder:
		if opening := openingOf(value); opening != opensNothing {
			h.stage = triggerRead
			return opening
		}
		h.stage = triggerBody
	case triggerLabel:
		h.stage = triggerRead
		return openingOf(value)
	case triggerWord, triggerRead:
		h.stage = triggerRead
	case eventBeforeDo:
		if value == "DO" {
			h.stage = triggerBody
		}
	default:
		h.stage = nextRowStage(h.stage, value)
	}
	return opensNothing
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

// bodyOpening is what the word a header reads opens.
type bodyOpening uint8

const (
	// opensNothing is a word of the header, or of a body that is a plain
	// statement.
	opensNothing bodyOpening = iota
	// opensBlock is the BEGIN that starts a body.
	opensBlock
	// opensStatement is the first word of a body that is one compound
	// statement written without BEGIN, or of its label.
	opensStatement
)

// openingOf is what a body that starts with value, or with a label and value,
// opens.
func openingOf(value string) bodyOpening {
	switch {
	case value == "BEGIN":
		return opensBlock
	case opensCompoundStatement(value):
		return opensStatement
	default:
		return opensNothing
	}
}

// opensCompoundStatement reports whether a trigger body that starts with
// value, or with a label and value, is one compound statement without BEGIN.
// A BEGIN is opened as every BEGIN is. FOR is MariaDB's loop. MySQL labels
// only LOOP, WHILE and REPEAT among these, and refuses a labeled IF or CASE
// whatever this reads.
func opensCompoundStatement(value string) bool {
	switch value {
	case "IF", "CASE", "LOOP", "WHILE", "REPEAT", "FOR":
		return true
	default:
		return false
	}
}

// statementBody follows a body that is one compound statement, a MySQL BEGIN
// block among them, from its first word to the END that closes it, through the
// block reader every compound body reader shares ([compound.Blocks]). The body
// ends when an END leaves no construct open.
type statementBody struct {
	blocks compound.Blocks
	closed bool
}

// newStatementBody returns a statementBody at the first word of its body.
func newStatementBody() statementBody {
	return statementBody{blocks: compound.NewBlocks()}
}

// word reads one word of the body.
func (b *statementBody) word(value string) {
	if b.closed {
		return
	}
	b.blocks.Word(value)
	b.closed = value == "END" && b.blocks.Depth() == 0
}

// symbol reads one punctuation token of the body.
func (b *statementBody) symbol(value string) {
	if !b.closed {
		b.blocks.Symbol(value)
	}
}

// literal reads one string literal of the body.
func (b *statementBody) literal() {
	if !b.closed {
		b.blocks.Literal()
	}
}

// semicolon reads a semicolon and reports whether it is body text: one that
// ends a statement inside the body rather than the trigger after it.
func (b *statementBody) semicolon() bool {
	if b.closed {
		return false
	}
	b.blocks.Semicolon()
	return true
}

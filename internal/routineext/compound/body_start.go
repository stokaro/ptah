package compound

import (
	"slices"
	"strings"

	"ptah.run/internal/lexer"
)

// Start says where a routine's body starts, relative to the token just read.
type Start uint8

const (
	// NotYet says the body has not started.
	NotYet Start = iota
	// AtToken says the body starts at the token just read.
	AtToken
	// AtLabel says the body starts at its label: the word two significant
	// tokens back, before the colon before the token just read.
	AtLabel
	// AtPrevious says the body starts at the AS before the string just read,
	// the source of a routine in another language.
	AtPrevious
)

// BodyStart finds the token that starts the body of a MySQL or MariaDB
// routine, read one significant token at a time from the token after the
// routine's parameter list. Whitespace and comments are not read. The routine
// reader asks it where a body starts, and the statement splitter asks it
// whether a body written without BEGIN starts with a compound statement, so
// the two cannot disagree about where the header ends.
//
// A procedure's body starts at the first token past its characteristics:
// COMMENT and LANGUAGE with the token after each, [NOT] DETERMINISTIC,
// CONTAINS SQL, NO SQL, READS SQL DATA, MODIFIES SQL DATA and SQL SECURITY
// with the word after it. A procedure body that starts with AS is read the way
// a function's is. A function's body starts at the first IF, CASE, LOOP,
// WHILE, REPEAT, FOR, BEGIN or RETURN, at a label before BEGIN, LOOP, WHILE,
// REPEAT or FOR, or at an AS before the string that holds a source in another
// language. FOR is MariaDB's loop. The RETURNS type before it holds none of
// those words.
type BodyStart struct {
	// characteristics records that a procedure's characteristics are read.
	characteristics bool
	// take counts the tokens the characteristic being read still takes.
	take int
	// optional lists the keywords the characteristic may still take, in order.
	optional []string
	// security records an SQL that SECURITY and one more word may follow.
	security bool
	// word records that the last token was a word, which a colon makes a label.
	word bool
	// label records a word and a colon: BEGIN, LOOP, WHILE or REPEAT next
	// starts the body at that word.
	label bool
	// as records that the last token was AS.
	as   bool
	done bool
}

// ProcedureBodyStart returns a BodyStart for a procedure, at the token after
// its parameter list.
func ProcedureBodyStart() BodyStart {
	return BodyStart{characteristics: true}
}

// FunctionBodyStart returns a BodyStart for a function, at the token after its
// parameter list.
func FunctionBodyStart() BodyStart {
	return BodyStart{}
}

// Token reads one lexer token. Whitespace and comments are not significant
// and read as [NotYet].
func (b *BodyStart) Token(tok lexer.Token) Start {
	switch tok.Type {
	case lexer.TokenWhitespace, lexer.TokenComment, lexer.TokenEOF:
		return NotYet
	case lexer.TokenIdentifier:
		return b.Word(strings.ToUpper(tok.Value))
	case lexer.TokenString:
		return b.Literal()
	default:
		return b.Symbol(tok.Value)
	}
}

// Word reads one word, in upper case.
func (b *BodyStart) Word(value string) Start {
	if b.done {
		return NotYet
	}
	if b.characteristics {
		return b.characteristicWord(value)
	}
	label := b.label
	b.label, b.as, b.word = false, false, true
	switch {
	case label && slices.Contains([]string{"BEGIN", "LOOP", "WHILE", "REPEAT", "FOR"}, value):
		b.done = true
		return AtLabel
	case slices.Contains([]string{"IF", "CASE", "LOOP", "WHILE", "REPEAT", "FOR", "BEGIN", "RETURN"}, value):
		b.done = true
		return AtToken
	}
	b.as = value == "AS"
	return NotYet
}

// Symbol reads one punctuation token, a semicolon among them.
func (b *BodyStart) Symbol(value string) Start {
	if b.done {
		return NotYet
	}
	if b.characteristics {
		return b.characteristicOther()
	}
	b.label = b.word && value == ":"
	b.word, b.as = false, false
	return NotYet
}

// Literal reads one string.
func (b *BodyStart) Literal() Start {
	if b.done {
		return NotYet
	}
	if b.characteristics {
		return b.characteristicOther()
	}
	as := b.as
	b.label, b.word, b.as = false, false, false
	if as {
		b.done = true
		return AtPrevious
	}
	return NotYet
}

// characteristicWord reads one word, in upper case, of a procedure's
// characteristics.
func (b *BodyStart) characteristicWord(value string) Start {
	if b.taken(value) {
		return NotYet
	}
	switch value {
	case "COMMENT", "LANGUAGE":
		b.take = 1
	case "NOT":
		b.optional = []string{"DETERMINISTIC"}
	case "NO", "CONTAINS":
		b.optional = []string{"SQL"}
	case "READS", "MODIFIES":
		b.optional = []string{"SQL", "DATA"}
	case "SQL":
		b.security = true
	case "DETERMINISTIC":
	case "AS":
		b.characteristics = false
		b.as = true
	default:
		b.done = true
		return AtToken
	}
	return NotYet
}

// characteristicOther reads one significant token of a procedure's
// characteristics that is not a word: the string after COMMENT, or the first
// token of the body.
func (b *BodyStart) characteristicOther() Start {
	if b.taken("") {
		return NotYet
	}
	b.done = true
	return AtToken
}

// taken reports whether a token belongs to the characteristic being read:
// value is the token in upper case where it is a word, and empty otherwise.
func (b *BodyStart) taken(value string) bool {
	if b.take > 0 {
		b.take--
		return true
	}
	optional := b.optional
	b.optional = nil
	if len(optional) > 0 && value != "" && value == optional[0] {
		b.optional = optional[1:]
		return true
	}
	security := b.security
	b.security = false
	if security && value == "SECURITY" {
		b.take = 1
		return true
	}
	return false
}

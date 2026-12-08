package sqlcompound

import "ptah.run/internal/routineext/compound"

// routineStage is where the header of a CREATE FUNCTION or CREATE PROCEDURE
// stands relative to the first token of its body.
type routineStage uint8

const (
	// routineNone is outside a routine header this state reads: the
	// dialect's routine bodies are not compound statements, or the statement
	// is no routine.
	routineNone routineStage = iota
	// routineName is before the parameter list.
	routineName
	// routineParameters is inside the parameter list.
	routineParameters
	// routineCharacteristics is after the parameter list, before the body.
	routineCharacteristics
	// routineBodyWord follows a body's first word, which a colon makes a
	// label.
	routineBodyWord
	// routineLabel follows a label and its colon.
	routineLabel
	// routineRead has found the body's start and watches nothing more.
	routineRead
)

// routineHeader follows the header of a MySQL or MariaDB routine to the first
// token of its body, to tell a body that is one compound statement without
// BEGIN, `CREATE PROCEDURE p() IF ... END IF`, from a plain statement and from
// a BEGIN block. Where the header ends is the routine reader's answer
// ([compound.BodyStart]), so the splitter cuts a routine where the reader
// reads one. Read only by BEGIN, such a body is cut at its first semicolon,
// and `END IF` is sent as a statement of its own (stokaro/ptah#7265).
type routineHeader struct {
	stage  routineStage
	parens int
	start  compound.BodyStart
}

// routineHeaderOf returns the header of a routine of kind object, FUNCTION or
// PROCEDURE, before its parameter list.
func routineHeaderOf(object string) routineHeader {
	start := compound.FunctionBodyStart()
	if object == "PROCEDURE" {
		start = compound.ProcedureBodyStart()
	}
	return routineHeader{stage: routineName, start: start}
}

// reading reports whether the header is still read.
func (h routineHeader) reading() bool {
	return h.stage != routineNone && h.stage != routineRead
}

// word reads one word, in upper case, and reports whether it opens a body that
// is one compound statement. A BEGIN is not one: the caller opens it as a
// block wherever the header has it.
func (h *routineHeader) word(value string) bool {
	switch h.stage {
	case routineCharacteristics:
		switch h.start.Word(value) {
		case compound.AtToken:
			h.stage = routineRead
			if opensCompoundStatement(value) {
				return true
			}
			if value != "BEGIN" {
				h.stage = routineBodyWord
			}
		case compound.AtLabel:
			h.stage = routineRead
			return opensCompoundStatement(value)
		}
	case routineLabel:
		h.stage = routineRead
		return opensCompoundStatement(value)
	case routineBodyWord:
		h.stage = routineRead
	}
	return false
}

// symbol reads one punctuation token.
func (h *routineHeader) symbol(value string) {
	switch h.stage {
	case routineName:
		if value == "(" {
			h.stage = routineParameters
			h.parens = 1
		}
	case routineParameters:
		h.parens = parenDepth(h.parens, value)
		if h.parens == 0 {
			h.stage = routineCharacteristics
		}
	case routineCharacteristics:
		if h.start.Symbol(value) != compound.NotYet {
			h.stage = routineRead
		}
	case routineBodyWord:
		h.stage = routineRead
		if value == ":" {
			h.stage = routineLabel
		}
	case routineLabel:
		h.stage = routineRead
	}
}

// literal reads one string.
func (h *routineHeader) literal() {
	switch h.stage {
	case routineCharacteristics:
		if h.start.Literal() != compound.NotYet {
			h.stage = routineRead
		}
	case routineBodyWord, routineLabel:
		h.stage = routineRead
	}
}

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
	// routineRead has found the body's start, or that the body is a plain
	// statement, and watches nothing more.
	routineRead
)

// routineHeader follows the header of a MySQL or MariaDB routine to the first
// token of its body, to tell a body that is one compound statement without
// BEGIN, `CREATE PROCEDURE p() IF ... END IF`, from a plain statement and from
// a BEGIN block. Where the header ends is the routine reader's answer
// ([compound.BodyStart]), so the splitter cuts a routine where the reader
// reads one. Read only by BEGIN, such a body is cut at its first semicolon,
// and `END IF` is sent as a statement of its own (stokaro/ptah#7265). A BEGIN
// anywhere else opens nothing: in `CREATE PROCEDURE p() DELETE FROM t WHERE
// begin < NOW()`, begin is a column, and opened as a block it takes every
// statement after the routine into it (stokaro/ptah#7280).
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

// word reads one word, in upper case, and reports what it opens.
func (h *routineHeader) word(value string) bodyOpening {
	switch h.stage {
	case routineCharacteristics:
		switch h.start.Word(value) {
		case compound.AtToken:
			h.stage = routineRead
			if opening := openingOf(value); opening != opensNothing {
				return opening
			}
			h.stage = routineBodyWord
		case compound.AtLabel:
			h.stage = routineRead
			return openingOf(value)
		}
	case routineLabel:
		h.stage = routineRead
		return openingOf(value)
	case routineBodyWord:
		h.stage = routineRead
	}
	return opensNothing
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

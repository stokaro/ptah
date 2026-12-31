// Package routinecomplexity measures how complex a routine body is, from the
// statements the engine's owner splits it into through the routine body
// contract ptah.run/core/routineext. Migration lint reads the measures to
// report a routine above a configured limit.
//
// The measures read the contract alone, so they hold for any language an owner
// splits in full and need no parser of their own. A comment, a string and the
// text of a dynamic statement are inside one statement of the contract and
// never count as control flow. A body the owner left unsplit, or holding a
// control statement it could not split, is not measured at all: an error
// wrapping [ErrUnmeasured] says why, because a partial count would read as a
// simpler body than the one written.
package routinecomplexity

import (
	"errors"
	"fmt"

	"ptah.run/core/routineext"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// ErrUnmeasured reports a body whose structure the owner did not state in
// full, so no measure of it would be complete.
var ErrUnmeasured = errors.New("routine body not measured")

// Measure is what one routine body measures.
type Measure struct {
	// ControlFlow is one plus the conditions every control statement of the
	// body tests (see [routineext.Statement.Conditions]): the number of paths
	// through the body that its branches and loops open, a body without any
	// having one.
	ControlFlow int
	// NestingDepth is the largest number of condition-testing control
	// statements one statement of the body sits inside, the statement itself
	// included when it tests one. A block that only groups statements adds no
	// depth, and a body without control flow is zero deep.
	NestingDepth int
	// Statements is the number of statements of the body, wherever they are
	// nested: a control statement counts as one beside the statements it runs.
	Statements int
}

// Body measures a reading. An unsplit reading, and one holding an opaque
// control statement at any depth, return the zero Measure and an error
// wrapping [ErrUnmeasured] that names the reason.
func Body(reading routineext.Reading) (Measure, error) {
	if reading.Unsplit {
		return Measure{}, fmt.Errorf("%w: Ptah does not split the language the body is written in into statements", ErrUnmeasured)
	}
	measure := Measure{ControlFlow: 1}
	if err := walk(reading.Statements, 0, &measure); err != nil {
		return Measure{}, err
	}
	return measure, nil
}

// walk adds statements, at depth inside condition-testing control statements,
// to measure.
func walk(statements []routineext.Statement, depth int, measure *Measure) error {
	for _, statement := range statements {
		measure.Statements++
		if statement.Kind != routineext.StatementControl {
			continue
		}
		if statement.Opaque {
			return fmt.Errorf("%w: Ptah could not split the %s statement the body holds", ErrUnmeasured, labelOf(statement))
		}
		inner := depth
		if statement.Conditions > 0 {
			inner++
			measure.ControlFlow += statement.Conditions
			measure.NestingDepth = max(measure.NestingDepth, inner)
		}
		if err := walk(statement.Statements, inner, measure); err != nil {
			return err
		}
	}
	return nil
}

// labelOf names a statement in a message, by its label when the owner gave
// one.
func labelOf(statement routineext.Statement) string {
	if statement.Label != "" {
		return statement.Label
	}
	return string(statement.Kind)
}

// Parameters counts the parameters of a routine's parameter list, written
// without its surrounding parentheses, read with dialect's lexer: the commas
// outside any parentheses and brackets, plus one for a list that is not empty. A
// comma in a type modifier, a default such as ARRAY[1, 2] or a quoted name does
// not separate parameters.
func Parameters(list, dialect string) int {
	lex := lexer.NewLexerWithOptions(list, dialectlexer.Options(dialect))
	depth, count, seen := 0, 0, false
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			if seen {
				count++
			}
			return count
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		case lexer.TokenOperator:
			switch token.Value {
			case "(", "[":
				depth++
			case ")", "]":
				depth--
			case ",":
				if depth == 0 {
					count++
				}
			}
		}
		seen = true
	}
}

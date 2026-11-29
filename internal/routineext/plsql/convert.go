// Package plsql serves the plsql routine grammar, Oracle's, to the SQL reader:
// CREATE [OR REPLACE] FUNCTION and PROCEDURE with a PL/SQL header, a body after
// IS or AS, and the semicolon after the body's END ending the statement.
package plsql

import (
	"fmt"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/oracleroutine"
	"ptah.run/internal/routineext"
)

// Services returns the grammars, header reader, and conversion this owner supplies.
func Services() routineext.Services {
	return routineext.Services{Grammars: []string{descriptor.RoutinePLSQL}, Converter: converter{}, Syntax: syntax{}}
}

type converter struct{}

// Convert converts a routine the plsql routine grammar read.
//
// AUTHID states the security mode and DETERMINISTIC the volatility, the two
// header clauses the Oracle reader recovers from ALL_PROCEDURES, so a routine
// written in SQL compares with the one the server holds. Every other clause,
// such as PARALLEL_ENABLE, RESULT_CACHE or ACCESSIBLE BY, is refused by name:
// the model has no place for it, so it could be neither written nor compared
// back, and keeping the routine without it would create one the author did
// not write.
//
// The body is the text after the header's IS or AS, taken by
// [oracleroutine.Body], the rule the reader applies to ALL_SOURCE, so the two
// halves of the round trip cut one text at one place.
func (converter) Convert(request routineext.Request) (schemamodel.Function, error) {
	node := request.Node
	volatility := ""
	for _, option := range node.Options {
		switch {
		case option.Text == "DETERMINISTIC":
			volatility = oracleroutine.Immutable
		case strings.HasPrefix(option.Text, "AUTHID "):
			// The node's Security holds what the clause states.
		default:
			return schemamodel.Function{}, fmt.Errorf(
				"the oracle %s %s states %s, which Ptah can neither write nor compare back; "+
					"remove it, or keep the routine out of the schema",
				node.Kind, node.Name, option.Text)
		}
	}
	function := schemamodel.Function{
		Name:       request.Name,
		Kind:       string(node.Kind),
		Parameters: node.Parameters,
		Returns:    node.Returns,
		Language:   oracleroutine.Language,
		Security:   node.Security,
		Volatility: volatility,
		Body:       strings.TrimSpace(node.Body.SQL),
	}
	function.Canonicalize()
	return function, nil
}

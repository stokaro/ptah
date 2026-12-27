// Package aggregatereads says which relations the query of a TimescaleDB
// continuous aggregate reads. The comparison uses it to name the aggregates
// that stand on one it drops, and the planner to order the ones it creates and
// drops.
package aggregatereads

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/deporder"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/sqlreach"
)

// Reads reports whether query, the body of an aggregate, reads relation, a bare
// or schema-qualified name, where names resolve as semantics says.
//
// Only a name in the place of a relation counts, after FROM or JOIN. An
// aggregate often names an output column like another aggregate, such as
// `avg(t) AS temperature` beside an aggregate named temperature, and a column
// keeps no relation from being dropped.
func Reads(query, relation string, semantics identifier.Semantics) bool {
	tokens := sqlreach.SignificantTokens(query, sqlreach.DialectUsesBackslashEscapes(platform.Postgres), platform.Postgres)
	for at := range sqlqualifier.QueryRelations(tokens) {
		if deporder.ReferencesRelation(path(query, tokens, at), relation, semantics) {
			return true
		}
	}
	return false
}

// path is the text of the dotted name the token at belongs to.
func path(query string, tokens []lexer.Token, at int) string {
	first, last := at, at
	for first >= 2 && tokens[first-1].MatchOperatorValue(".") {
		first -= 2
	}
	for last+2 < len(tokens) && tokens[last+1].MatchOperatorValue(".") {
		last += 2
	}
	return strings.TrimSpace(query[tokens[first].Start:tokens[last].End])
}

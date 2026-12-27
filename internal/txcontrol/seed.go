package txcontrol

import (
	"ptah.run/internal/ddltx"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// MayEndSavepoint reports statements that a seed cannot run with a savepoint
// on a server that commits before DDL. Only direct data statements are safe.
// A routine or executable comment can hide a commit.
func MayEndSavepoint(statement, dialect string) bool {
	if ddltx.ClassOf(dialect) != ddltx.ImplicitCommit {
		return false
	}
	tokens := significantTokens(statement, dialectlexer.Options(dialect))
	if len(tokens) == 0 {
		return false
	}
	for _, tok := range tokens {
		if tok.Type == lexer.TokenUnknown {
			return true
		}
	}
	return !matchesAny(tokens[0], "INSERT", "UPDATE", "DELETE", "REPLACE", "SELECT", "WITH")
}

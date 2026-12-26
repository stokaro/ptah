package migratorext

import "ptah.run/internal/lexer"

// WholeStatements says what a refused statement left behind on an engine whose
// schema statements commit the transaction around them. No rollback answers
// that question there, so the statement itself has to.
type WholeStatements interface {
	// RunsWhole reports whether the server runs a statement as one unit, so
	// that a statement it answered with an error left nothing. tokens are the
	// statement's tokens without white space and comments, of which there is at
	// least one. A statement the engine's rule does not know is not whole.
	RunsWhole(tokens []lexer.Token) bool
}

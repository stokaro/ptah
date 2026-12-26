package migratorext

import (
	"context"

	"ptah.run/internal/lexer"
)

// PartialWrites judges a failed statement on an engine that keeps what one
// statement did before it failed.
type PartialWrites interface {
	// KeepsPart reports whether a statement can leave a part of its work when
	// it fails, as far as its text says. tokens are those of MayHaveKeptRows,
	// which is false for every statement this is false for.
	KeepsPart(tokens []lexer.Token) bool
	// MayHaveKeptRows reports whether a statement that ran outside a
	// transaction on q's session, and that the server answered with failure,
	// may have left a part of its work that a second run would repeat or skip,
	// such as rows. It is false only where the failure proves that nothing is
	// left, and for a statement that a second run repairs. tokens are the
	// statement's tokens without white space and comments, of which there is at
	// least one, and size is the length of its text in bytes.
	MayHaveKeptRows(ctx context.Context, q Queryer, tokens []lexer.Token, size int, failure error) bool
}

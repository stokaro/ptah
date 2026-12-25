package migratorext

import (
	"context"

	"ptah.run/internal/lexer"
)

// PartialWrites judges a failed statement on an engine that keeps the rows one
// statement wrote before it failed.
type PartialWrites interface {
	// MayHaveKeptRows reports whether a statement that ran outside a
	// transaction on q's session, and that the server answered with failure,
	// may have left rows behind. It is false only where the failure proves that
	// nothing was written. tokens are the statement's tokens without white
	// space and comments, of which there is at least one, and size is the
	// length of its text in bytes.
	MayHaveKeptRows(ctx context.Context, q Queryer, tokens []lexer.Token, size int, failure error) bool
}

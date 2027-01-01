package migratorext

import (
	"context"
	"fmt"
)

// TransactionWitness says what a migration body and its database must be for
// the record of the body's progress to tell the truth.
//
// An engine has one where the server commits the open transaction on its own
// before some statements run. The migrator keeps the body's progress in a row
// it writes inside the body's transaction, before and after each statement. A
// rollback takes the row back together with every statement the server had not
// committed, so the row that is left is a witness of what stayed. That holds
// only while nothing in the body acts outside the transaction, and while every
// table it writes takes part in it, which is what an engine's service checks.
//
// The migrator decides when to ask. Each question is asked before the first
// statement of the body runs, and none changes anything but
// [TransactionWitness.RestoreSession].
type TransactionWitness interface {
	// RefuseBody refuses a body that holds a statement the witness cannot
	// follow. It reads the text and asks the server nothing.
	RefuseBody(body WitnessBody) error
	// RequireTarget asks the session and the catalog of every database body
	// names whether the witness holds there. What the database holds is refused
	// with a [*TargetRefusal]. A failure to read it is returned as it is, and
	// says nothing about what the database holds.
	RequireTarget(ctx context.Context, q Queryer, body WitnessBody) error
	// RequireRecord refuses a revision table that takes no part in a
	// transaction.
	RequireRecord(ctx context.Context, q Queryer, record Table) error
	// RefuseShadow refuses a session in which another table answers to the
	// revision table's name.
	RefuseShadow(ctx context.Context, q Queryer, record Table) error
	// RestoreSession gives a session back what a rolled-back body can have
	// changed of it that the migrator's next write needs.
	RestoreSession(ctx context.Context, q Queryer) error
}

// WitnessBody is a migration body as a [TransactionWitness] reads it.
type WitnessBody struct {
	// Version prints the migration's version under %d, as the migrator names it
	// in every message.
	Version fmt.Formatter
	// Statements are the statements of the body, split as the run splits them.
	Statements []string
	// ControlsTransaction reports whether a statement begins, ends or replaces a
	// transaction. The migrator supplies its reader, which reads every engine.
	ControlsTransaction func(statement string) bool
	// Record is the revision table. Its connection schema is the database a
	// name without one belongs to.
	Record Table
	// ServerVersion is the server's version banner, as the connection read it.
	ServerVersion string
}

// TargetRefusal is the reason a database refuses a body the witness would have
// to follow there.
type TargetRefusal struct{ Reason string }

// Error returns the reason.
func (r *TargetRefusal) Error() string { return r.Reason }

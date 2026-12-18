// Package migrationsplit carries a provider's split of a migration body from
// internal/providerhost, which asks the provider for it, to
// migration/migrator, which runs it. A provider that negotiated
// units.migration-split divides a body into the units its engine runs, and
// gives a verdict on each check assertion of the migration; the migrator
// counts, records, resumes and places those units. A body is SQL, or a native
// migration format the engine declares (units.migration-format), whose units
// carry the provider's own payload in place of SQL. This package holds the
// values and the session interfaces the two sides share, and names no engine.
package migrationsplit

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/renderer"
)

// Placement says where the migrator runs a unit.
type Placement uint8

const (
	// WithCheckpoint is a unit that changes data only. The migrator runs it
	// in a serializable transaction of its own, writes its checkpoint in the
	// same transaction and commits both together.
	WithCheckpoint Placement = iota + 1
	// Outside is a unit the engine runs outside any transaction. The
	// migrator marks it in flight, runs it and checkpoints it.
	Outside
)

// Body is one migration body as a file holds it.
type Body struct {
	// Text is the file's content.
	Text string
	// Format is the native migration format the body is written in, the
	// extension its file carries after the direction, such as
	// "docfix.json". It is empty for SQL.
	Format string
}

// SQL returns a body of SQL text.
func SQL(text string) Body { return Body{Text: text} }

// Native is the payload of a unit of a native migration format: the
// provider's own value, which the migrator carries and never reads. Only a
// [NativeExecutor] of the session that split the body executes it. The zero
// value is no payload.
type Native struct{ value any }

// NewNative wraps a session's payload. value must not be nil, and must be
// comparable, such as a pointer.
func NewNative(value any) Native { return Native{value: value} }

// Equal reports whether n and other wrap the same payload.
func (n Native) Equal(other Native) bool { return n.value == other.value }

// Value returns the wrapped payload, or nil for the zero value.
func (n Native) Value() any { return n.value }

// IsZero reports whether n carries no payload.
func (n Native) IsZero() bool { return n.value == nil }

// NativeExecutor executes units of a native migration format. A session
// whose owner splits such bodies implements it, and so does every
// transaction executor the session opens, so a unit runs in the transaction
// a connection uses as its executor.
type NativeExecutor interface {
	// ExecuteNative runs one unit's payload. A dry-run executor runs
	// nothing and returns nil.
	ExecuteNative(ctx context.Context, unit Native) error
}

// Unit is one unit a body runs as.
type Unit struct {
	// SQL is the text the provider executes, with every definition and
	// setting it needs carried in from earlier statements. It is empty for a
	// unit of a native format.
	SQL string
	// Native is the payload of a unit of a native format, and zero for a
	// unit of SQL.
	Native Native
	// Source is the unit's own statements as written. Partial hashes and
	// failure records read it.
	Source string
	// Placement says where the unit runs.
	Placement Placement
}

// Refusal is a body the provider cannot run as units.
type Refusal struct {
	// Start and End are the byte range of the refused text in the body.
	Start, End int
	// Reason is one line that quotes nothing from the body.
	Reason string
}

// Verdict is the provider's answer for one check assertion.
type Verdict struct {
	// ReadOnly reports that the assertion is one statement that changes
	// nothing.
	ReadOnly bool
	// Reason says why it is not, on one line. It is empty when ReadOnly is
	// set.
	Reason string
}

// Split is the provider's answer for one body and its assertions.
type Split struct {
	// Units are in run order. They are empty with a refusal, and for a body
	// with no statement.
	Units []Unit
	// Refusal is set when the provider cannot run the body as units.
	Refusal *Refusal
	// Verdicts hold one verdict per assertion, in the order asked.
	Verdicts []Verdict
}

// ErrTransactionAborted reports a transaction the engine aborted for a
// conflict with another one, having applied nothing. Only a unit transaction
// returns it, from the unit's execution or from the commit, and a new attempt
// may succeed.
var ErrTransactionAborted = errors.New("the engine aborted the transaction for a conflict and applied nothing")

// Splitter is the schema writer of a session whose owner splits migration
// bodies: an executable provider's session, when it negotiated
// units.migration-split.
type Splitter interface {
	// SplitsMigrations reports whether the owner negotiated the feature. The
	// other methods refuse when it did not.
	SplitsMigrations() bool
	// SplitMigration asks for the units of body and the verdicts on
	// assertions. The answer reads the body alone, its text and format, so
	// one body has one answer; an implementation may keep it and answer a
	// repeated question without asking again. An empty body has no unit and
	// is not sent. A body of a format the engine does not declare is refused.
	SplitMigration(ctx context.Context, body Body, assertions []string) (Split, error)
	// BeginUnitTransaction opens a serializable transaction that runs one
	// WithCheckpoint unit and the history write that records it. It needs no
	// transactional DDL: the unit changes data only. Its executor accepts
	// one execution, and the history store of a connection that uses it as
	// its executor writes in the transaction. A commit or an execution the
	// engine aborted for a conflict returns an error that matches
	// ErrTransactionAborted.
	BeginUnitTransaction(ctx context.Context) (catalog.SchemaTransaction, error)
}

// Direction is the direction of a migration file an [Encoder] writes.
type Direction uint8

const (
	// Up is the file that applies the migration.
	Up Direction = iota + 1
	// Down is the file that rolls it back.
	Down
)

// String returns "up" or "down", as a migration file name spells the
// direction.
func (d Direction) String() string {
	if d == Down {
		return "down"
	}
	return "up"
}

// Encoder writes migration files of the native formats an engine declares: a
// session whose owner negotiated units.migration-format.
type Encoder interface {
	// MigrationFormats returns the native formats the engine declares, in the
	// order it declares them. It is empty for an engine that declares none.
	MigrationFormats() []string
	// EncodeMigration returns the body of one file of format that holds
	// units in order, as the owner writes it, without running anything. A
	// unit the owner cannot write in the format is refused with an
	// [*EncodeRefusalError].
	EncodeMigration(ctx context.Context, format string, direction Direction, description string, units []renderer.Fragment) (string, error)
}

// EncodeRefusalError is an owner's refusal to write one unit of a migration
// in a native format.
type EncodeRefusalError struct {
	// Format is the format the file was asked in.
	Format string
	// Direction is the file's direction.
	Direction Direction
	// Unit is the refused unit's position in the file, counted from one,
	// and zero when the owner refuses the file as a whole.
	Unit int
	// Reason is the owner's reason, on one line.
	Reason string
}

// Error names the unit, the file and the owner's reason.
func (e *EncodeRefusalError) Error() string {
	if e.Unit == 0 {
		return fmt.Sprintf("the provider cannot write the %s migration in format %q: %s", e.Direction, e.Format, e.Reason)
	}
	return fmt.Sprintf("the provider cannot write unit %d of the %s migration in format %q: %s", e.Unit, e.Direction, e.Format, e.Reason)
}

// Package profiling declares what an engine's collector reports while
// migration/dbtest profiles a test step, and how the workflow finds the
// collector for a dialect.
//
// The split is deliberate. A collector answers engine questions: which locks
// the sessions in the test database hold or wait for at this instant, which
// relations exist and how large their storage is, which tables the server
// rewrote. It holds no opinion about what those facts mean. migration/dbtest
// owns the report: the sampling loop, attribution to steps and statements, the
// bounds a sampled lock may claim, the metric states and the limits. A second
// engine therefore adds a collector, not a second report.
//
// Every collector observes a database the test run created for one case. It
// may install instrumentation there, because nothing else uses that database
// and the run drops it afterwards; it never touches the database the caller
// named.
package profiling

import (
	"context"
	"errors"
)

// ObserverApplicationName is the application name the observer session
// reports, so a reader of the server's activity view can tell the profiler's
// own session from the sessions it observes.
const ObserverApplicationName = "ptah-profile-observer"

// ErrUnsupported reports that the collector has no way to measure something
// on this server, as opposed to having tried and failed.
var ErrUnsupported = errors.New("not supported by this server")

// Environment describes the server a profile was taken on.
type Environment struct {
	// Engine is the dialect the collector serves.
	Engine string
	// ServerVersion is the version the server reports.
	ServerVersion string
	// Settings are the server settings that change how a schema change
	// performs, by name, as the server renders them.
	Settings map[string]string
}

// Relation is one storage-bearing relation of the test database: a table, an
// index of one, or a table's TOAST relation.
type Relation struct {
	// ID identifies the relation for the server's lifetime. A rewrite keeps
	// it and changes Storage.
	ID uint32
	// Name is the relation's schema-qualified name, quoted the way the
	// server quotes an identifier.
	Name string
	// Kind is RelationTable, RelationIndex or RelationTOAST.
	Kind string
	// Table names the table an index or TOAST relation belongs to, and is
	// empty for a table.
	Table string
	// TableID identifies the table an index or TOAST relation belongs to, and
	// is zero for a table. Unlike Table, it does not follow a name to another
	// table when one is renamed or dropped and a new one takes the name.
	TableID uint32
	// Storage identifies the relation's physical storage. A change between
	// two snapshots is evidence of new storage, not of a rewrite.
	Storage uint32
	// Bytes is the stored size: the main fork of a table or index, and every
	// fork plus the index of a TOAST relation.
	Bytes int64
}

// Relation kinds.
const (
	RelationTable = "table"
	RelationIndex = "index"
	RelationTOAST = "toast"
)

// Lock is one row of a lock sample: a lock held or awaited by a session in the
// test database other than the observer.
type Lock struct {
	// PID is the server process of the session.
	PID int
	// LockType names what is locked: relation, transactionid, advisory, and
	// the rest the engine distinguishes.
	LockType string
	// Relation is the locked relation's ID for a relation lock, and zero
	// otherwise. RelationName is its qualified name.
	Relation     uint32
	RelationName string
	// Object identifies a lock that is not on a relation, so two samples of
	// the same lock compare equal.
	Object string
	// Mode is the lock mode as the engine names it.
	Mode string
	// Granted is false for a session waiting for the lock.
	Granted bool
	// SessionState is what the session was doing when sampled: running a
	// statement, or idle inside an open transaction.
	SessionState string
	// BlockedBy lists the sessions a waiting session waits for.
	BlockedBy []int
	// BlocksWrites reports a mode that conflicts with the lock an ordinary
	// INSERT, UPDATE or DELETE takes on the relation.
	BlocksWrites bool
}

// Session states the collector reports in [Lock.SessionState].
const (
	SessionActive            = "active"
	SessionIdleInTransaction = "idle in transaction"
)

// TableData identifies the rows of one table.
type TableData struct {
	// Table is the qualified table name.
	Table string
	// Rows is the row count.
	Rows int64
	// Fingerprint is a digest of the rows that does not depend on their
	// physical order, so two loads of the same rows agree.
	Fingerprint string
}

// Fingerprints identifies the rows of the test database's tables.
type Fingerprints struct {
	// Tables are the tables fingerprinted, ordered by name.
	Tables []TableData
	// Excluded are the qualified names of the tables left out, ordered by
	// name. A table asked to be left out that does not exist is not listed.
	Excluded []string
}

// RewriteEvent is one table rewrite the server announced.
type RewriteEvent struct {
	// Sequence orders the events.
	Sequence int64
	// Relation is the rewritten table's ID.
	Relation uint32
	// Reasons names why the server rewrote it.
	Reasons []string
	// Statement is the statement the session was running, as the server
	// reports it.
	Statement string
}

// Rewrites is the rewrite evidence recorded after a mark.
type Rewrites struct {
	// Count is every rewrite the server started, including those in a
	// transaction that rolled back.
	Count int64
	// Events are the rewrites whose transaction committed. A rolled-back
	// rewrite is counted and not identified.
	Events []RewriteEvent
}

// Refusal is the error a collector returns when a server it reached cannot
// host a profiled run, as opposed to one it could not reach or read.
type Refusal struct {
	// Reason says what the server lacks, in a sentence a user can act on.
	Reason string
}

// Error returns the reason.
func (r *Refusal) Error() string { return r.Reason }

// Collector observes one test database through a session of its own.
//
// Calls are sequential: the profiling workflow never calls two methods at
// once.
type Collector interface {
	// Environment reports the server version and settings.
	Environment(ctx context.Context) (Environment, error)
	// InstallRewriteRecorder installs what records table rewrites. An error
	// says why rewrite evidence is unavailable; the collector stays usable
	// for everything else.
	InstallRewriteRecorder(ctx context.Context) error
	// RewriteMark returns a position RewritesSince reads after.
	RewriteMark(ctx context.Context) (int64, error)
	// RewritesSince reports the rewrites recorded after mark.
	RewritesSince(ctx context.Context, mark int64) (Rewrites, error)
	// Relations lists the storage-bearing relations of the test database.
	Relations(ctx context.Context) ([]Relation, error)
	// Fingerprint identifies the rows of every table in the test database
	// except those exclude names. An exclude entry is an identifier in the
	// engine's own quoting, resolved the way the server resolves it.
	Fingerprint(ctx context.Context, exclude []string) (Fingerprints, error)
	// Locks takes one lock sample.
	Locks(ctx context.Context) ([]Lock, error)
	// Close releases the observer session. It is safe to call more than once.
	Close() error
}

// SpaceObserver samples disk use attributable to the test database.
type SpaceObserver interface {
	// DatabaseBytes reads the size of the case database at this instant.
	DatabaseBytes(context.Context) (int64, error)
	// TemporaryBytes reads visible temporary files owned by case sessions.
	TemporaryBytes(context.Context) (int64, error)
}

// WALCounter is a per-database statement counter and its continuity markers.
type WALCounter struct {
	Bytes   int64
	Evicted int64
	Epoch   string
}

// WALObserver records WAL emitted by tracked statements in the case database.
type WALObserver interface {
	// EnableWAL prepares the case-local views for the counter.
	EnableWAL(ctx context.Context) ([]string, error)
	// WAL reads the counter and evidence of resets or evictions.
	WAL(context.Context) (WALCounter, error)
}

// Service opens the collector of one dialect.
type Service struct {
	// Dialect is the canonical dialect name, as platform.NormalizeDialect
	// returns it.
	Dialect string
	// Open connects an observer session to the test database url names.
	Open func(ctx context.Context, url string) (Collector, error)
	// CheckServer connects to the server url names, before a profiled run
	// creates anything, and returns a [*Refusal] when the account cannot do
	// what the run needs.
	CheckServer func(ctx context.Context, url string) error
}

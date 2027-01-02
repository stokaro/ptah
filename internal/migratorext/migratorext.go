// Package migratorext declares the services an engine gives migration/migrator
// beyond what its dialect descriptor states: behavior a statement of data
// cannot carry, such as how to ask the engine's catalog about one of the
// migrator's own tables, how to bound a migration's waits, or how to split a
// migration body into the queries the engine runs.
//
// The migrator looks an engine's [Services] up by dialect name and takes the
// generic behavior each field names where an engine gives none. The built-in
// engines' services live in the packages below this one, one per engine
// family, and internal/migratorext/builtin lists them. This package names no
// engine.
package migratorext

import (
	"context"
	"database/sql"
	"strings"

	"ptah.run/core/dataext"
	"ptah.run/internal/filetx"
	"ptah.run/internal/lexer"
	"ptah.run/migration/migrationfile"
)

// Queryer is the connection a service reads and writes through.
type Queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) dataext.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	// Conn reserves one physical connection, which the caller closes.
	Conn(ctx context.Context) (*sql.Conn, error)
}

// Table names one of the migrator's own tables.
type Table struct {
	// ConfiguredSchema is the schema the migrator was configured with, as
	// the migrator qualifies its tables by it, or empty.
	ConfiguredSchema string
	// ConnectionSchema is the schema the connection reports.
	ConnectionSchema string
	// Name is the table's own name.
	Name string
	// Qualified is the quoted, schema-qualified name a statement uses.
	Qualified string
	// Quote quotes one identifier as the engine does.
	Quote func(string) string
}

// ConfiguredOrConnectionSchema returns the configured schema, or the
// connection's when none is configured.
func (t Table) ConfiguredOrConnectionSchema() string {
	if t.ConfiguredSchema != "" {
		return t.ConfiguredSchema
	}
	return t.ConnectionSchema
}

// Catalog asks an engine's catalog about the migrator's own tables.
type Catalog interface {
	// PresenceQuery returns the statement that counts the tables named like
	// table, with ? placeholders, and the values it binds in order.
	PresenceQuery(table Table) (query string, args []any, err error)
	// ColumnExists reports whether table has a column named column.
	ColumnExists(ctx context.Context, q Queryer, table Table, column string) (bool, error)
}

// RevisionErrors supplies the storage for complete statements in checkpoints.
type RevisionErrors interface {
	Definition() string
	Widen(ctx context.Context, q Queryer, table Table) error
}

// VersionColumn widens the version column of a revision table an older
// layout created narrower than BIGINT.
type VersionColumn interface {
	WidenVersion(ctx context.Context, q Queryer, table Table) error
}

// Owners answers who owns one of the migrator's tables.
type Owners interface {
	// OwnerQuery returns the catalog query that answers, as (owner, current
	// role, whether the current role is the owner or a member of it), who
	// owns table, and the values it binds in order.
	OwnerQuery(table Table) (query string, args []any)
}

// SchemaOwners is implemented by the Owners of an engine where a table
// belongs to the owner of its schema, whoever creates it. On such an engine a
// table that does not exist yet already has an owner, so the migrator can
// refuse a foreign one before it creates anything there.
type SchemaOwners interface {
	// SchemaOwnerQuery returns the catalog query that answers, as (owner,
	// current role, whether the current role is the owner), who owns the
	// schema table would be created in, and the values it binds in order. No
	// row means the schema does not exist.
	SchemaOwnerQuery(table Table) (query string, args []any)
}

// Scope is what a migration's timeouts are attached to.
type Scope uint8

const (
	// ScopeTransaction bounds the statements of one transaction.
	ScopeTransaction Scope = iota
	// ScopeSession bounds every statement on one pinned session, for a
	// migration that runs outside a transaction.
	ScopeSession
)

// Timeouts spells the statements that bound a migration's lock waits and
// statements, and the ones that put the session back afterwards.
type Timeouts interface {
	// Statements returns them for timeouts in scope.
	Statements(timeouts migrationfile.Timeouts, scope Scope) (setup, restore []string, err error)
}

// Checks holds what an engine adds to proving a check assertion read-only.
type Checks interface {
	// Validate refuses an assertion whose text the shared rules accept and
	// the engine cannot run read-only.
	Validate(assertion, serverVersion string) error
}

// CommentReader is implemented by [Checks] of an engine with servers that run
// the text of a comment which the common rules leave out.
type CommentReader interface {
	// RunnableComment returns the SQL inside comment, and whether the server can
	// run it.
	RunnableComment(comment, serverVersion string) (body string, runs bool)
}

// RollbackEvidence is what the migrator saw of a migration body whose
// transaction ended in a rollback. The session half is read before the rollback
// is sent, which ends the transaction whatever had happened to it.
type RollbackEvidence struct {
	// Ran are the statements of the body that ran and that the server answered
	// for, in order. A statement the server refused is not among them, and a
	// statement an earlier attempt committed is not either.
	Ran []string
	// Held counts the leading statements of Ran after which the session was
	// still in the marked transaction, so none of them ended it. It is zero on
	// an engine without a [TransactionMark].
	Held int
	// Unanswered are the statements that may have run with no answer reaching
	// the migrator: the one in flight when the connection broke or the context
	// ended, or every statement of the body when the failure names none.
	Unanswered []string
	// SessionKnown reports that the body ran on a pinned session the driver was
	// asked about. It is false on an engine with a [TransactionMark], which says
	// more, and for a session that was lost.
	SessionKnown bool
	// OutsideTransaction reports that the server said the session held no
	// transaction, and means nothing unless SessionKnown is true.
	OutsideTransaction bool
	// Refused is the statement the server answered with an error, or empty.
	Refused string
	// Unread reports that the body is Go code, whose statements the migrator
	// does not see.
	Unread bool
	// Failure is what stopped the body, or nil when every statement ran.
	Failure error
	// Mark is what [TransactionMark] left in the transaction, and empty on an
	// engine without one.
	Mark string
	// MarkState is what the session said of the marked transaction right before
	// the rollback.
	MarkState MarkState
	// Session is the connection the transaction was opened on, for a mark that
	// says something after the rollback.
	Session Queryer
}

// MarkState is what a session says of the transaction [TransactionMark] marked.
type MarkState uint8

const (
	// MarkUnread means the session did not answer, which is what it does once
	// the server ended the transaction.
	MarkUnread MarkState = iota
	// MarkHeld means the session is in the marked transaction.
	MarkHeld
	// MarkReplaced means the session is in another transaction. Only code that
	// ended the marked one and began this one leaves it so.
	MarkReplaced
)

// TransactionMark tells the transaction the migrator opened for a body from one
// that a statement of the body opened after it ended the first.
type TransactionMark interface {
	// Place leaves a mark in the transaction that tx runs in, and returns it.
	Place(ctx context.Context, tx Queryer) (mark string, err error)
	// State asks the session of tx about the transaction of mark.
	State(ctx context.Context, tx Queryer, mark string) MarkState
	// AskAfter reports whether to ask State right after statement ran: the
	// statement can end the transaction around it, and later, the statements the
	// file still runs, read nothing the question changes.
	AskAfter(statement string, later []string) bool
}

// RollbackSurvivors reads what stays of a migration body after its transaction
// rolled back, on an engine where a schema statement does not wait for the end
// of the transaction around it, or where a statement can end that transaction.
type RollbackSurvivors interface {
	// Kept returns how many leading statements of evidence.Ran stay in place,
	// with every later one undone. known is false when what stayed is not a
	// leading run of statements, or cannot be told.
	Kept(ctx context.Context, q Queryer, evidence RollbackEvidence) (kept int, known bool)
}

// RollbackResidue puts back what a rollback does not undo of a body that ran
// on one session, such as a sequence value or a statement the session
// prepared. A replay that runs a body again without a transaction, after the
// server refused a statement of it for running inside one, needs the second
// run to start where the first one did.
type RollbackResidue interface {
	// Capture reads session, the session a body is about to run on, before the
	// body runs, and reads only what scope says the replay owns. The function
	// it returns, called on the same session after the body's transaction
	// rolled back, puts back what the body changed there that the rollback did
	// not undo.
	Capture(ctx context.Context, session Queryer, scope ResidueScope) (restore func(context.Context) error, err error)
}

// ResidueScope is what a replay owns of the database its session is on, and
// so what a [RollbackResidue] may read and put back. Another session may use
// the rest of the database while a body runs, and putting back what that
// session changed would undo its work.
type ResidueScope struct {
	// Schemas are the schemas the replay owns, the one a dev database URL
	// selects. Empty means every schema of the database, as on a dev database
	// whose URL selects none and whose reset empties every schema.
	Schemas []string
	// ServerVersion is the server's version banner, as the connection read
	// it, which tells an engine which reads the server has.
	ServerVersion string
}

// HistorySchema says which schema the migrator's tables live in where
// nothing configures one and the engine resolves a name without a schema
// along a path that a migration can change.
type HistorySchema interface {
	// Locate returns the schema of q's session that holds the first of
	// tables that some schema holds, or the schema an unqualified CREATE
	// TABLE targets where none holds any of them. The order of tables is a
	// preference: the migrator names its revision table first, so its
	// history stays where that table is, and the other tables it keeps
	// beside it after. An empty schema leaves the tables unqualified.
	Locate(ctx context.Context, q Queryer, tables ...string) (string, error)
}

// Services is what one engine gives the migrator. A nil service, or a false
// flag, takes the generic behavior the field names.
type Services struct {
	// CommitWitness means a locked read of the revision after a failed
	// commit tells whether the body committed with it.
	CommitWitness bool
	// Dialects are the canonical names of the dialects these services serve.
	Dialects []string
	// CheckScript refuses scripts that need a client protocol the migration
	// runner cannot supply. It runs before any statement of the script.
	CheckScript func(string) error
	// Catalog asks the engine's catalog about the migrator's tables. Nil
	// asks information_schema for a column, by the configured schema, and
	// refuses to ask whether a table exists.
	Catalog Catalog
	// VersionColumn widens an older revision table's version column. Nil
	// leaves it as it is.
	VersionColumn  VersionColumn
	RevisionErrors RevisionErrors
	// HistorySchema pins the migrator's tables to a schema where nothing
	// configures one. Nil leaves them unqualified, where the session puts a
	// name without a schema.
	HistorySchema HistorySchema
	// Owners answers who owns a migrator table. Nil means the engine has no
	// such question: nothing a squatter attaches to a table runs as the
	// migrating account.
	Owners Owners
	// Timeouts spells a migration's timeouts. Nil means the engine has no
	// statement for them.
	Timeouts Timeouts
	// Checks adds to proving check assertions read-only. Nil adds nothing.
	Checks Checks
	// SessionEffects reads what the engine's own statements leave in the
	// session, for a run that resumes a body no transaction wraps. Nil reads
	// every statement by the words all engines share, which refuse a resume
	// after a statement they do not know.
	SessionEffects SessionEffects
	// PartialWrites judges a failed statement that ran outside a transaction.
	// Nil is an engine where a statement that failed left nothing, unless it
	// runs several.
	PartialWrites PartialWrites
	// WholeStatements reads which refused statements left nothing, for a body
	// whose schema statements commit the transaction around them. Nil knows
	// none.
	WholeStatements WholeStatements
	// ProcedureCommits reports that a stored procedure called outside a
	// transaction can commit part of what it does and then fail.
	ProcedureCommits bool
	// DoBlockCommits reports that DO runs a block of statements that can hold
	// a COMMIT.
	DoBlockCommits bool
	// Refusals reads which answers to a statement that can commit a part of
	// its work mean that the server ran none of it. Nil reads none, so such a
	// statement counts as one that may have kept a part.
	Refusals Refusals
	// ReadOnlyChecks reports that the server enforces a read-only session,
	// so a check runs in one and a statement past the static rules is still
	// refused by something other than Ptah.
	ReadOnlyChecks bool
	// PinnedMetadata keeps a no-transaction run's metadata writes on the
	// session it pins, qualified against the connection's schema, where a
	// database may have a single physical connection.
	PinnedMetadata bool
	// PoolSessions runs the migrations of a run on the connection pool's
	// sessions, each migration that needs a session of its own pinning one,
	// rather than every body on one session the run pins and discards
	// afterwards. An in-memory database's pool holds its only connection,
	// which such a session would take from the run's own bookkeeping, and a
	// caller keeps state on a file database's pool, an attached database or a
	// temporary table, that a session discarded after the run would take with
	// it.
	PoolSessions bool
	// BlockBegin reports that BEGIN and END delimit a block, and only BEGIN
	// TRAN, BEGIN TRANSACTION or BEGIN DISTRIBUTED opens a transaction.
	BlockBegin bool
	// HashTemporaryNames reports that a name beginning with # names a
	// temporary object.
	HashTemporaryNames bool
	// SetOptionLists reports that SET accepts several options with a
	// shared ON or OFF, including IMPLICIT_TRANSACTIONS.
	SetOptionLists bool
	// AutocommitControl reports that SET autocommit controls the
	// transaction.
	AutocommitControl bool
	// Indexes guards the revision table against an index a failed build
	// left unusable. Nil means the engine leaves none.
	Indexes IndexGuard
	// AddedBack verifies, before a migration's transaction commits, that a
	// constraint the migration drops and adds back is on the table it was
	// dropped from with the definition it had. The apply gate lets such a
	// drop through only where this check can roll the migration back, so the
	// engine must also roll DDL back with the transaction. Nil means the
	// engine has no such check, and the drop needs --allow-destructive.
	AddedBack AddedBackGuard
	// AlterRunsNoUserCode reports that no statement the apply gate allows
	// between a drop and its add-back can run code a user wrote, so an
	// add-back needs no check after the body. Measured on MySQL 8.4 and
	// MariaDB 11.4: a CHECK, a column DEFAULT, a generated column, a
	// functional index and a partition expression all refuse a stored
	// function, and neither engine has a trigger on DDL.
	AlterRunsNoUserCode bool
	// OwnTransactions reads a migration body, split into statements, for the
	// transactions it opens and closes itself, as a runner that sends the body
	// as it is runs them; see internal/filetx. Nil reads none, so a migrator
	// that runs such bodies as written wraps every body of the engine as usual.
	OwnTransactions func(statements []string) (filetx.Blocks, error)
	// CreateChecksPrivilegeFirst reports that the engine checks the privilege
	// to create a table, or its schema, before it checks whether the name
	// exists, so a guarded CREATE of a table that is already there is refused
	// to an account that may not create one. The migrator asks [Catalog] first
	// and sends no CREATE for a metadata table it shows, which lets an account
	// with DML grants alone record in tables a DBA created for it.
	CreateChecksPrivilegeFirst bool
	// Witness checks that the progress record the migrator keeps in a body's
	// transaction tells what the server committed of the body. Nil is an
	// engine whose server does not commit that transaction on its own, and the
	// record is then written outside it.
	Witness TransactionWitness
	// SessionReads finds the statements that read session state a new session
	// cannot be given, for a run that resumes a body. Nil finds none.
	SessionReads SessionReads
	// RollbackSurvivors reads what stays of a body after its transaction rolled
	// back. Nil means the rollback takes the whole body.
	RollbackSurvivors RollbackSurvivors
	// TransactionMark marks the transaction of a body, for an engine where a
	// statement can end that transaction and go on. Nil marks nothing.
	TransactionMark TransactionMark
	// SchemaOutlivesRollback reports that a schema statement can stay in place
	// after the transaction around it rolled back.
	SchemaOutlivesRollback bool
	// RollbackResidue puts back what a rollback leaves of a body that a replay
	// runs again without a transaction. Nil puts nothing back.
	RollbackResidue RollbackResidue
}

// RollbackTookAll reports whether the rollback after failure undid every statement
// of its transaction, for a caller that has the failure alone. It answers false
// where a schema statement can stay, because the failure does not say which ones
// did; a caller that knows what ran asks [RollbackSurvivors].
func (s Services) RollbackTookAll(ctx context.Context, q Queryer, failure error) bool {
	if s.SchemaOutlivesRollback {
		return false
	}
	if s.RollbackSurvivors == nil {
		return true
	}
	kept, known := s.RollbackSurvivors.Kept(ctx, q, RollbackEvidence{Failure: failure})
	return known && kept == 0
}

// ContainsIdentifierSequence reports whether source holds the identifiers of
// sequence one after another, compared without regard to case, with only
// whitespace and comments between them, read with options.
func ContainsIdentifierSequence(source string, options lexer.Options, sequence ...string) bool {
	if len(sequence) == 0 {
		return false
	}
	lexr := lexer.NewLexerWithOptions(source, options)
	matched := 0
	for {
		tok := lexr.NextToken()
		switch tok.Type {
		case lexer.TokenEOF:
			return false
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		case lexer.TokenIdentifier:
			if matched < len(sequence) && strings.EqualFold(tok.Value, sequence[matched]) {
				matched++
				if matched == len(sequence) {
					return true
				}
				continue
			}
			if strings.EqualFold(tok.Value, sequence[0]) {
				matched = 1
			} else {
				matched = 0
			}
		default:
			matched = 0
		}
	}
}

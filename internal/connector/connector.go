// Package connector declares the service an engine provides to connect to its
// servers, and the registry dbschema chooses one from.
//
// A connection asks its engine's [Service] everything that differs between
// engines: how a database URL becomes a driver and a data source, how the pool
// is opened and verified, what the server is, which capabilities the
// connection has beyond its release line, which reader and writer serve it,
// and how a pinned session behaves. dbschema owns what every engine shares --
// pinning sessions, routing statements, closing -- and asks this package for
// the rest, so it never branches on a dialect's name.
//
// A service holds no state of its own: what it keeps for one connection, such
// as YDB's SDK connection, travels in the [Pool] its Open returns. Engines that
// share a wire protocol may share one implementation and register it under
// each of their dialects; the service then reads catalog.ServerInfo.Dialect
// where the dialects differ.
package connector

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/dataext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/sqlrunner"
)

// Request is what a connection is opened from.
type Request struct {
	// Dialect is the descriptor of the dialect the URL's scheme selects.
	Dialect descriptor.Dialect
	// URL is the database URL as the caller wrote it.
	URL string
	// Parsed is the URL in the form dbschema reads it: the scheme names the
	// dialect, and the path names the database. A MySQL-family DSN that is not
	// a URL arrives here as one.
	Parsed *url.URL
	// Borrowed marks a request for a pool the caller opened and keeps, which
	// [Service.Adopt] verifies. No URL was written: URL is empty and Parsed
	// carries the scheme alone, so what a URL would select, such as the
	// database, is read from the pool's session.
	Borrowed bool
}

// Pool is an open, verified connection pool and what its engine keeps beside
// it for the connection's lifetime.
type Pool struct {
	// DB is the pool.
	DB *sql.DB
	// SingleSession reports a database that has no existence apart from its
	// one connection, such as an in-memory SQLite database: every caller
	// shares that session, and discarding it discards the database.
	SingleSession bool
	// Native is what the engine that opened the pool keeps for its own
	// services, such as YDB's SDK connection. Only that engine reads it.
	Native any
	// BenignClose reports an error closing DB returns that is not a failure.
	// Nil means every such error is one.
	BenignClose func(error) bool
}

// Executor is the part of a connection an engine runs its own statements on,
// such as an identifier probe. *dbschema.DatabaseConnection satisfies it and
// routes the statements the way it routes every other one.
type Executor interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Service is how one engine connects. [Base] answers every method the way an
// engine with nothing to add answers it, so an implementation embeds Base and
// writes only what its engine does differently.
type Service interface {
	// RequireDatabase refuses, before anything is dialed, a URL that names a
	// whole server rather than one database. It is asked for a caller that
	// reads and changes one database, and not for one that handles a server.
	RequireDatabase(parsed *url.URL) error
	// Open opens the pool for request and verifies it with a ping. The pool
	// is closed again on every error.
	Open(ctx context.Context, request Request) (*Pool, error)
	// Adopt verifies db, a pool the caller opened and keeps, for a borrowed
	// request: its driver is one this engine reads results and errors from,
	// and the server answers a ping. It never closes db and changes none of
	// its settings.
	Adopt(ctx context.Context, db *sql.DB, request Request) (*Pool, error)
	// Describe completes info, which carries the dialect, the URLs and the
	// dialect's offline identifier semantics, with what the server reports:
	// its version, the dialect its banner names, the schema the connection
	// works in, and the identifier semantics that follow from it.
	Describe(ctx context.Context, pool *Pool, request Request, info catalog.ServerInfo) (catalog.ServerInfo, error)
	// Refine adjusts the capabilities a release line resolved to with what
	// the connection itself establishes, such as an installed extension or a
	// cluster's feature flags.
	Refine(ctx context.Context, pool *Pool, request Request, info catalog.ServerInfo, caps capability.Capabilities) (capability.Capabilities, error)
	// NewReader returns the schema reader that reads through runner.
	NewReader(pool *Pool, info catalog.ServerInfo, runner sqlrunner.Runner) catalog.SchemaReader
	// NewWriter returns the schema writer that writes through runner. session
	// is the pinned physical session runner runs on, or nil for the pool.
	NewWriter(pool *Pool, info catalog.ServerInfo, runner sqlrunner.Runner, session *sql.Conn) catalog.SchemaWriter

	// RefineSession adjusts a pinned session's capabilities with what the
	// session's own settings change. caps is what the session starts from,
	// baseline the release line's preset.
	RefineSession(ctx context.Context, session *sql.Conn, info catalog.ServerInfo, caps, baseline capability.Capabilities) (capability.Capabilities, error)
	// Transactional reports whether the driver can run a transaction. A
	// session that cannot runs an isolated query directly on itself.
	Transactional() bool
	// ReadOnlyTransaction returns the options that start a read-only
	// transaction the caller asked for with opts, and a statement to run
	// first in it when the driver cannot carry the request itself.
	ReadOnlyTransaction(opts *sql.TxOptions) (*sql.TxOptions, string)
	// TransactionEnded reports a rollback error that says the server had
	// already ended the transaction, which leaves nothing to undo.
	TransactionEnded(rollbackErr error) bool
	// OutsideTransaction reports whether the pinned session is provably
	// outside any transaction, as its driver or its server says. Any failure
	// to ask answers false.
	OutsideTransaction(ctx context.Context, session *sqlrunner.Conn) bool
	// KeepDDLInTransaction prepares tx, a transaction that will be rolled
	// back, so that DDL run inside it stays inside it.
	KeepDDLInTransaction(ctx context.Context, tx *sql.Tx, info catalog.ServerInfo) error
	// TakeBackProbeDDL prepares tx, a transaction that will be rolled back,
	// on an engine whose rollback leaves DDL in place. It runs before any
	// savepoint of tx, and returns the function that drops, inside tx, what
	// the statements run after this call created. A nil function means the
	// rollback takes those objects back by itself.
	TakeBackProbeDDL(ctx context.Context, tx *sql.Tx, info catalog.ServerInfo) (func(context.Context) error, error)
	// PinTextReading sets, for the rest of tx, every session setting that
	// decides how the server reads the text of a statement to the value
	// ptah.run/internal/probetext checks declared text under, so that a
	// probe statement means to the server what the check read in it.
	PinTextReading(ctx context.Context, tx *sql.Tx) error
	// TransactionIdentity names the transaction tx runs in, as the server
	// reports it, together with the settings [Service.PinTextReading] pins,
	// so that a caller holding a transaction it will roll back can tell that
	// statements it ran ended it and began another, or changed how the server
	// reads the next statement. Empty means the engine names none, and
	// nothing is compared.
	TransactionIdentity(ctx context.Context, tx *sql.Tx) (string, error)
	// RestrictUntrustedSQL applies, and verifies, every restriction the
	// engine offers on a session that will run SQL the caller does not
	// trust.
	RestrictUntrustedSQL(ctx context.Context, session *sql.Conn) error
	// StoredValuesBySession reports whether a setting of the session decides
	// that the server changes a value to fit its column and warns, rather
	// than refusing the statement. A plan Ptah rendered then runs on a
	// session [Service.KeepStoredValues] set up.
	StoredValuesBySession() bool
	// KeepStoredValues sets, on a pinned session that will run a plan Ptah
	// rendered, whatever makes the server refuse a statement that would
	// change a value to fit its column. It returns what it set, or nil when
	// the session needed nothing.
	KeepStoredValues(ctx context.Context, session *sql.Conn) (StoredValuesWindow, error)
	// StoredValueRefusal reports whether err is the server refusing a
	// statement because it would change a value to fit its column, and the
	// column the server names, which is empty where it names none.
	StoredValueRefusal(err error) (column string, refused bool)

	// MarkRead records on a schema the reader read what the read cannot
	// describe on this target.
	MarkRead(schema *catalog.Database, info catalog.ServerInfo) *catalog.Database
	// ResolveIdentifierSemantics answers how the connected catalog compares
	// names, asking the server where it is the only authority.
	ResolveIdentifierSemantics(ctx context.Context, executor Executor, info catalog.ServerInfo, names []string) (identifier.Semantics, error)
	// HoldsBytes reports whether a []byte scanned from databaseType already
	// represents a binary value.
	HoldsBytes(databaseType string) bool
	// RowValue converts a value the driver scanned into the value a row read
	// returns, before treating nonbinary byte slices as text.
	RowValue(databaseType string, scanned any) (any, error)

	// RunsOutsideTransaction reports a page query the engine refuses inside a
	// transaction.
	RunsOutsideTransaction(query string) bool
	// PreparesPages reports a driver that reads some values as stored only
	// from a prepared statement, so a page query is run as one.
	PreparesPages() bool
	// RereadScanned returns the second query that recovers what the driver
	// lost while scanning page from query, or nil when the page holds every
	// value as the database does.
	RereadScanned(query string, page ScannedPage) *Reread
	// BindScanned returns the argument that compares equal to the stored value
	// the driver scanned as value from a column of databaseType.
	BindScanned(databaseType string, value any) (any, error)
	// BindText returns the argument a value declared as text binds, where
	// value is what [Service.BindScanned] returned. A number is returned as
	// its text where the engine compares the two the same way, so that it
	// still fits a text column.
	BindText(databaseType string, value any) any

	// Seeds returns the engine's seed service, for an engine whose seed files
	// do not run as split statements in one transaction
	// (descriptor.Seeds.ByOwner), and nil for every other engine.
	Seeds() dataext.Seeds
}

// StoredValuesWindow is what [Service.KeepStoredValues] set on a session.
type StoredValuesWindow interface {
	// Restore gives the session back the settings it had.
	Restore(ctx context.Context) error
	// StoredWith reports whether the server keeps the session's settings with
	// the object statement defines and applies them each time the object
	// runs, as MySQL does with the sql_mode of a trigger, a stored routine and
	// an event. For such a statement it returns the settings to run it
	// between, and nil for any other. It returns an error for a statement it
	// cannot read far enough to tell, and the caller sends none of it.
	//
	// A window may record what a statement it is asked about sets, such as
	// the sql_mode a plan gives the object it creates next, so the caller
	// asks about each statement once, as it sends it, and in order.
	StoredWith(statement string) (*StoredSettings, error)
	// Read returns the error StoredWith returns for statement, and records
	// nothing: it reads a batch before any of it is sent.
	Read(statement string) error
}

// StoredSettings are the statements [StoredValuesWindow.StoredWith] has a
// statement run between, on the same session, so the object it defines
// keeps the settings the session had before the window, or the ones the plan
// set for it.
type StoredSettings struct {
	// Own gives the session the settings it had before the window. An empty
	// statement sets nothing before the statement.
	Own SessionStatement
	// Window sets the window's settings again.
	Window SessionStatement
}

// SessionStatement is a statement that changes a session's settings, and the
// arguments it binds.
type SessionStatement struct {
	SQL  string
	Args []any
}

// Base is the answer of an engine with nothing to add. Its Open opens
// Request.Dialect.Driver with the URL as its data source; NewReader and
// NewWriter return nil, so an engine that connects implements both.
type Base struct{}

// RequireDatabase accepts every URL.
func (Base) RequireDatabase(*url.URL) error { return nil }

// Open opens the dialect's driver with the URL as its data source.
func (Base) Open(ctx context.Context, request Request) (*Pool, error) {
	db, err := OpenDB(request.Dialect.Driver, request.URL)
	if err != nil {
		return nil, err
	}
	if err := Ping(ctx, db); err != nil {
		return nil, err
	}
	return &Pool{DB: db}, nil
}

// Adopt accepts a pool opened through the dialect's driver; see [AdoptPool].
func (Base) Adopt(ctx context.Context, db *sql.DB, request Request) (*Pool, error) {
	return AdoptPool(ctx, db, request.Dialect.Name, request.Dialect.Driver)
}

// AdoptPool verifies db, a pool the caller opened and keeps, as a pool of
// dialect: its driver is the one database/sql registers under one of
// drivers, and the server answers a ping. It never closes db.
//
// The driver is compared because an engine's reader and writer classify the
// errors and decode the values of the driver they are written against: a
// PostgreSQL pool opened through lib/pq returns *pq.Error, which carries none
// of the SQLSTATE handling written for pgx, so a lock timeout or a
// permission refusal would be reported as an unknown failure.
func AdoptPool(ctx context.Context, db *sql.DB, dialect string, drivers ...string) (*Pool, error) {
	if err := RequireDriver(db, dialect, drivers...); err != nil {
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}
	return &Pool{DB: db}, nil
}

// RequireDriver refuses db unless its driver is the one database/sql
// registers under one of drivers, the names dialect connects through.
func RequireDriver(db *sql.DB, dialect string, drivers ...string) error {
	used := reflect.TypeOf(db.Driver())
	for _, name := range drivers {
		registered, err := registeredDriver(name)
		if err != nil {
			return err
		}
		if reflect.TypeOf(registered) == used {
			return nil
		}
	}
	return fmt.Errorf(
		"the pool's database/sql driver is %s, and Ptah reads %s through the driver registered as %s: open the pool with that driver",
		qualifiedTypeName(used), dialect, quotedList(drivers),
	)
}

// OpenedAs reports whether db's driver is the driver value database/sql
// registers under name. A package may register one driver type under two
// names that behave differently, which [RequireDriver]'s comparison of types
// cannot tell apart.
func OpenedAs(db *sql.DB, name string) (bool, error) {
	registered, err := registeredDriver(name)
	if err != nil {
		return false, err
	}
	return db.Driver() == registered, nil
}

// qualifiedTypeName names a driver type with its package path, so two drivers
// whose packages share a name, such as modernc.org/sqlite and
// github.com/glebarez/go-sqlite, read differently.
func qualifiedTypeName(t reflect.Type) string {
	if t == nil {
		return "nil"
	}
	base, prefix := t, ""
	if t.Kind() == reflect.Pointer {
		base, prefix = t.Elem(), "*"
	}
	if base.PkgPath() == "" || base.Name() == "" {
		return t.String()
	}
	return prefix + base.PkgPath() + "." + base.Name()
}

// registeredDriver is the driver database/sql registers under name. sql.Open
// dials nothing, and every driver Ptah registers accepts an empty data source
// there, so the pool it returns serves only to reach the driver.
func registeredDriver(name string) (driver.Driver, error) {
	db, err := sql.Open(name, "")
	if err != nil {
		return nil, fmt.Errorf("failed to look up the %q database/sql driver: %w", name, err)
	}
	defer db.Close()
	return db.Driver(), nil
}

// quotedList names drivers for a sentence: "a", "a" or "b".
func quotedList(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = strconv.Quote(name)
	}
	if len(quoted) < 2 {
		return strings.Join(quoted, "")
	}
	return strings.Join(quoted[:len(quoted)-1], ", ") + " or " + quoted[len(quoted)-1]
}

// Describe adds nothing to info.
func (Base) Describe(_ context.Context, _ *Pool, _ Request, info catalog.ServerInfo) (catalog.ServerInfo, error) {
	return info, nil
}

// Refine keeps caps.
func (Base) Refine(_ context.Context, _ *Pool, _ Request, _ catalog.ServerInfo, caps capability.Capabilities) (capability.Capabilities, error) {
	return caps, nil
}

// NewReader returns nil: an engine that connects provides its reader.
func (Base) NewReader(*Pool, catalog.ServerInfo, sqlrunner.Runner) catalog.SchemaReader { return nil }

// NewWriter returns nil: an engine that connects provides its writer.
func (Base) NewWriter(*Pool, catalog.ServerInfo, sqlrunner.Runner, *sql.Conn) catalog.SchemaWriter {
	return nil
}

// RefineSession keeps caps.
func (Base) RefineSession(
	_ context.Context, _ *sql.Conn, _ catalog.ServerInfo, caps, _ capability.Capabilities,
) (capability.Capabilities, error) {
	return caps, nil
}

// Transactional answers true.
func (Base) Transactional() bool { return true }

// ReadOnlyTransaction passes opts through, with no statement.
func (Base) ReadOnlyTransaction(opts *sql.TxOptions) (*sql.TxOptions, string) { return opts, "" }

// TransactionEnded answers false.
func (Base) TransactionEnded(error) bool { return false }

// OutsideTransaction answers false: nothing says the session is outside one.
func (Base) OutsideTransaction(context.Context, *sqlrunner.Conn) bool { return false }

// KeepDDLInTransaction does nothing.
func (Base) KeepDDLInTransaction(context.Context, *sql.Tx, catalog.ServerInfo) error { return nil }

// TakeBackProbeDDL returns no function: the rollback takes back what the
// statements created.
func (Base) TakeBackProbeDDL(context.Context, *sql.Tx, catalog.ServerInfo) (func(context.Context) error, error) {
	return nil, nil
}

// PinTextReading does nothing: the engine reads statement text one way only.
func (Base) PinTextReading(context.Context, *sql.Tx) error { return nil }

// TransactionIdentity names no transaction.
func (Base) TransactionIdentity(context.Context, *sql.Tx) (string, error) { return "", nil }

// RestrictUntrustedSQL does nothing: the engine offers no session-level
// restriction.
func (Base) RestrictUntrustedSQL(context.Context, *sql.Conn) error { return nil }

// StoredValuesBySession answers false: the engine's server refuses a change
// to a stored value whatever the session's settings.
func (Base) StoredValuesBySession() bool { return false }

// KeepStoredValues sets nothing.
func (Base) KeepStoredValues(context.Context, *sql.Conn) (StoredValuesWindow, error) {
	return nil, nil
}

// StoredValueRefusal reports no refusal.
func (Base) StoredValueRefusal(error) (string, bool) { return "", false }

// MarkRead keeps schema as it is.
func (Base) MarkRead(schema *catalog.Database, _ catalog.ServerInfo) *catalog.Database { return schema }

// ResolveIdentifierSemantics answers from the connection's own semantics,
// normalized for its dialect.
func (Base) ResolveIdentifierSemantics(
	_ context.Context, _ Executor, info catalog.ServerInfo, _ []string,
) (identifier.Semantics, error) {
	return info.IdentifierSemantics.Normalize(info.Dialect), nil
}

// HoldsBytes reports whether the driver names a binary column type.
//
// The name is what decides, because the Go type cannot. go-sql-driver/mysql
// scans character, numeric, date and JSON columns as []byte, go-mssqldb does the
// same for DECIMAL and MONEY, and pgx for JSON, JSONB and XML; each of them names
// the column type. go-ora returns []byte for a binary value and names no
// column type, so a column with no name keeps its bytes. A length suffix such
// as VARBINARY(16) is ignored.
func (Base) HoldsBytes(databaseType string) bool {
	name, _, _ := strings.Cut(strings.ToUpper(strings.TrimSpace(databaseType)), "(")
	switch strings.TrimSpace(name) {
	case "", "BYTEA", "BINARY", "VARBINARY", "BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB", "IMAGE":
		return true
	default:
		return false
	}
}

// RowValue returns scanned unchanged.
func (Base) RowValue(_ string, scanned any) (any, error) { return scanned, nil }

// Seeds returns nil: the engine's seed files run as split statements.
func (Base) Seeds() dataext.Seeds { return nil }

// OpenDB opens a pool with database/sql. sql.Open dials nothing, so the pool
// is verified by [Ping].
func OpenDB(driverName, dataSourceName string) (*sql.DB, error) {
	db, err := sql.Open(driverName, dataSourceName)
	if err != nil {
		return nil, fmt.Errorf("failed to open database connection: %w", err)
	}
	return db, nil
}

// Ping verifies db under ctx, so a stuck or slow host cannot block the caller
// indefinitely, and closes it when the server does not answer.
func Ping(ctx context.Context, db *sql.DB) error {
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("failed to ping database: %w", err)
	}
	return nil
}

// NormalizedNames returns names sorted, without repeats and without the empty
// name: the set an identifier resolution asks the server about.
func NormalizedNames(names []string) []string {
	names = slices.Clone(names)
	names = slices.DeleteFunc(names, func(name string) bool {
		return name == ""
	})
	slices.Sort(names)
	return slices.Compact(names)
}

// OperatorSession runs SQL on the session held for a case.
type OperatorSession interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

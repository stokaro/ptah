// Package dataset loads a local dataset into a migration test database: rows
// read from CSV files or generated from declarative rules, selected
// repeatably, masked in memory, and written in one transaction.
//
// It sits below migration/dbtest, which runs the `dataset` step and records
// what the step loaded in a profile. The work is split in three phases so that
// a shape the loader cannot honor is refused before any row is written:
//
//   - [Open] reads the manifest and every CSV file once, within fixed size and
//     row ceilings, checksums them, reads masking salts from the environment,
//     and validates everything that does not depend on the database.
//   - [Dataset.Plan] takes the shape of each table from the catalog and
//     refuses what would break a key: a mask that is not injective on a key
//     column, a foreign key whose two sides are masked differently, a
//     reference cycle, a generated table with no unique source for a key. It
//     then selects, masks and generates the rows in memory.
//   - [Plan.Load] writes the rows, parents first, through an [Engine].
//
// No message the package returns quotes a value read from a file: a refusal
// names the file, the line, the table and the column.
package dataset

import (
	"context"
	"database/sql"
	"errors"
)

// Fixed ceilings on what one manifest may read or produce. A manifest may set
// lower limits for itself; it cannot raise these.
const (
	// MaxManifestBytes is the largest manifest file read.
	MaxManifestBytes int64 = 1 << 20
	// MaxFileBytes is the largest CSV file read.
	MaxFileBytes int64 = 64 << 20
	// MaxTableRows is the most rows one table may read from its file or
	// generate.
	MaxTableRows = 1_000_000
	// MaxManifestRows is the most rows all tables of one manifest may read or
	// generate together.
	MaxManifestRows = 2_000_000
	// MinSaltBytes is the shortest salt a HASH mask accepts. A short key makes
	// the digest of a low-cardinality column cheap to reverse by hashing every
	// candidate.
	MinSaltBytes = 16
)

// ErrRefused is what every refusal matches with errors.Is: a dataset the
// loader will not load as written. Nothing has been written when it is
// returned. A refusal's message is its reason alone, so a caller wraps it in
// the context it knows.
var ErrRefused = errors.New("cannot load the dataset")

// refusal is a reason that matches [ErrRefused].
type refusal struct{ reason string }

func (r *refusal) Error() string { return r.reason }

func (r *refusal) Is(target error) bool { return target == ErrRefused }

// Table is the shape of one table, as the engine's catalog reports it.
type Table struct {
	// Name is the qualified name, quoted where the engine needs quotes, so it
	// is both what a message shows and what a statement names.
	Name string
	// Columns lists every column in position order.
	Columns []Column
	// Keys lists the primary key and every unique index.
	Keys []Key
	// ForeignKeys lists the foreign keys this table declares.
	ForeignKeys []ForeignKey
}

// Column is one column of a [Table].
type Column struct {
	Name string
	// Type is the type name a value is cast to on insert, without length or
	// precision, so an over-long value fails rather than being truncated.
	Type string
	// Kind classifies Type for the generators and masks; see the Kind
	// constants. A type the package does not classify has an empty Kind.
	Kind Kind
	// MaxLength is the character limit of a bounded text type, and zero for
	// an unbounded one.
	MaxLength int
	// NotNull reports a NOT NULL column.
	NotNull bool
	// HasDefault reports a column the server fills when an insert omits it.
	HasDefault bool
	// UniqueDefault reports a default the server makes unique per row: an
	// identity column or a sequence default.
	UniqueDefault bool
	// Computed reports a column the server computes and an insert cannot
	// name.
	Computed bool
}

// Kind classifies a column type.
type Kind string

// The column kinds a generator or a mask recognizes.
const (
	KindInteger   Kind = "integer"
	KindNumeric   Kind = "numeric"
	KindText      Kind = "text"
	KindBoolean   Kind = "boolean"
	KindDate      Kind = "date"
	KindTimestamp Kind = "timestamp"
	KindUUID      Kind = "uuid"
)

// Key is a primary key or a unique index.
type Key struct {
	// Name is the constraint or index name, for messages.
	Name    string
	Columns []string
	Primary bool
	// Conditional reports an index with a predicate or an expression column,
	// which the loader cannot evaluate in memory.
	Conditional bool
}

// ForeignKey is one foreign key a table declares.
type ForeignKey struct {
	// Name is the constraint name, for messages.
	Name string
	// Columns are the referencing columns, paired by position with
	// ParentColumns.
	Columns []string
	// Parent is the referenced table's qualified name, spelled as
	// [Table.Name] spells it.
	Parent        string
	ParentColumns []string
}

// Engine is what the loader needs from a database engine. Every call runs in
// the transaction the load holds, so a failure leaves no row behind.
type Engine interface {
	// Describe reads the shape of the table a manifest names, written as
	// `table` or `schema.table`.
	Describe(ctx context.Context, tx *sql.Tx, name string) (Table, error)
	// Insert writes rows into table. Each row holds one value per column, in
	// the order columns names them; an invalid value is NULL.
	Insert(ctx context.Context, tx *sql.Tx, table Table, columns []string, rows [][]sql.NullString) error
	// Values reads the non-null values of one column of the table named
	// table, as text, in a stable order, and at most limit of them.
	Values(ctx context.Context, tx *sql.Tx, table, column string, limit int) ([]string, error)
}

// Record is what a load did, with no value in it: where the rows came from,
// how they were chosen and masked, and how many were written.
type Record struct {
	// Manifest is the manifest path as the step named it.
	Manifest string
	// SHA256 is the digest of the manifest bytes.
	SHA256 string
	// Seed is the selection and generation seed.
	Seed int64
	// Tables lists the tables in load order.
	Tables []TableRecord
}

// TableRecord is what a load did to one table.
type TableRecord struct {
	Table string
	// Source is "csv" or "generate".
	Source string
	// File and FileSHA256 identify a CSV file, as the manifest names it.
	File       string
	FileSHA256 string
	// RowsRead counts the rows of the file, or the rows generated.
	RowsRead int
	// RowsWithoutParent counts the file rows left out because a foreign key
	// named a parent row the selection did not keep.
	RowsWithoutParent int
	// RowsLoaded counts the rows written.
	RowsLoaded int
	// Sample is the selection rule, "rows N" or "fraction F", and empty when
	// every row is kept.
	Sample string
	// Masks lists the masks applied, without their secrets.
	Masks []MaskRecord
}

// MaskRecord is one applied mask: the columns and the method, with
// PARTIAL's kept suffix length. A salt, a token, a pattern and a replacement
// are left out: the first is a secret, and the others may quote a value.
type MaskRecord struct {
	Columns   []string
	Method    string
	KeepRight int
}

// Refusef returns a refusal, matching [ErrRefused], with the formatted
// reason. An engine uses it for a table it cannot load, such as one that does
// not exist.
func Refusef(format string, args ...any) error { return refusef(format, args...) }

package descriptor

// Literals states how an engine spells a value written into a statement as a
// literal, as migration/datadiff writes the rows of a data migration. The zero
// value is the standard spelling: TRUE and FALSE, a backslash read as itself,
// a moment as quoted text without its offset, and no binary literal, so a
// binary value is refused.
type Literals struct {
	// NumericBool writes a boolean as 1 or 0 rather than as TRUE or FALSE.
	NumericBool bool `json:"numeric_bool,omitempty"`
	// BackslashEscapes reports whether a string literal reads a backslash as
	// the start of an escape, so a backslash in a value is doubled.
	BackslashEscapes bool `json:"backslash_escapes,omitempty"`
	// BinaryPrefix and BinarySuffix surround the hexadecimal digits of a
	// binary value, as `X'` and `'` do. An empty BinaryPrefix means the
	// engine has no binary literal the renderer knows, and a binary value is
	// refused rather than guessed at.
	BinaryPrefix string `json:"binary_prefix,omitempty"`
	// BinarySuffix follows the hexadecimal digits; see BinaryPrefix.
	BinarySuffix string `json:"binary_suffix,omitempty"`
	// TimestampPrefix is written in front of the quoted text of a moment,
	// such as "TIMESTAMP ", for an engine that reads bare text through a
	// session format.
	TimestampPrefix string `json:"timestamp_prefix,omitempty"`
	// TimestampOffset writes a moment with its numeric UTC offset, for an
	// engine whose timestamp literal accepts one and keeps the instant.
	TimestampOffset bool `json:"timestamp_offset,omitempty"`
	// ByOwner reports that the engine's owner writes the literals whose form
	// the column's declared type decides, through the dataext.Literals
	// service its runtime provides. A renderer given no such service refuses
	// the engine rather than write those literals from the value alone.
	ByOwner bool `json:"by_owner,omitempty"`
}

// ManagedData states how an engine's managed rows are compared and changed.
type ManagedData struct {
	// OverrideSystemValue permits explicit ALWAYS identity values with
	// OVERRIDING SYSTEM VALUE on an INSERT.
	OverrideSystemValue bool `json:"override_system_value,omitempty"`

	// AlterTableUpdate writes a row change as `ALTER TABLE ... UPDATE`, the
	// engine's mutation, rather than as an UPDATE statement.
	AlterTableUpdate bool `json:"alter_table_update,omitempty"`
	// DateTimeWallClock compares DATETIME values by their clock fields and
	// renders declared text without an offset. The column stores no time zone,
	// while a driver may scan it as text or assign a connection location.
	DateTimeWallClock bool `json:"datetime_wall_clock,omitempty"`
	// DateIncludesTime reports that DATE stores both the date and clock fields.
	DateIncludesTime bool `json:"date_includes_time,omitempty"`
	// DecimalFloat reports that FLOAT uses the database's decimal number type.
	DecimalFloat bool `json:"decimal_float,omitempty"`
	// CanonicalJSON reports that JSON is stored in a normalized binary form.
	CanonicalJSON bool `json:"canonical_json,omitempty"`
	// FlexibleUUID reports that UUID input accepts braces and hyphens between
	// any four-digit groups.
	FlexibleUUID bool `json:"flexible_uuid,omitempty"`
	// IdentityRefusesInsert is which identity columns refuse an explicit value
	// in an INSERT, so that re-inserting a deleted row's value on rollback
	// would fail. Empty means none does.
	IdentityRefusesInsert IdentityInsert `json:"identity_refuses_insert,omitempty"`
	// SequenceSeed is the statement a checkpoint runs after it inserts the
	// rows of a table, once for each column whose values a sequence it owns
	// gives: a serial type or an identity. A row inserted with its value
	// leaves the sequence where it was, so without the statement the next row
	// that takes a value from the sequence collides with one the checkpoint
	// inserted. It writes [SeedTable] where it names the table as an
	// identifier and [SeedTableText] where it names that identifier inside a
	// string literal, [SeedColumn] where it names the column as an identifier
	// and [SeedColumnText] where it names the column's stored name inside a
	// string literal, [SeedStart] for the first value the sequence gives, and
	// [SeedAggregate] and [SeedComparison] for the direction it counts in.
	// Empty means a row inserted with its value moves the engine's counter by
	// itself, as AUTO_INCREMENT does on MySQL.
	SequenceSeed string `json:"sequence_seed,omitempty"`
	// SharedSequenceSeed is the statement a checkpoint runs, after it inserts
	// the rows of every table it carries, for a sequence that more than one
	// column draws from, or that a column draws from by its default without
	// owning it. It moves the sequence past the values of all of those
	// columns at once: one statement per column would leave the sequence at
	// the last column's largest value, below another's. It writes
	// [SeedSequenceText] where it names the sequence inside a string literal,
	// [SeedValues] for a query whose one column holds every value those
	// columns carry, and [SeedStart], [SeedAggregate] and [SeedComparison] as
	// [ManagedData.SequenceSeed] does. Empty where SequenceSeed is empty.
	SharedSequenceSeed string `json:"shared_sequence_seed,omitempty"`
	// TypedRows reports that the engine's owner types the declared and live
	// rows before they are compared, and the rows a checkpoint bootstraps
	// before they are written, through the dataext.Rows service its runtime
	// provides. A caller given no such service refuses the engine.
	TypedRows bool `json:"typed_rows,omitempty"`
}

// TrackerTable and TrackerTableText are the placeholders a [Seeds.Tracker]
// statement writes for the tracker table's name. The seeder replaces
// TrackerTable with the name as an identifier and TrackerTableText with the
// same name as the body of a string literal, its single quotes doubled. The
// name is schema_seeds, qualified by the schema the connection keeps Ptah's
// tables in where the connection names one (catalog.ServerInfo.MetadataSchema).
const (
	TrackerTable     = "{{table}}"
	TrackerTableText = "{{table_text}}"
)

// SeedTable, SeedTableText, SeedColumn, SeedColumnText, SeedStart,
// SeedAggregate, SeedComparison, SeedSequenceText and SeedValues are the
// placeholders a [ManagedData.SequenceSeed] or
// [ManagedData.SharedSequenceSeed] statement writes. The checkpoint replaces
// SeedTable with the table's name as an identifier, qualified where the
// checkpoint names a schema, and SeedTableText with the same spelling as the
// body of a string literal, its single quotes doubled. It replaces
// SeedColumn with the column's name as an identifier, SeedColumnText with the
// name as stored, as the body of a string literal, and SeedStart with the
// sequence's first value as an integer literal. SeedAggregate is max for a
// sequence that counts up and min for one that counts down, and
// SeedComparison is >= and <= the same way, so the statement reads the value
// furthest along and compares it with the first. SeedSequenceText is the
// sequence's name as an identifier, qualified where the read names its
// schema, as the body of a string literal, and SeedValues is a query whose
// one column holds the values of every column that draws from the sequence.
const (
	SeedTable        = "{{table}}"
	SeedTableText    = "{{table_text}}"
	SeedColumn       = "{{column}}"
	SeedColumnText   = "{{column_text}}"
	SeedStart        = "{{start}}"
	SeedAggregate    = "{{aggregate}}"
	SeedComparison   = "{{comparison}}"
	SeedSequenceText = "{{sequence_text}}"
	SeedValues       = "{{values}}"
)

// IdentityInsert names the identity columns that refuse an explicit value.
type IdentityInsert string

const (
	// IdentityInsertAutoIncrement is every column the reader reports as
	// auto-increment.
	IdentityInsertAutoIncrement IdentityInsert = "auto-increment"
	// IdentityInsertGeneratedAlways is every column generated ALWAYS as an
	// identity. A BY DEFAULT identity takes an explicit value.
	IdentityInsertGeneratedAlways IdentityInsert = "generated-always"
)

// Seeds states how migration/seeder runs seed files and records them in its
// tracker table, schema_seeds.
type Seeds struct {
	// Tracker is the statement that creates the tracker table when it is
	// absent. It runs on every seed run, so it succeeds against a table that
	// exists. It writes [TrackerTable] where it names the table as an
	// identifier and [TrackerTableText] where it names the table inside a
	// string literal. Empty takes the portable CREATE TABLE IF NOT EXISTS.
	Tracker string `json:"tracker,omitempty"`
	// Transactional runs each seed file in one transaction with the row that
	// records it. Without it the statements run one by one, and an
	// idempotent run is refused.
	Transactional bool `json:"transactional,omitempty"`
	// TablesQuery lists the base tables of the connection's schema, taking no
	// parameter. Empty takes the portable information_schema query, bound to
	// the connection's schema.
	TablesQuery string `json:"tables_query,omitempty"`
	// ByOwner reports that the engine runs each seed file and lists the
	// tables through its own dataext.Seeds service, which a connection to the
	// engine provides (dbschema.DatabaseConnection.Seeds). A seed run on a
	// connection without one refuses the engine.
	ByOwner bool `json:"by_owner,omitempty"`
}

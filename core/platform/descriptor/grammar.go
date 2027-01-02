package descriptor

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"ptah.run/internal/statementform"
)

// Grammar states where the engine's DDL grammar differs, as the shared DDL
// parser, internal/parser, reads it. The parser reads a document of no
// dialect, and one of a dialect no descriptor carries, permissively, taking
// any engine's spelling; with a descriptor it reads the engine's grammar as
// stated here.
//
// The zero value is an engine that has none of the constructs below and
// restricts none of the shared ones: a table body declares no index, a
// constraint takes no ENFORCED, NOT VALID or MATCH clause, every deferral
// clause is read as PostgreSQL reads it, ALTER TABLE has no MODIFY, and a
// routine is read best effort.
//
// A field that ends in Refusal holds the sentence the parser writes after the
// position of a construct it refuses, such as "SQLite takes it only after
// [NOT] DEFERRABLE". The sentence is the engine's own measured answer, which
// is why it is data: it names the release that answers so and the error it
// answers with. Empty means the engine takes the construct.
type Grammar struct {
	// TrailingTableComma permits a comma after the last table element.
	TrailingTableComma bool `json:"trailing_table_comma,omitempty"`
	// ReferencesPrimaryKey permits REFERENCES without a column list.
	ReferencesPrimaryKey bool `json:"references_primary_key,omitempty"`
	// AlterTableIfExists permits IF EXISTS before the table name.
	AlterTableIfExists bool `json:"alter_table_if_exists,omitempty"`

	// Columns states how a column definition is read.
	Columns ColumnGrammar `json:"columns,omitzero"`
	// Constraints states how a table constraint and a column's REFERENCES
	// are read.
	Constraints ConstraintGrammar `json:"constraints,omitzero"`
	// Keys states how a key or an index declared in a table body is read.
	Keys KeyGrammar `json:"keys,omitzero"`
	// Indexes states how CREATE INDEX, ALTER INDEX and DROP INDEX are read.
	Indexes IndexGrammar `json:"indexes,omitzero"`
	// AlterTable states how the clauses of an ALTER TABLE are read.
	AlterTable AlterTableGrammar `json:"alter_table,omitzero"`
	// Statements states which statements of the shared grammar the engine
	// writes as it does.
	Statements StatementGrammar `json:"statements,omitzero"`
	// Forms states the statements the engine writes in a form of its own.
	Forms StatementForms `json:"forms,omitzero"`
	// Routines states how a routine, a trigger and an anonymous code block
	// are read.
	Routines RoutineGrammar `json:"routines,omitzero"`
}

// ColumnGrammar states how the engine reads a column definition.
type ColumnGrammar struct {
	// MaxLength permits MAX as a size for variable length types.
	MaxLength bool `json:"max_length,omitempty"`
	// RejectNullConflict refuses explicit NULL and NOT NULL together.
	RejectNullConflict bool `json:"reject_null_conflict,omitempty"`
	// NotNullWins keeps NOT NULL when NULL follows it.
	NotNullWins bool `json:"not_null_wins,omitempty"`
	// ArrayTypeKeyword accepts ARRAY or ARRAY[n] after a type.
	ArrayTypeKeyword bool `json:"array_type_keyword,omitempty"`
	// LiteralCasts accepts ::type after a number or Boolean default.
	LiteralCasts bool `json:"literal_casts,omitempty"`
	// BitStringDefaults and HexStringDefaults accept B'...' and X'...'.
	BitStringDefaults bool `json:"bit_string_defaults,omitempty"`
	// HexStringDefaults accepts a hexadecimal literal as a default.
	HexStringDefaults bool `json:"hex_string_defaults,omitempty"`
	// DropStoredExpression reports that ALTER COLUMN DROP EXPRESSION can
	// make a stored generated column ordinary.
	DropStoredExpression bool `json:"drop_stored_expression,omitempty"`
	// TimestampLocalTimeZone reports that TIMESTAMP accepts WITH LOCAL TIME ZONE,
	// including after an explicit fractional precision.
	TimestampLocalTimeZone bool `json:"timestamp_local_time_zone,omitempty"`
	// CurrentTimestampNiladic reports that CURRENT_TIMESTAMP is a keyword
	// without parentheses, while the other current-time names do not share
	// that grammar. SQL Server accepts it as a default expression.
	CurrentTimestampNiladic bool `json:"current_timestamp_niladic,omitempty"`
	// CurrentTimeKeywords reports that CURRENT_TIMESTAMP, CURRENT_DATE,
	// CURRENT_TIME, LOCALTIMESTAMP and LOCALTIME are keywords that take no
	// empty argument list, so a default written with one of them is kept as
	// written. Without it a default of CURRENT_TIMESTAMP, CURRENT_DATE or
	// CURRENT_TIME is read as a call, with `()` after it.
	CurrentTimeKeywords bool `json:"current_time_keywords,omitempty"`
	// NiladicFunctions names the functions, beside the current-time
	// keywords, that a default calls without parentheses, in upper case:
	// Oracle's SYSDATE, SYSTIMESTAMP, USER and UID, among others. A default
	// of one is kept as the expression written. A word not named here is read
	// as BareWordRefusal and BareWordExpressions say.
	NiladicFunctions []string `json:"niladic_functions,omitempty"`
	// BareWordRefusal says why a default that is one word alone, such as
	// DEFAULT abc, is refused: the word is no boolean, no NULL, no
	// current-time keyword and no function of NiladicFunctions. The parser
	// names the quoted string before the sentence. It is set for an engine
	// that answers an error to the word, such as PostgreSQL, which reads it as
	// a column reference. With it empty and BareWordExpressions false, the
	// word is a value, which a renderer writes as the string 'abc', as SQLite
	// stores it.
	BareWordRefusal string `json:"bare_word_refusal,omitempty"`
	// BareWordExpressions reports that such a word is an expression, a column
	// or a function name, as MariaDB and ClickHouse read DEFAULT b. A default
	// of one is kept as written. It cannot be set with BareWordRefusal.
	BareWordExpressions bool `json:"bare_word_expressions,omitempty"`
	// QuotedNameStrings reports that a default that is a quoted name alone,
	// "x", `x` or [x], is the string x, as SQLite reads DEFAULT "new". Without
	// it, such a default follows the bare word rules: BareWordRefusal refuses
	// it, and BareWordExpressions keeps it as written. It cannot be set with
	// either. A dialect that reads a double-quoted token as a string, as the
	// MySQL family does, has no quoted name there.
	QuotedNameStrings bool `json:"quoted_name_strings,omitempty"`
	// RelativeTimeLiterals names, in upper case, the date and time input
	// strings the engine reads as a moment relative to when it reads them,
	// such as PostgreSQL's 'now' and 'today'. The engine reads a default
	// when the table is created, so a default of one on a date or time column
	// holds that moment for every row, and a comparison with the declaration
	// changes the column on every apply. The parser refuses one.
	RelativeTimeLiterals []string `json:"relative_time_literals,omitempty"`
	// EmptyCallFunctions names, in upper case, the functions a default may
	// write bare that the engine refuses with an empty argument list, such as
	// Oracle's SYSDATE(). A precision, as in SYSTIMESTAMP(3), is no empty
	// list. A function the engine calls either way, such as Oracle's
	// SESSIONTIMEZONE, is left out.
	EmptyCallFunctions []string `json:"empty_call_functions,omitempty"`
	// SequencePseudocolumns names, in upper case, the pseudocolumns a default
	// reads from a sequence by writing them after its name, as Oracle's
	// NEXTVAL and CURRVAL: `seq.NEXTVAL`, `app.seq.CURRVAL` or
	// `"Seq".NEXTVAL`. A default naming one is kept as the expression
	// written, and compared with the catalog by the names the catalog
	// stores, without a schema that names the table's own. Without its name,
	// the qualified word is read as a literal value, which a renderer writes
	// as a string.
	SequencePseudocolumns []string `json:"sequence_pseudocolumns,omitempty"`
	// NextValueClause names, in upper case and separated by one space, the
	// words a default writes before a sequence's name to read its next value,
	// as SQL Server's NEXT VALUE FOR: `NEXT VALUE FOR seq` or
	// `NEXT VALUE FOR [dbo].[seq]`. A default holding the clause is kept as
	// the expression written, and compared with the catalog by the name it
	// reads, each part without its brackets or quotes. Empty reads no such
	// clause, and a renderer writes NEXT as a literal value.
	NextValueClause string `json:"next_value_clause,omitempty"`
	// EmptyCallRefusal says why a default that writes a function of
	// EmptyCallFunctions with an empty argument list is refused. The parser
	// names the bare spelling before the sentence. The two fields are set
	// together or not at all.
	EmptyCallRefusal string `json:"empty_call_refusal,omitempty"`
	// DefaultOperatorRefusal says why a default that continues with a binary
	// operator outside parentheses, such as DEFAULT 5 - 2, is refused, for an
	// engine that takes an expression default only in parentheses. The parser
	// writes the parenthesized form, DEFAULT (5 - 2), before the sentence.
	// Empty reads the operator into the default.
	DefaultOperatorRefusal string `json:"default_operator_refusal,omitempty"`
	// DefaultPredicates states which comparisons and predicates a default
	// written without parentheses reads, as in DEFAULT a = 1 OR b = 3, for an
	// engine that reads some of them there and answers a syntax error to the
	// rest. The zero value reads every one.
	DefaultPredicates DefaultPredicates `json:"default_predicates,omitzero"`
	// DefaultPipesRefusal says why a default that holds ||, in parentheses or
	// without, is refused, for an engine that reads || by the session's SQL
	// mode: as OR under one mode and as concatenation under another. The
	// parser names the CONCAT form before the sentence. Empty reads || as an
	// operator of the default.
	DefaultPipesRefusal string `json:"default_pipes_refusal,omitempty"`
	// SecondCheckRefusal says why a column definition that writes a second
	// CHECK is refused. Empty reads the second CHECK as the table's.
	SecondCheckRefusal string `json:"second_check_refusal,omitempty"`
	// ReferencesRefusal says why a column-level REFERENCES clause is refused,
	// for an engine where what the clause builds depends on a release the
	// reader cannot know. Empty reads the clause as the column's foreign key.
	ReferencesRefusal string `json:"references_refusal,omitempty"`
	// Constraint is which column constraint a CONSTRAINT keyword may precede,
	// for an engine that takes it before one kind alone. The zero value takes
	// CONSTRAINT before every kind, and only with a name after it.
	Constraint ColumnConstraint `json:"constraint,omitzero"`
	// ModifyRefusesReferences reports that the column definition of an ALTER
	// TABLE ... MODIFY takes no REFERENCES clause, with CONSTRAINT or without.
	ModifyRefusesReferences bool `json:"modify_refuses_references,omitempty"`
	// TypeArgumentsAreTypes reports that a type's arguments may be bare type
	// names, as ClickHouse's Nullable(T) and Array(T) take. Without it, a
	// column whose type arguments all name columns of its table is refused as
	// an index or constraint whose keyword is misspelled.
	TypeArgumentsAreTypes bool `json:"type_arguments_are_types,omitempty"`
	// LikeNamesColumn reports that LIKE is not reserved, so an unquoted LIKE
	// where a column name is read names a column, as SQLite and ClickHouse
	// read it. Without it the word is refused there: the engine reserves it,
	// and `LIKE b` in a column list copies the columns of the table b, which
	// the parser does not read.
	LikeNamesColumn bool `json:"like_names_column,omitempty"`
	// StoredStringDefaults reports that a string default is read as the one
	// spelling the server stores whichever constant the file wrote, so that
	// `$$x$$` and `E'x'` are the default 'x'. Without it a string default is
	// kept as written.
	StoredStringDefaults bool `json:"stored_string_defaults,omitempty"`
	// StoredStringEscapes reports that the spelling a server stores a string default in
	// escapes with a backslash rather than doubling a quote: ClickHouse reports `'it''s'`
	// as `'it\'s'`. It has no effect without StoredStringDefaults.
	StoredStringEscapes bool `json:"stored_string_escapes,omitempty"`
	// IdentityProperty reports that IDENTITY, with or without a (seed,
	// increment) pair, makes the column an identity column, as T-SQL writes
	// it. A bare IDENTITY is IDENTITY(1, 1). Without it IDENTITY is refused
	// as an unsupported column attribute.
	IdentityProperty bool `json:"identity_property,omitempty"`
	// PersistedComputedColumns reports that a column written `AS (expr)` is
	// computed when it is read, and one written `AS (expr) PERSISTED` is
	// stored, as T-SQL writes them. The column reads VIRTUAL or PERSISTED as
	// its generated kind. Without it a bare `AS (expr)` states no kind, which
	// is the target's default, and PERSISTED is refused as an unsupported
	// column attribute.
	PersistedComputedColumns bool `json:"persisted_computed_columns,omitempty"`
	// QualifiedCollations reports that a column's COLLATE names a collation
	// by a name or by a schema and a name, each an identifier that folds to
	// lower case unless it is quoted. The model keeps the name the server
	// finds: a bare name, or the schema and the name each quoted. Without it
	// the name is kept as written.
	QualifiedCollations bool `json:"qualified_collations,omitempty"`
	// ArrayDefaults reports that a DEFAULT may open with an array literal
	// written in brackets, `[1, 2]`, as ClickHouse's SHOW CREATE TABLE prints
	// the default of an Array column. Without it a DEFAULT that opens with
	// `[` is refused at the bracket.
	ArrayDefaults bool `json:"array_defaults,omitempty"`
	// ArrayConstructors reports that a DEFAULT may be an array constructor,
	// `ARRAY[1, 2]`, as PostgreSQL writes one. Without it a DEFAULT that opens
	// with the word ARRAY is refused there: MySQL, MariaDB, Oracle, SQLite and
	// SQL Server have no such constructor, and ClickHouse reads it as an index
	// on a column named array.
	ArrayConstructors bool `json:"array_constructors,omitempty"`
	// NationalStringDefaults reports that a DEFAULT may be a Unicode string
	// constant, N'x', as T-SQL writes one: an upper-case N directly before
	// the opening quote. The default is the string 'x', which a renderer writes back as a
	// Unicode constant beside a Unicode character type. Without it the N is
	// read as a name, and the column definition is refused at the quote.
	NationalStringDefaults bool `json:"national_string_defaults,omitempty"`
	// ElementAccess reports that an operand of a default may be followed by
	// an index in brackets, `[1, 2][1]` or `tags[1]`, which reads one element
	// of an array, a map or a tuple. The index belongs to the expression,
	// and an operator may follow it. Without it a `[` after an operand ends
	// the default, and the column definition is refused there.
	ElementAccess bool `json:"element_access,omitempty"`
	// CaseDefaults reports that a default may hold a CASE expression written
	// without parentheses, as in DEFAULT CASE WHEN a > 0 THEN 1 ELSE 0 END.
	// The expression runs from CASE to the END that closes it, so a word
	// inside it that would open a column clause, such as the NULL of THEN
	// NULL, is the expression's; an operator or a `::` cast may follow the
	// END. A CASE that the default does not close with END is refused there.
	// Without it CASE is a value, and the column definition is refused at the
	// word after it.
	CaseDefaults bool `json:"case_defaults,omitempty"`
	// IntervalDefaults reports that a default may open with INTERVAL, as in
	// DEFAULT INTERVAL 1 DAY + now() or DEFAULT INTERVAL '1 day' + now(). The
	// default is read as the rest of an expression after an operator is.
	// Without it INTERVAL is a value, and the column definition is refused at
	// the amount after it.
	IntervalDefaults bool `json:"interval_defaults,omitempty"`
	// WordCasts reports that a `::` cast may follow the word that opens a
	// default: a name, as in DEFAULT id::Int64, or a number written without a
	// sign, as in DEFAULT 1::Int32. Without it the column definition is
	// refused at the `::`. A string, a call and a group take a cast on every
	// engine.
	WordCasts bool `json:"word_casts,omitempty"`
	// UnreadClauses are the words that open a column clause the parser does
	// not read, such as ClickHouse's SETTINGS and STATISTICS, each one
	// upper-case word. The column definition is refused at the word, and a
	// default, a computed expression or an owner's column option written
	// before it ends there. Without them the word is read into an expression
	// written without parentheses before it: `DEFAULT 1 + 1 SETTINGS (...)`
	// would keep the clause as part of the default.
	UnreadClauses []string `json:"unread_clauses,omitempty"`
	// GroupedTupleRefusal says why a default, or the expression of a computed
	// column, that writes a tuple as a list in a group of its own, as in
	// ((1, 2)) or a IN ((1, 2)), is refused, for an engine whose releases read
	// that group as different values. The parser refuses one a SQL file
	// writes, and schema validation and table preparation one any other
	// source declares; each writes the tuple, (1, 2), and the tuple that
	// holds it, tuple((1, 2)), before the sentence. A parenthesis right after a
	// function name opens its call, so tuple((1, 2)) is read; the words of the
	// engine's Comparison.OperatorPrecedence tell a function name from an
	// operator. Empty reads the group as any other.
	GroupedTupleRefusal string `json:"grouped_tuple_refusal,omitempty"`
	// ComputedKinds are the words that give a column a value computed from
	// the expression written after them, in place of a DEFAULT, as
	// ClickHouse's MATERIALIZED, ALIAS and EPHEMERAL do. The column reads the
	// word as its generated kind and the expression as written. A column
	// takes one such clause or one DEFAULT, never both. Without them each
	// word is an unsupported column attribute.
	ComputedKinds []ComputedKind `json:"computed_kinds,omitempty"`
}

// ComputedKind is one word of [ColumnGrammar.ComputedKinds].
type ComputedKind struct {
	// Keyword opens the clause and is the generated kind the column reads,
	// one upper-case word.
	Keyword string `json:"keyword"`
	// ExpressionOptional reports that the word may stand without an
	// expression, as ClickHouse's EPHEMERAL does: before the end of the
	// column or before a COMMENT. The column then reads an empty generated
	// expression. After any word, every other token starts the expression,
	// a word that opens another column clause included.
	ExpressionOptional bool `json:"expression_optional,omitempty"`
}

// DefaultPredicates states which comparisons and predicates an engine reads
// in a default written without parentheses: after the first operand, or
// before it for a NOT. With Refusal empty the engine reads every form, each
// with the operands after it, and the fields that name a form are not set.
// With Refusal set, a form no field names is refused at its operator or word.
type DefaultPredicates struct {
	// Refusal says why a form the other fields leave out is refused, as
	// PostgreSQL answers a syntax error to DEFAULT 1 IS NULL. Empty reads
	// every form.
	Refusal string `json:"refusal,omitempty"`
	// Comparison reads =, <>, !=, <, >, <=, >= and <=>, as in DEFAULT 1 + 1 = 2.
	Comparison bool `json:"comparison,omitempty"`
	// DoubleEquals reads == as a comparison, as in DEFAULT a == 1.
	DoubleEquals bool `json:"double_equals,omitempty"`
	// Shift reads the shifts << and >>, as in DEFAULT 1 << 2.
	Shift bool `json:"shift,omitempty"`
	// DistinctFrom reads IS [NOT] DISTINCT FROM.
	DistinctFrom bool `json:"distinct_from,omitempty"`
	// Is reads IS [NOT] NULL and every other IS test but DISTINCT FROM.
	Is bool `json:"is,omitempty"`
	// Logical reads AND and OR, and a NOT before an operand.
	Logical bool `json:"logical,omitempty"`
	// Between reads [NOT] BETWEEN low AND high.
	Between bool `json:"between,omitempty"`
	// In reads [NOT] IN (list).
	In bool `json:"in,omitempty"`
	// Like reads [NOT] LIKE.
	Like bool `json:"like,omitempty"`
}

// readsSome reports whether the fields name a form the engine reads.
func (p DefaultPredicates) readsSome() bool {
	return p.Comparison || p.DoubleEquals || p.Shift || p.DistinctFrom || p.Is || p.Logical || p.Between || p.In || p.Like
}

// ColumnConstraint is which column constraint a CONSTRAINT keyword may
// precede, on an engine that takes it before one kind alone. On such an
// engine CONSTRAINT may also stand without a name before that kind, and is
// refused before any other word.
type ColumnConstraint struct {
	// Define is the kind CONSTRAINT may precede in the column definition of
	// CREATE TABLE and ALTER TABLE ... ADD COLUMN: [ConstraintKindCheck] or
	// [ConstraintKindReferences]. Empty means the engine does not restrict
	// it, and then Modify is empty too.
	Define string `json:"define,omitempty"`
	// Modify is the kind CONSTRAINT may precede in the column definition of
	// ALTER TABLE ... MODIFY. Empty means it may precede none there.
	Modify string `json:"modify,omitempty"`
}

const (
	// ConstraintKindCheck is the CHECK column constraint.
	ConstraintKindCheck = "CHECK"
	// ConstraintKindReferences is the REFERENCES column constraint.
	ConstraintKindReferences = "REFERENCES"
)

// ConstraintGrammar states how the engine reads a table constraint and the
// clauses after one.
type ConstraintGrammar struct {
	// TableNotNull reports that a NOT NULL constraint may name its column
	// among the table elements of CREATE TABLE.
	TableNotNull bool `json:"table_not_null,omitempty"`
	// Enforcement is where ENFORCED and NOT ENFORCED may follow a
	// constraint.
	Enforcement Enforcement `json:"enforcement,omitzero"`
	// NotValid reports that NOT VALID may follow a CHECK or a foreign key,
	// and that ALTER TABLE ... VALIDATE CONSTRAINT completes it.
	NotValid bool `json:"not_valid,omitempty"`
	// Match states how a MATCH clause after REFERENCES is read.
	Match Match `json:"match,omitzero"`
	// Deferral states how [NOT] DEFERRABLE and INITIALLY DEFERRED |
	// IMMEDIATE are read.
	Deferral Deferral `json:"deferral,omitzero"`
	// SymbolOptional reports that CONSTRAINT may stand without a name before
	// a table's PRIMARY KEY, UNIQUE, FOREIGN KEY or CHECK, which the
	// constraint then reads as unnamed, as the MySQL family takes it.
	SymbolOptional bool `json:"symbol_optional,omitempty"`
	// BareCheck reports that the condition of a table's CHECK may stand
	// without parentheses around it, as ClickHouse prints
	// `CONSTRAINT c CHECK v > 0`. The condition then runs to the end of the
	// table element. A condition written in one pair of parentheses reads as
	// the same condition without them. Without it the condition is read
	// inside parentheses and anything else is refused.
	BareCheck bool `json:"bare_check,omitempty"`
	// Assume reports that a table constraint may be `CONSTRAINT name ASSUME
	// condition`, a condition the query optimizer takes as true and no row is
	// checked against, as ClickHouse's is. Its condition is read as a CHECK's
	// is, and the name is required.
	Assume bool `json:"assume,omitempty"`
	// EnableValidate reports that ALTER TABLE ... ENABLE [VALIDATE]
	// CONSTRAINT name checks every row against a CHECK or foreign key the
	// server holds disabled, or enabled without validating its rows, and
	// enforces it from then on, as Oracle's does. A row that fails the check
	// refuses the statement and leaves the constraint as it was. A plan
	// brings such a constraint to the declared state with the statement,
	// where without it the constraint is dropped and added again.
	EnableValidate bool `json:"enable_validate,omitempty"`
	// CheckAddedFirst reports that a plan replacing a named CHECK whose
	// definition changed adds the new CHECK under a temporary name, drops the
	// old one, and renames the new one to the declared name, for an engine
	// that commits each schema statement apart. Dropped first, a refused ADD
	// leaves the table with neither CHECK. Without it the old CHECK is
	// dropped before the new one is added.
	CheckAddedFirst bool `json:"check_added_first,omitempty"`
	// PrimaryKeyDroppedFirst reports that a plan which adds a primary key to a
	// table whose key it also removes drops the old key first, because the
	// engine holds one key per table and refuses the ADD while the old key
	// stands (ORA-02260 on Oracle). Without it the removal follows the
	// additions, as every other constraint removal does.
	PrimaryKeyDroppedFirst bool `json:"primary_key_dropped_first,omitempty"`
	// OneForeignKeyPerReference reports that a table holds one foreign key
	// for a list of columns and the reference it points at, as Oracle's does:
	// a second one answers ORA-02275 whatever its name. A plan that replaces
	// such a key with one over the same columns and reference drops the old
	// key before it adds the new one. Without it the new key is added first.
	OneForeignKeyPerReference bool `json:"one_foreign_key_per_reference,omitempty"`
}

// Enforcement is where ENFORCED and NOT ENFORCED may follow a constraint.
// The zero value takes them nowhere.
type Enforcement struct {
	// Checks reports that they may follow a CHECK.
	Checks bool `json:"checks,omitempty"`
	// ForeignKeys reports that they may follow a foreign key.
	ForeignKeys bool `json:"foreign_keys,omitempty"`
	// Once reports that a constraint takes one of them. Without it the last
	// one written wins.
	Once bool `json:"once,omitempty"`
}

// Match states how a MATCH clause after REFERENCES is read. The zero value
// takes none.
type Match struct {
	// Clause reports that MATCH SIMPLE, MATCH FULL and MATCH PARTIAL may
	// follow REFERENCES. A key without the clause is MATCH SIMPLE.
	Clause bool `json:"clause,omitempty"`
	// Partial reports that the server builds a MATCH PARTIAL key. Without
	// it MATCH PARTIAL is refused as a type the server does not implement.
	Partial bool `json:"partial,omitempty"`
	// Refusal says why MATCH FULL and MATCH PARTIAL are refused, for a
	// server that accepts them and builds a MATCH SIMPLE key. Empty reads
	// them as the key's type.
	Refusal string `json:"refusal,omitempty"`
}

// Deferral states how [NOT] DEFERRABLE and INITIALLY DEFERRED | IMMEDIATE
// are read. The zero value reads them as PostgreSQL does: after a key or a
// foreign key, in any order.
type Deferral struct {
	// Refusal says why every deferral clause is refused, NOT DEFERRABLE
	// included, for an engine with no deferrable constraints.
	Refusal string `json:"refusal,omitempty"`
	// KeyRefusal says why a deferral clause after a PRIMARY KEY, a UNIQUE or
	// a CHECK is refused, for an engine that takes one after a foreign key
	// alone. The parser writes ", not after" and the kind after it.
	KeyRefusal string `json:"key_refusal,omitempty"`
	// LoneInitiallyRefusal says why INITIALLY is refused where no [NOT]
	// DEFERRABLE comes before it.
	LoneInitiallyRefusal string `json:"lone_initially_refusal,omitempty"`
	// Checks reports that a table's CHECK takes a deferral clause after it
	// and keeps it, as Oracle's does: `CONSTRAINT c CHECK (n > 0) DEFERRABLE
	// INITIALLY DEFERRED` creates a CHECK whose rows are checked at commit.
	// Without it, a clause that defers a CHECK is refused, as PostgreSQL
	// refuses one.
	Checks bool `json:"checks,omitempty"`
}

// KeyGrammar states how the engine reads a key or an index declared in a
// table body.
type KeyGrammar struct {
	// IndexKeywords are the words that open an index inside CREATE TABLE,
	// each one of [IndexKeywordValues]. A table element that opens with
	// another of those words is a column named after it.
	IndexKeywords []string `json:"index_keywords,omitempty"`
	// IndexKeywordsNeedColumns reports that a word of IndexKeywords opens an
	// index only where a column list follows it, at once or after a name:
	// CockroachDB reads `INDEX (b)` as an index and `index text` as a
	// column.
	IndexKeywordsNeedColumns bool `json:"index_keywords_need_columns,omitempty"`
	// Options reports that a key's parts may be followed by the MySQL
	// family's index options: USING BTREE | HASH, COMMENT, a visibility
	// clause and an engine attribute. A PRIMARY KEY may then take USING
	// before its parts too, and ALTER TABLE ... ALTER INDEX changes a
	// visibility.
	Options bool `json:"options,omitempty"`
	// Visibility states which visibility clauses among the options are
	// refused.
	Visibility KeyVisibility `json:"visibility,omitzero"`
	// BareUniqueName reports that a table's UNIQUE may name its index with
	// no KEY or INDEX before the name, as `UNIQUE uq (a)`.
	BareUniqueName bool `json:"bare_unique_name,omitempty"`
	// ForeignKeyIndexName reports that FOREIGN KEY may be followed by a name
	// before its column list, as `FOREIGN KEY ix (a)`.
	ForeignKeyIndexName bool `json:"foreign_key_index_name,omitempty"`
	// ForeignKeyIndexNameNamesKey reports that the name ForeignKeyIndexName
	// reads is the key's own where no CONSTRAINT symbol names the key, so the
	// key and the index it builds both take it. Without it the name is the
	// index's alone, and the key is named as any unnamed key.
	ForeignKeyIndexNameNamesKey bool `json:"foreign_key_index_name_names_key,omitempty"`
	// FunctionalParts reports that a key part may be an expression in
	// parentheses, as `KEY k ((a + 1))`.
	FunctionalParts bool `json:"functional_parts,omitempty"`
	// RefusesNullsDistinct reports that UNIQUE NULLS [NOT] DISTINCT is
	// refused once the clause is read, for an engine that has no such
	// clause. Without it the clause is read, and a render decides it by the
	// target's capabilities.
	RefusesNullsDistinct bool `json:"refuses_nulls_distinct,omitempty"`
}

// IndexGrammar states how the engine reads CREATE INDEX, ALTER INDEX and
// DROP INDEX.
type IndexGrammar struct {
	// TrailingVisibility reports that an index may end with VISIBLE, NOT
	// VISIBLE, INVISIBLE or VISIBILITY and a share, as CockroachDB writes it:
	// in a table body after the key's parts, and in CREATE INDEX after
	// INCLUDE and WHERE.
	TrailingVisibility bool `json:"trailing_visibility,omitempty"`
	// Alter is the ALTER INDEX the engine's grammar has, as the parser reads
	// it: [AlterIndexRename] or [AlterIndexVisibility]. Empty means the
	// parser reads none.
	Alter string `json:"alter,omitempty"`
	// DropNamesTable reports that a qualified name in a DROP INDEX without ON
	// is table.index rather than schema.index, as SQL Server's backward
	// compatible spelling has it. The parser refuses such a name.
	DropNamesTable bool `json:"drop_names_table,omitempty"`
	// Storing reports that CREATE INDEX spells its INCLUDE columns STORING too,
	// as CockroachDB does.
	Storing bool `json:"storing,omitempty"`
	// Nonclustered reports that NONCLUSTERED may stand before INDEX, as T-SQL
	// writes the kind of index a plain CREATE INDEX makes.
	Nonclustered bool `json:"nonclustered,omitempty"`
	// Clustered reports that CLUSTERED may stand before INDEX, as T-SQL makes
	// the index that orders a table's or a view's rows. The parser reads it as
	// the index type CLUSTERED. Without it the word is refused there.
	Clustered bool `json:"clustered,omitempty"`
	// NameSchema reports that the name in CREATE INDEX may carry a schema,
	// which is the schema of the index and of its table: a table named
	// without a schema is read in it, as SQLite reads `CREATE INDEX main.i ON
	// t`, and a table that names a schema too is refused. Without it a schema
	// on an index's name is refused.
	NameSchema bool `json:"name_schema,omitempty"`
	// KeyClauses reports that a key may name a collation of its own and an
	// operator class, each with a schema, as PostgreSQL writes them:
	// `a COLLATE "C" extensions.gin_trgm_ops`.
	KeyClauses bool `json:"key_clauses,omitempty"`
	// KeyCalls reports that a function call can be an index key without
	// surrounding parentheses, independently of PostgreSQL's key clauses.
	KeyCalls bool `json:"key_calls,omitempty"`
	// KeySharding reports that a key may say HASH where a direction stands, and
	// that a key saying neither is not the same key as one saying ASC, as
	// YugabyteDB builds the first key as a hash unless told otherwise.
	KeySharding bool `json:"key_sharding,omitempty"`
	// BareExpressions reports that a key may be any expression without
	// parentheses around it, and that a direction is all that may stand
	// after one, as Oracle reads `a + b DESC`.
	BareExpressions bool `json:"bare_expressions,omitempty"`
}

const (
	// AlterIndexRename is PostgreSQL's ALTER INDEX [IF EXISTS] name RENAME
	// TO new_name, and ALTER INDEX name ATTACH PARTITION partition_index.
	AlterIndexRename = "rename"
	// AlterIndexVisibility is CockroachDB's ALTER INDEX table@index VISIBLE |
	// NOT VISIBLE | INVISIBLE.
	AlterIndexVisibility = "visibility"
)

// AlterIndexGrammars returns the values an [IndexGrammar.Alter] may be.
func AlterIndexGrammars() []string {
	return []string{AlterIndexRename, AlterIndexVisibility}
}

// AlterTableGrammar states how the engine reads the clauses of an ALTER
// TABLE.
type AlterTableGrammar struct {
	// AddIndex reports that ADD KEY, ADD INDEX, ADD SPATIAL and ADD FULLTEXT
	// add an index.
	AddIndex bool `json:"add_index,omitempty"`
	// RenameIndex reports that RENAME INDEX and RENAME KEY rename an index.
	RenameIndex bool `json:"rename_index,omitempty"`
	// Modify is the MODIFY clause the engine has: [ModifyDefinition], or
	// [ModifyOther] for one of another meaning, which the parser does not
	// read. Empty means the engine has none.
	Modify string `json:"modify,omitempty"`
	// AlterColumnDefinition reports that ALTER COLUMN, with COLUMN required,
	// states the column's whole new definition, as SQL Server writes it,
	// rather than one action.
	AlterColumnDefinition bool `json:"alter_column_definition,omitempty"`
	// ChecksCapabilities reports that a clause only some releases take is
	// refused where the target lacks it, by the capability key the renderer
	// asks before it writes the clause: DROP CHECK by DropCheckClause, IF
	// EXISTS on an index by DropIndexIfExists, on a constraint by
	// DropConstraintIfExists, and on a column, which no key names, by
	// ColumnGuards. Without it every one of them is read.
	ChecksCapabilities bool `json:"checks_capabilities,omitempty"`
	// ColumnGuards reports that DROP COLUMN takes IF EXISTS and ADD COLUMN
	// takes IF NOT EXISTS. The parser asks it only where ChecksCapabilities is set.
	ColumnGuards bool `json:"column_guards,omitempty"`
	// KeyUsingIndex reports that ADD [CONSTRAINT name] UNIQUE | PRIMARY KEY
	// USING INDEX index makes an existing unique index the key, its columns
	// the index's, as PostgreSQL writes it. Without it the clause is refused.
	KeyUsingIndex bool `json:"key_using_index,omitempty"`
	// AddNotNull reports that ADD [CONSTRAINT name] NOT NULL column makes a column
	// NOT NULL, under that name, as PostgreSQL 18 writes it. Without it the clause
	// is refused.
	AddNotNull bool `json:"add_not_null,omitempty"`
	// AddList reports that ADD followed by a parenthesized list adds every
	// column and table constraint the list holds, as Oracle writes it:
	// ADD (c NUMBER, CONSTRAINT ck CHECK (c > 0)). The list holds one element
	// or more, separated by commas, with no comma after the last, and ADD
	// COLUMN takes no list. Without it a parenthesis after ADD is refused.
	AddList bool `json:"add_list,omitempty"`
	// AddSequence reports that ALTER TABLE writes its ADD clauses one after
	// another with no comma between them, as Oracle does: ADD (c NUMBER) ADD
	// CONSTRAINT ck CHECK (c > 0). A comma between two clauses is refused,
	// and so is a clause of another kind beside another clause. Without it
	// the clauses of one ALTER TABLE are separated by commas.
	AddSequence bool `json:"add_sequence,omitempty"`
}

const (
	// ModifyDefinition is the MySQL family's MODIFY [COLUMN], which states a
	// column's whole new definition.
	ModifyDefinition = "definition"
	// ModifyOther is a MODIFY that means something else, such as Oracle's,
	// which changes only the attributes it states.
	ModifyOther = "other"
)

// ModifyGrammars returns the values an [AlterTableGrammar.Modify] may be.
func ModifyGrammars() []string {
	return []string{ModifyDefinition, ModifyOther}
}

// StatementGrammar states which statements of the shared grammar the engine
// writes as it does.
type StatementGrammar struct {
	// TriggerDefaultsBefore permits a trigger event without explicit timing.
	TriggerDefaultsBefore bool `json:"trigger_defaults_before,omitempty"`
	// UseSelectsDatabase reports that USE selects the database an unqualified
	// table name later in the document is in.
	UseSelectsDatabase bool `json:"use_selects_database,omitempty"`
	// DatabaseEngine reports that CREATE DATABASE takes `ENGINE = engine`,
	// with the engine's arguments and settings, and `COMMENT 'text'` after it,
	// as ClickHouse's does.
	DatabaseEngine bool `json:"database_engine,omitempty"`
	// TableStructureCopy reports that CREATE TABLE a AS b, with b a table and
	// not a query, creates a with the columns of b, as ClickHouse's does.
	TableStructureCopy bool `json:"table_structure_copy,omitempty"`
	// DatabaseNames reports that a name may carry the database of its object
	// in front of its schema, database.schema.name, and leave the schema
	// empty for the default one, database..name, as T-SQL writes it. A schema
	// holds the objects of one database, so a database part is read and
	// checked rather than taken for part of the schema's name.
	DatabaseNames bool `json:"database_names,omitempty"`
	// UseSwitchesDatabase reports that USE selects another database of the
	// server, which the schema of one database does not hold, as SQL
	// Server's does. A USE after the document declared an object, naming a
	// database other than the one an earlier USE selected, is refused: the
	// objects after it are in another database.
	UseSwitchesDatabase bool `json:"use_switches_database,omitempty"`
	// SearchPath reports that SET search_path selects the schema an
	// unqualified name later in the document is created in and found in, as
	// PostgreSQL's does. The parser follows a path whose first schema is the
	// only one it names, and refuses a name of one part after a path it
	// cannot follow.
	SearchPath bool `json:"search_path,omitempty"`
	// Extensions reports that CREATE EXTENSION creates an object of the
	// engine's own, which the extension owner reads, so a read that selected
	// no such owner says it did not. Without it the statement is refused as
	// one the engine's server refuses.
	Extensions bool `json:"extensions,omitempty"`
	// UserTypes reports that CREATE DOMAIN and CREATE TYPE ... AS (...)
	// create objects of the engine's own, which a type owner reads, so a
	// read that selected no such owner says it did not. Without it the
	// statements are refused as ones the engine's server refuses.
	UserTypes bool `json:"user_types,omitempty"`
	// GrantTargetLists reports that GRANT may name several objects, and
	// grants each privilege on each of them.
	GrantTargetLists bool `json:"grant_target_lists,omitempty"`
	// RoleIfNotExists reports that CREATE ROLE takes IF NOT EXISTS.
	RoleIfNotExists bool `json:"role_if_not_exists,omitempty"`
	// ViewAttributes are the words a CREATE VIEW may carry in a WITH clause
	// before AS, upper case, as SQL Server writes SCHEMABINDING and
	// VIEW_METADATA. The parser reads them into the view's attributes, upper
	// case and in the order written, and refuses a word the list does not
	// hold. Empty means the engine has no such clause, and WITH before AS is
	// read as the PostgreSQL family's option list or refused.
	ViewAttributes []string `json:"view_attributes,omitempty"`
	// ViewIfNotExists reports that CREATE VIEW takes IF NOT EXISTS, which
	// skips the statement where an object holds the name. Without it the
	// guard is refused by name, as the server refuses it. OR REPLACE with IF
	// NOT EXISTS is refused either way.
	ViewIfNotExists bool `json:"view_if_not_exists,omitempty"`
	// PersistentGlobalTemporaryTables reports that CREATE GLOBAL TEMPORARY
	// TABLE creates a table whose definition is a schema object and whose
	// rows alone belong to a session, as Oracle's does. Ptah does not model
	// such a table, so the statement is refused by name. Without it GLOBAL
	// TEMPORARY makes the whole table temporary, as PostgreSQL reads it, and
	// the statement is refused as any temporary table is.
	PersistentGlobalTemporaryTables bool `json:"persistent_global_temporary_tables,omitempty"`
	// TriggerIfNotExists reports that CREATE TRIGGER takes IF NOT EXISTS,
	// which skips the statement where a trigger holds the name. Without it the
	// guard is refused by name, as the server refuses it.
	TriggerIfNotExists bool `json:"trigger_if_not_exists,omitempty"`
	// EngineArguments reports that the ENGINE of a CREATE TABLE may take an
	// argument list after its name, as ClickHouse's ReplacingMergeTree(ver)
	// does. The engine is then read with its arguments, and an empty list as
	// the name alone. Without it the engine is one name.
	EngineArguments bool `json:"engine_arguments,omitempty"`
	// DatabaseWildcards reports that GRANT and REVOKE name every table of a
	// database as `db.*`, as MySQL does, which grants on the database: the
	// target is read as the object kind SCHEMA named db.
	DatabaseWildcards bool `json:"database_wildcards,omitempty"`
	// RoutineGrantsByName reports that GRANT and REVOKE name a function or a
	// procedure after FUNCTION or PROCEDURE by its name alone, as MySQL does:
	// the server holds one routine of each kind under a name, and an argument
	// list or the word ROUTINE there is a syntax error. Without it a routine
	// target needs its argument types, as PostgreSQL resolves an overload by
	// them.
	RoutineGrantsByName bool `json:"routine_grants_by_name,omitempty"`
	// GrantOptionPrivilege reports that REVOKE names GRANT OPTION as a
	// privilege of its own, as MySQL does: REVOKE GRANT OPTION ON t FROM r
	// takes the right to pass on every privilege r holds on t, and keeps the
	// privileges. The parser reads it as REVOKE GRANT OPTION FOR ALL. Without
	// it GRANT OPTION after REVOKE opens the GRANT OPTION FOR prefix alone.
	GrantOptionPrivilege bool `json:"grant_option_privilege,omitempty"`
	// SequenceNoCache reports that CREATE SEQUENCE takes NOCACHE, a sequence
	// that keeps no values in memory, as Oracle writes it. The parser reads it
	// as a cache of 0, which is what such an engine's catalog reports for it.
	// Without it NOCACHE is refused.
	SequenceNoCache bool `json:"sequence_no_cache,omitempty"`
	// QualifiedSequenceNames means the renderer can read a qualified name
	// in a sequence node's Name field. A model name is always one part.
	QualifiedSequenceNames bool `json:"qualified_sequence_names,omitempty"`
	// SequenceNoCacheWords permits NO CACHE as separate words.
	SequenceNoCacheWords bool `json:"sequence_no_cache_words,omitempty"`
	// SequenceJoinedNegatives reads NOMINVALUE, NOMAXVALUE and NOCYCLE
	// as single words in place of NO followed by a separate option.
	SequenceJoinedNegatives bool `json:"sequence_joined_negatives,omitempty"`
	// SequenceNoOrder permits the explicit default NOORDER.
	SequenceNoOrder bool `json:"sequence_no_order,omitempty"`
	// SelectIntoVariables reports that SELECT ... INTO writes to variables
	// and files alone and creates no table, as on MySQL and Oracle. Without
	// it the statement creates the table it names.
	SelectIntoVariables bool `json:"select_into_variables,omitempty"`
	// TableQueryWithoutAs reports that CREATE TABLE takes a query without AS
	// before it, in parentheses or after IGNORE or REPLACE, as MySQL does.
	TableQueryWithoutAs bool `json:"table_query_without_as,omitempty"`
}

// StatementForms states the statements the parser reads as the engine writes them,
// beside the DDL it reads on every engine. The zero value states none, and each is then
// refused.
type StatementForms struct {
	// AliasAndTableTypes admits CREATE TYPE FROM and AS TABLE.
	AliasAndTableTypes bool `json:"alias_and_table_types,omitempty"`
	// Dictionaries allows CREATE DICTIONARY with a keyed lookup source.
	Dictionaries bool `json:"dictionaries,omitempty"`
	// Drops states how DROP reads each kind of object it takes beyond a table
	// and an index, which every engine's grammar has. A [DropKindTable] entry
	// states whether DROP TABLE takes a list and the clauses it adds. A kind
	// other than TABLE that is not listed is refused.
	Drops []Drop `json:"drops,omitempty"`
	// Operations are the statements the engine runs that change no schema
	// object and that the parser reads to their end, each written as the
	// engine's manual writes it, one form per opening keyword, such as
	// `SAVEPOINT <name>`. A word in capitals is that keyword, `<name>` a
	// possibly qualified name, `<names>` a comma-separated list of them, `[a|b]`
	// at most one of its alternatives, `{a|b}` exactly one, and `(a b),...` a
	// comma-separated list of what the parentheses hold. Each alternative opens
	// with a keyword of its own, so a form is read one token at a time. A
	// statement no form opens with is refused.
	Operations []string `json:"operations,omitempty"`
	// UnreadStatements are the opening keywords of further statements that
	// write rows and change no schema object, beside the ones every engine has,
	// such as MySQL's REPLACE. The parser steps over each to its semicolon, as
	// it does an INSERT, so a statement here says nothing about its own syntax.
	UnreadStatements []string `json:"unread_statements,omitempty"`
	// RenameTable reports that RENAME TABLE a TO b, with further pairs after a
	// comma, renames a table, as ALTER TABLE a RENAME TO b does.
	RenameTable bool `json:"rename_table,omitempty"`
	// PluralTables reports that DROP TABLES and RENAME TABLES are other
	// spellings of DROP TABLE and RENAME TABLE, whatever they name.
	PluralTables bool `json:"plural_tables,omitempty"`
	// Carriers are the statements that run a further statement they hold in
	// their own text, each one of [Carriers]. What a carrier holds runs with
	// the migration, so lint, the safety rating and the gate read it as they
	// read a statement of the file. A DO block is not listed: it is one
	// wherever [RoutineGrammar.DefaultDoBlockLanguage] is set.
	Carriers []string `json:"carriers,omitempty"`
	// OwnerTo states the kinds of object whose owner `ALTER <kind> <name>
	// OWNER TO <role>` changes, each one of [OwnerKinds]. A kind that is not
	// listed is refused. The parser reads the statement to its end, and
	// contributes a node for a kind of ManagedOwners alone.
	OwnerTo []string `json:"owner_to,omitempty"`
	// MultiWordPrivileges are the privilege names of more than one word that
	// GRANT and REVOKE take, as the engine's catalog reports them: upper-case
	// words one space apart, such as MySQL's SHOW VIEW. A privilege is read
	// as the longest of them its words spell, and one no entry spells is read
	// as its first word alone. Every name of more than one word in
	// [Dialect.AllPrivileges] is one of them.
	MultiWordPrivileges []string `json:"multi_word_privileges,omitempty"`
	// PrivilegeKeywords are the words GRANT reads as a privilege where a
	// privilege or a role may stand, in upper case, as MySQL reads SELECT in
	// `GRANT SELECT TO r`. A GRANT of a role refuses one written unquoted as
	// the name of a role it grants; quoted, it is a role's name. ALL is
	// refused there on every target and need not be listed.
	PrivilegeKeywords []string `json:"privilege_keywords,omitempty"`
	// AccountGrantees reports that GRANT and REVOKE may name a grantee as an
	// account, user@host, as MySQL writes 'u'@'%': each part a name or a
	// string, with nothing between the @ and the host. An account on host %
	// is the principal its user names, as a grantee written without a host
	// is, and an account on another host is refused, since a declaration
	// names a principal by its name alone.
	AccountGrantees bool `json:"account_grantees,omitempty"`
	// GrantClasses are the object kinds GRANT and REVOKE may name as a class
	// before `::`, in upper case, as T-SQL names SCHEMA in `ON SCHEMA::app`.
	// Another kind is not followed by `::`.
	GrantClasses []string `json:"grant_classes,omitempty"`
	// Deny reports that DENY withholds privileges from a grantee, as T-SQL's
	// does, whatever grant, schema permission or role membership gives them
	// otherwise. The statement names its privileges and its target as GRANT
	// does and its grantees after TO, and a SQL schema file declares a denied
	// privilege with it. Without it DENY is refused.
	Deny bool `json:"deny,omitempty"`
	// AlterRoleMember selects ALTER ROLE ... ADD MEMBER instead of GRANT role TO member.
	AlterRoleMember bool `json:"alter_role_member,omitempty"`
	// DatabaseUsers accepts CREATE USER for an existing login or WITHOUT LOGIN.
	DatabaseUsers bool `json:"database_users,omitempty"`
	// ManagedOwners states the kinds of OwnerTo whose owner a desired schema
	// declares and Ptah reconciles: the engine changes the owner with that
	// statement, a read reports it, and an object the engine creates belongs
	// to the role that runs the CREATE. A schema file's statement of such a
	// kind declares the owner of the object it names. A kind of OwnerTo that
	// is not listed here is read and plans nothing, and a declaration of an
	// owner for it in any source is refused.
	ManagedOwners []string `json:"managed_owners,omitempty"`
}

// The statements [StatementForms.Carriers] may list.
const (
	// CarrierExplainAnalyze is EXPLAIN with ANALYZE among its options, which
	// runs the statement it explains.
	CarrierExplainAnalyze = "explain-analyze"
	// CarrierAnalyze is ANALYZE in front of a query or a data change, which
	// runs it, as MariaDB's does.
	CarrierAnalyze = "analyze"
	// CarrierPrepareAs is PREPARE name AS statement.
	CarrierPrepareAs = "prepare-as"
	// CarrierPrepareFrom is PREPARE name FROM text. Neither PREPARE runs the
	// statement, and the EXECUTE that does shows only its name, so the
	// statement counts where the text writes it.
	CarrierPrepareFrom = "prepare-from"
	// CarrierExecuteImmediate is EXECUTE IMMEDIATE text.
	CarrierExecuteImmediate = "execute-immediate"
	// CarrierSetStatement is SET STATEMENT variable = value FOR statement.
	CarrierSetStatement = "set-statement"
	// CarrierParallelWith is PARALLEL WITH between statements that run side by
	// side.
	CarrierParallelWith = "parallel-with"
	// CarrierCompound is a SQL/PSM compound statement outside a routine: BEGIN
	// NOT ATOMIC, IF, CASE, LOOP, WHILE, REPEAT and FOR.
	CarrierCompound = "compound"
	// CarrierPLSQLBlock is an anonymous PL/SQL block, which BEGIN, DECLARE or a
	// label opens.
	CarrierPLSQLBlock = "plsql-block"
)

// Carriers returns the statements [StatementForms.Carriers] may list, in a new
// slice.
func Carriers() []string {
	return []string{
		CarrierExplainAnalyze, CarrierAnalyze, CarrierPrepareAs, CarrierPrepareFrom, CarrierExecuteImmediate,
		CarrierSetStatement, CarrierParallelWith, CarrierCompound, CarrierPLSQLBlock,
	}
}

// Drop states how DROP reads one kind of object.
type Drop struct {
	// Kind is the kind of object: one of [DropKinds].
	Kind string `json:"kind"`
	// IfExists reports that the kind takes IF EXISTS.
	IfExists bool `json:"if_exists,omitempty"`
	// List reports that one statement may name several objects.
	List bool `json:"list,omitempty"`
	// Behavior reports that the kind takes CASCADE or RESTRICT after its names.
	Behavior bool `json:"behavior,omitempty"`
	// OnTable reports that the name is the one of a trigger on a table, so
	// `ON table` follows it, and that the statement names one trigger.
	OnTable bool `json:"on_table,omitempty"`
	// Arguments reports that a routine's name may take its argument list.
	Arguments bool `json:"arguments,omitempty"`
	// Sync reports that the statement may end in SYNC.
	Sync bool `json:"sync,omitempty"`
}

// The kinds of object a [Drop] states.
const (
	// DropKindTable is DROP TABLE, which the parser reads on every engine. An
	// entry for it states whether a list of tables is accepted and whether
	// the statement takes [Drop.Sync].
	DropKindTable = "TABLE"
	// DropKindView is DROP VIEW.
	DropKindView = "VIEW"
	// DropKindMaterializedView is DROP MATERIALIZED VIEW.
	DropKindMaterializedView = "MATERIALIZED VIEW"
	// DropKindTrigger is DROP TRIGGER.
	DropKindTrigger = "TRIGGER"
	// DropKindFunction is DROP FUNCTION.
	DropKindFunction = "FUNCTION"
	// DropKindProcedure is DROP PROCEDURE.
	DropKindProcedure = "PROCEDURE"
	// DropKindProc is T-SQL's short spelling of DROP PROCEDURE.
	DropKindProc = "PROC"
	// DropKindSequence is DROP SEQUENCE.
	DropKindSequence = "SEQUENCE"
	// DropKindType is DROP TYPE.
	DropKindType = "TYPE"
)

// DropKinds returns the values a [Drop.Kind] may be.
func DropKinds() []string {
	return []string{
		DropKindTable, DropKindView, DropKindMaterializedView, DropKindTrigger,
		DropKindFunction, DropKindProcedure, DropKindProc, DropKindSequence, DropKindType,
	}
}

// The kinds of object an [StatementForms.OwnerTo] entry may name.
const (
	// OwnerKindTable is ALTER TABLE ... OWNER TO.
	OwnerKindTable = "TABLE"
	// OwnerKindSchema is ALTER SCHEMA ... OWNER TO.
	OwnerKindSchema = "SCHEMA"
	// OwnerKindType is ALTER TYPE ... OWNER TO.
	OwnerKindType = "TYPE"
	// OwnerKindDomain is ALTER DOMAIN ... OWNER TO.
	OwnerKindDomain = "DOMAIN"
	// OwnerKindFunction is ALTER FUNCTION ... OWNER TO, which may carry an
	// argument list.
	OwnerKindFunction = "FUNCTION"
	// OwnerKindProcedure is ALTER PROCEDURE ... OWNER TO, which may carry an
	// argument list.
	OwnerKindProcedure = "PROCEDURE"
	// OwnerKindSequence is ALTER SEQUENCE ... OWNER TO.
	OwnerKindSequence = "SEQUENCE"
	// OwnerKindView is ALTER VIEW ... OWNER TO.
	OwnerKindView = "VIEW"
	// OwnerKindMaterializedView is ALTER MATERIALIZED VIEW ... OWNER TO.
	OwnerKindMaterializedView = "MATERIALIZED VIEW"
	// OwnerKindPublication is ALTER PUBLICATION ... OWNER TO, of a logical
	// replication publication, which has no schema.
	OwnerKindPublication = "PUBLICATION"
	// OwnerKindAggregate is ALTER AGGREGATE ... OWNER TO, which carries the
	// argument list of the aggregate.
	OwnerKindAggregate = "AGGREGATE"
)

// OwnerKinds returns the values an entry of [StatementForms.OwnerTo] may be.
func OwnerKinds() []string {
	return []string{
		OwnerKindTable, OwnerKindSchema, OwnerKindType, OwnerKindDomain, OwnerKindFunction,
		OwnerKindProcedure, OwnerKindSequence, OwnerKindView, OwnerKindMaterializedView, OwnerKindPublication,
		OwnerKindAggregate,
	}
}

// RoutineGrammar states how the engine reads a routine, a trigger and an
// anonymous code block.
type RoutineGrammar struct {
	// Lambda denotes a server-scoped SQL function defined by an untyped
	// lambda. Its signature lives in the body and needs no return clause.
	Lambda bool `json:"lambda,omitempty"`
	// Body is how CREATE FUNCTION and CREATE PROCEDURE write a routine:
	// [RoutineQuotedBody], [RoutineCompoundStatement], [RoutineTransactSQL] or
	// [RoutinePLSQL].
	// Empty reads a routine best effort, as a statement whose end the parser
	// finds.
	Body string `json:"body,omitempty"`
	// TriggerConditions reports that a trigger takes a WHEN condition in
	// parentheses and a REFERENCING clause naming its transition tables.
	TriggerConditions bool `json:"trigger_conditions,omitempty"`
	// StatementTriggerByDefault reports that a trigger without a FOR clause
	// runs once per statement.
	StatementTriggerByDefault bool `json:"statement_trigger_by_default,omitempty"`
	// TriggerStatementBody reports that a trigger's body may be one statement
	// rather than a BEGIN ... END block.
	TriggerStatementBody bool `json:"trigger_statement_body,omitempty"`
	// TriggerNameSchema reports that a trigger's name may carry a schema,
	// which is the schema of the trigger and of its table: a table named
	// without a schema is read in it, and a table in another schema is
	// refused, as MySQL refuses one with Error 1435. Without it a trigger is
	// in its table's schema and a schema on its name is refused, as
	// PostgreSQL refuses one with a syntax error.
	TriggerNameSchema bool `json:"trigger_name_schema,omitempty"`
	// Trigger is how CREATE TRIGGER is written: [TriggerTransactSQL], or empty
	// for the order the other engines share, `CREATE TRIGGER name {BEFORE |
	// AFTER | INSTEAD OF} events ON table`. TriggerConditions,
	// StatementTriggerByDefault, TriggerStatementBody and TriggerNameSchema refine that order, so a
	// registry refuses each of them beside [TriggerTransactSQL].
	Trigger string `json:"trigger,omitempty"`
	// DefaultDoBlockLanguage is the language of a DO block that writes no
	// LANGUAGE clause, in lower case, such as plpgsql. The parser gives such a
	// block this language. Empty leaves its language unknown. Only the
	// [RoutineQuotedBody] grammar reads a DO block, so a registry refuses the
	// field with any other.
	DefaultDoBlockLanguage string `json:"default_do_block_language,omitempty"`
	// ExternalLanguages are the languages other than SQL that a routine of
	// the [RoutineCompoundStatement] grammar may name in its LANGUAGE clause,
	// each one lower-case word, such as javascript. The body of such a
	// routine is its source, a string after AS, which the server keeps as
	// written whatever quoting carried it: a string literal and MySQL's
	// dollar quotes store one source. Empty means the dialect runs routines
	// in SQL alone. A routine in a language the list leaves out is not
	// rendered, and a read refuses one by name. A server may store none of
	// them below some version; the capability external_routine_languages
	// says which.
	ExternalLanguages []string `json:"external_languages,omitempty"`
	// BindsBody reports that the server binds the relations a routine body
	// names when it creates the routine, in any language, and keeps them
	// rather than their names, as it binds a view's query. After a SET
	// search_path the reader then writes the path's schema in front of each
	// relation the body names with one part, as it does in a view's query.
	// Without it a LANGUAGE sql body is checked along the session's path and
	// read along the caller's, and the reader refuses such a name there.
	BindsBody bool `json:"binds_body,omitempty"`
}

const (
	// RoutineQuotedBody is PostgreSQL's grammar: the body is a string
	// constant, usually dollar-quoted, in the language a LANGUAGE clause
	// names, read with the string rules of the head of the dialect's family.
	// A DO block is read as an anonymous routine of the same grammar.
	RoutineQuotedBody = "quoted-body"
	// RoutineCompoundStatement is the MySQL family's grammar: the body is one
	// statement, often a BEGIN ... END block, after a DEFINER and the
	// routine's characteristics.
	RoutineCompoundStatement = "compound-statement"
	// RoutineTransactSQL is SQL Server's grammar: CREATE [OR ALTER] FUNCTION
	// and PROC[EDURE], with the body after AS.
	RoutineTransactSQL = "transact-sql"
	// RoutinePLSQL is Oracle's grammar: CREATE [OR REPLACE] FUNCTION and
	// PROCEDURE with a PL/SQL header, the body after IS or AS, and the
	// semicolon after the body's END ending the statement.
	RoutinePLSQL = "plsql"
)

// RoutineGrammars returns the values a [RoutineGrammar.Body] may be.
func RoutineGrammars() []string {
	return []string{RoutineQuotedBody, RoutineCompoundStatement, RoutineTransactSQL, RoutinePLSQL}
}

// TriggerTransactSQL is SQL Server's CREATE TRIGGER: `CREATE [OR ALTER]
// TRIGGER [schema.]name ON table [WITH options] {FOR | AFTER | INSTEAD OF}
// events AS body`. The table comes before the timing, FOR is AFTER, the
// events are separated by commas, a trigger fires once per statement, and the
// body runs to the end of its batch.
const TriggerTransactSQL = "transact-sql"

// TriggerGrammars returns the values a [RoutineGrammar.Trigger] may be.
func TriggerGrammars() []string {
	return []string{TriggerTransactSQL}
}

// KeyVisibility states which visibility clauses among a key's options the
// engine refuses.
type KeyVisibility struct {
	// Refused are the clauses refused, each one of
	// [KeyVisibilityClauses].
	Refused []string `json:"refused,omitempty"`
	// Refusal says why. It is set exactly when Refused is.
	Refusal string `json:"refusal,omitempty"`
}

// IndexKeywordValues returns the words a [KeyGrammar.IndexKeywords] entry may
// be.
func IndexKeywordValues() []string {
	return []string{"KEY", "INDEX", "FULLTEXT", "SPATIAL"}
}

// KeyVisibilityClauses returns the clauses a [KeyVisibility.Refused] entry
// may be.
func KeyVisibilityClauses() []string {
	return []string{"VISIBLE", "INVISIBLE", "IGNORED", "NOT IGNORED"}
}

// validateGrammar checks the enumerated values of the grammar fields, and
// refuses a combination no parser could read: a refusal that leaves another
// field of its group unreachable, or a field that refines a clause the
// engine does not take.
func (d Dialect) validateGrammar() error {
	for _, check := range []func(Grammar) error{
		validateColumnGrammar, validateConstraintGrammar, validateKeyGrammar, validateGrammarNames, validateRoutineGrammar,
		validateStatementForms, validateMultiWordPrivileges,
	} {
		if err := check(d.Grammar); err != nil {
			return fmt.Errorf("%w: dialect %q: grammar: %w", ErrInvalidDescriptor, d.Name, err)
		}
	}
	return nil
}

// validateColumnGrammar checks the niladic function names, the computed
// kinds, the relative time literals, the unread clauses, the column
// constraint kinds and the bare word rules.
func validateColumnGrammar(grammar Grammar) error {
	if err := validateFunctionNames("niladic function", grammar.Columns.NiladicFunctions); err != nil {
		return err
	}
	if err := validateFunctionNames("relative time literal", grammar.Columns.RelativeTimeLiterals); err != nil {
		return err
	}
	if err := validateFunctionNames("empty call function", grammar.Columns.EmptyCallFunctions); err != nil {
		return err
	}
	if err := validateFunctionNames("sequence pseudocolumn", grammar.Columns.SequencePseudocolumns); err != nil {
		return err
	}
	if err := validateClause("next value clause", grammar.Columns.NextValueClause); err != nil {
		return err
	}
	if err := validateFunctionNames("unread column clause", grammar.Columns.UnreadClauses); err != nil {
		return err
	}
	computed := make([]string, len(grammar.Columns.ComputedKinds))
	for i, kind := range grammar.Columns.ComputedKinds {
		computed[i] = kind.Keyword
	}
	if err := validateFunctionNames("computed kind", computed); err != nil {
		return err
	}
	constraint := grammar.Columns.Constraint
	columnKinds := []string{ConstraintKindCheck, ConstraintKindReferences}
	switch {
	case constraint.Define != "" && !slices.Contains(columnKinds, constraint.Define):
		return fmt.Errorf("column constraint kind %q is not one of %q", constraint.Define, columnKinds)
	case constraint.Modify != "" && !slices.Contains(columnKinds, constraint.Modify):
		return fmt.Errorf("column constraint kind %q in MODIFY is not one of %q", constraint.Modify, columnKinds)
	case constraint.Modify != "" && constraint.Define == "":
		return errors.New("a MODIFY column constraint kind needs a column constraint kind")
	case (grammar.Columns.EmptyCallRefusal == "") != (len(grammar.Columns.EmptyCallFunctions) == 0):
		return errors.New("empty call functions and an empty call refusal are set together")
	case grammar.Columns.DefaultPredicates.readsSome() && grammar.Columns.DefaultPredicates.Refusal == "":
		return errors.New("default predicates that name the forms read need a refusal of the others")
	default:
		return validateLoneNameRules(grammar.Columns)
	}
}

// validateLoneNameRules checks that the rules for a default that is a bare word
// or a quoted name alone do not contradict each other.
func validateLoneNameRules(columns ColumnGrammar) error {
	switch {
	case columns.BareWordExpressions && columns.BareWordRefusal != "":
		return errors.New("a bare word cannot be both an expression and refused")
	case columns.QuotedNameStrings && (columns.BareWordExpressions || columns.BareWordRefusal != ""):
		return errors.New("a quoted name is a string only where a bare word is one")
	default:
		return nil
	}
}

// validateConstraintGrammar checks the MATCH and deferral fields.
func validateConstraintGrammar(grammar Grammar) error {
	match := grammar.Constraints.Match
	deferral := grammar.Constraints.Deferral
	switch {
	case (match.Partial || match.Refusal != "") && !match.Clause:
		return errors.New("a MATCH type or refusal needs the MATCH clause")
	case match.Partial && match.Refusal != "":
		return errors.New("MATCH PARTIAL cannot be both built and refused")
	case deferral.Refusal != "" && (deferral.KeyRefusal != "" || deferral.LoneInitiallyRefusal != ""):
		return errors.New("a deferral refusal leaves no deferral clause to refuse after a key or before DEFERRABLE")
	case deferral.Checks && (deferral.Refusal != "" || deferral.KeyRefusal != ""):
		return errors.New("a deferral clause after a CHECK cannot be both kept and refused")
	default:
		return nil
	}
}

// validateKeyGrammar checks the index keywords and the refused visibility
// clauses.
func validateKeyGrammar(grammar Grammar) error {
	keys := grammar.Keys
	if err := validateWords("index keyword", keys.IndexKeywords, IndexKeywordValues()); err != nil {
		return err
	}
	if keys.IndexKeywordsNeedColumns && len(keys.IndexKeywords) == 0 {
		return errors.New("index keywords that need columns name no index keyword")
	}
	if err := validateWords("visibility clause", keys.Visibility.Refused, KeyVisibilityClauses()); err != nil {
		return err
	}
	if (len(keys.Visibility.Refused) == 0) != (keys.Visibility.Refusal == "") {
		return errors.New("a refused visibility clause and its refusal are set together")
	}
	if keys.ForeignKeyIndexNameNamesKey && !keys.ForeignKeyIndexName {
		return errors.New("a foreign key index name that names the key is stated, and no foreign key index name is read")
	}
	return nil
}

// validateGrammarNames checks the fields that name one of a declared set of
// grammars.
func validateGrammarNames(grammar Grammar) error {
	for _, field := range []struct {
		label, value string
		allowed      []string
	}{
		{"ALTER INDEX", grammar.Indexes.Alter, AlterIndexGrammars()},
		{"MODIFY", grammar.AlterTable.Modify, ModifyGrammars()},
		{"routine body", grammar.Routines.Body, RoutineGrammars()},
		{"trigger", grammar.Routines.Trigger, TriggerGrammars()},
	} {
		if field.value != "" && !slices.Contains(field.allowed, field.value) {
			return fmt.Errorf("%s grammar %q is not one of %q", field.label, field.value, field.allowed)
		}
	}
	return nil
}

// validateRoutineGrammar checks the default language of a DO block: it is
// stated only with the grammar that reads a DO block, and in the form the
// parser gives a block, one lower-case word. The external routine languages
// are checked the same way, beside the grammar whose LANGUAGE clause names
// them. It also refuses a refinement of the shared trigger order beside a
// trigger grammar that does not read it.
func validateRoutineGrammar(grammar Grammar) error {
	if err := validateExternalLanguages(grammar.Routines); err != nil {
		return err
	}
	if trigger := grammar.Routines.Trigger; trigger != "" {
		switch {
		case grammar.Routines.TriggerConditions:
			return fmt.Errorf("trigger conditions are stated, and trigger grammar %q reads no WHEN or REFERENCING", trigger)
		case grammar.Routines.StatementTriggerByDefault:
			return fmt.Errorf("a default statement trigger level is stated, and trigger grammar %q reads its own level", trigger)
		case grammar.Routines.TriggerStatementBody:
			return fmt.Errorf("a one-statement trigger body is stated, and trigger grammar %q reads its own body", trigger)
		case grammar.Routines.TriggerNameSchema:
			return fmt.Errorf("a schema on a trigger's name is stated, and trigger grammar %q reads its own name", trigger)
		}
	}
	language := grammar.Routines.DefaultDoBlockLanguage
	switch {
	case language == "":
		return nil
	case grammar.Routines.Body != RoutineQuotedBody:
		return fmt.Errorf("default DO-block language %q is stated, and routine grammar %q reads no DO block",
			language, grammar.Routines.Body)
	case language != strings.ToLower(language) || strings.ContainsFunc(language, unicode.IsSpace):
		return fmt.Errorf("default DO-block language %q is not one lower-case word", language)
	default:
		return nil
	}
}

// validateExternalLanguages checks that external routine languages are
// stated only with the grammar whose LANGUAGE clause names them, each once,
// as one lower-case word, and never SQL, which every routine of that grammar
// runs.
func validateExternalLanguages(routines RoutineGrammar) error {
	if len(routines.ExternalLanguages) > 0 && routines.Body != RoutineCompoundStatement {
		return fmt.Errorf("external routine languages %q are stated, and routine grammar %q names no language",
			routines.ExternalLanguages, routines.Body)
	}
	seen := make(map[string]bool, len(routines.ExternalLanguages))
	for _, language := range routines.ExternalLanguages {
		switch {
		case language == "" || language != strings.ToLower(language) || strings.ContainsFunc(language, unicode.IsSpace):
			return fmt.Errorf("external routine language %q is not one lower-case word", language)
		case language == "sql":
			return errors.New(`external routine language "sql" is stated, and every routine runs SQL`)
		case seen[language]:
			return fmt.Errorf("external routine language %q is stated twice", language)
		}
		seen[language] = true
	}
	return nil
}

// validateStatementForms checks the kinds a DROP states, each once, and each
// form of a statement, one per opening keyword.
func validateStatementForms(grammar Grammar) error {
	statements := grammar.Forms
	kinds := make([]string, 0, len(statements.Drops))
	for _, drop := range statements.Drops {
		kinds = append(kinds, drop.Kind)
	}
	if err := validateWords("DROP kind", kinds, DropKinds()); err != nil {
		return err
	}
	if err := validateWords("carrier", statements.Carriers, Carriers()); err != nil {
		return err
	}
	if err := validateWords("OWNER TO kind", statements.OwnerTo, OwnerKinds()); err != nil {
		return err
	}
	if err := validateWords("managed owner kind", statements.ManagedOwners, statements.OwnerTo); err != nil {
		return err
	}
	openings := make([]string, 0, len(statements.Operations))
	for _, form := range statements.Operations {
		terms, err := statementform.Parse(form)
		if err != nil {
			return err
		}
		if slices.Contains(openings, terms[0].Word) {
			return fmt.Errorf("two statement forms open with %s", terms[0].Word)
		}
		openings = append(openings, terms[0].Word)
	}
	return nil
}

// validateFunctionNames refuses a function name of names that is not one
// upper-case word, which the parser could never match, and one written twice.
// label names the list in the error.
func validateFunctionNames(label string, names []string) error {
	for i, name := range names {
		if name == "" || name != strings.ToUpper(name) || strings.IndexFunc(name, func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_'
		}) >= 0 {
			return fmt.Errorf("%s %q is not one upper-case word", label, name)
		}
		if slices.Contains(names[:i], name) {
			return fmt.Errorf("%s %q is written twice", label, name)
		}
	}
	return nil
}

// validateClause refuses a clause that is not upper-case words separated by
// one space. The empty clause is accepted.
func validateClause(label, clause string) error {
	words := strings.Fields(clause)
	if strings.Join(words, " ") != clause {
		return fmt.Errorf("%s %q is not words separated by one space", label, clause)
	}
	for _, word := range words {
		if err := validateFunctionNames(label+" word", []string{word}); err != nil {
			return err
		}
	}
	return nil
}

// validateWords refuses a word of words that is not one of allowed, and one
// written twice.
func validateWords(label string, words, allowed []string) error {
	for i, word := range words {
		if !slices.Contains(allowed, word) {
			return fmt.Errorf("%s %q is not one of %q", label, word, allowed)
		}
		if slices.Contains(words[:i], word) {
			return fmt.Errorf("%s %q is written twice", label, word)
		}
	}
	return nil
}

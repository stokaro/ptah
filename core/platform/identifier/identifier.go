// Package identifier models how each database compares identifiers: schema,
// table, column, and index names. Schema comparison and migration planning
// consume it to decide whether two spellings name the same object and whether
// two distinct names could collide in the target.
//
// Every comparison rule yields two keys per name. An identity key answers
// "are these the same object": names with equal identity keys are confirmed
// equal under the dialect's rules. A conflict key answers "could these
// collide in the target": the conservative question, so names whose
// equivalence class is unknown share one conflict key while keeping distinct
// identity keys. The split matters most under [ComparisonCatalogResolved],
// where a name the live catalog did not resolve stays a distinct object
// without being promised unique.
//
// [ForDialect] returns conservative offline defaults for a dialect.
// [ForSQLServerCatalog] with [Semantics.WithResolvedNames] carries the
// equivalence classes a live SQL Server catalog resolved under its collation.
// [Semantics] round-trips through JSON; [Semantics.Normalize] is the safety
// valve for deserialized values, falling back to [ForDialect] rules for
// anything incomplete or internally inconsistent.
package identifier

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/barename"
	"ptah.run/internal/tableref"
)

// Comparison describes how a database compares identifiers.
type Comparison string

const (
	// ComparisonExact preserves identifier spelling during comparison.
	ComparisonExact Comparison = "exact"
	// ComparisonASCIIInsensitive folds ASCII letters before comparison.
	ComparisonASCIIInsensitive Comparison = "ascii_case_insensitive"
	// ComparisonUnicodeInsensitive folds Unicode letters before comparison.
	ComparisonUnicodeInsensitive Comparison = "unicode_case_insensitive"
	// ComparisonASCIIFoldedNonASCIIUnknown folds ASCII letters for identity and
	// treats any name carrying a non-ASCII rune as an unresolved catalog
	// identifier for conflict purposes.
	//
	// It exists because the MySQL family folds identifiers with a collation
	// table Ptah has no offline copy of, and the two engines disagree. Measured
	// on mysql:8.4.11 and mariadb:11.8.9, on the same four index-name pairs:
	// MySQL refuses `İ`/`i` and `K`(U+212A)/`K` as duplicates while accepting
	// `I`/`ı` and `Σ`/`ς`; MariaDB does exactly the opposite. So neither ASCII
	// folding nor Unicode folding is right for either engine, and the honest
	// offline answer is that a non-ASCII name's equivalence class is unknown
	// (stokaro/ptah#2768).
	ComparisonASCIIFoldedNonASCIIUnknown Comparison = "ascii_folded_non_ascii_unknown"
	// ComparisonASCIIFoldedNonASCIIResolved folds ASCII letters and takes a
	// non-ASCII name's equivalence class from a live target that was asked.
	//
	// It is [ComparisonASCIIFoldedNonASCIIUnknown] with the unknown half
	// answered. ASCII folding is kept because it is shared by both engines and
	// exact; only the names Ptah cannot fold offline are asked about, so a
	// schema carrying none asks the server nothing.
	//
	// The question put to the server is the collision itself rather than a fold
	// to imitate: a temporary table carrying every name as a KEY either creates
	// or answers `Duplicate key name`. Measured on mysql:8.4.11 and
	// mariadb:11.8.9, that reproduces every pair the two engines disagree on --
	// MySQL collides `İ`/`i` and `K`(U+212A)/`K` while MariaDB collides `I`/`ı`
	// and `Σ`/`ς` -- and it accepts `a`/`ä`, which both engines keep distinct
	// and which the unknown answer had to report as a possible conflict
	// (stokaro/ptah#2768).
	//
	// Keys share one space with the ASCII folds, so a non-ASCII name the server
	// puts in an ASCII name's class carries that name's folded key. That is what
	// makes `İ` collide with `i` on MySQL rather than merely being unresolved.
	// A class's key is folded the same way, so two classes whose keys differ
	// only in ASCII case are one name, as they are on the server: a probe that
	// asks about names in several statements does not pair two ASCII names it
	// asked in different ones.
	ComparisonASCIIFoldedNonASCIIResolved Comparison = "ascii_folded_non_ascii_resolved"
	// ComparisonCatalogUnknown preserves spelling for identity while treating
	// every distinct unresolved name as a potential catalog conflict.
	ComparisonCatalogUnknown Comparison = "catalog_unknown"
	// ComparisonCatalogResolved uses equivalence keys resolved by the target
	// database under its catalog collation.
	ComparisonCatalogResolved Comparison = "catalog_resolved"
)

// Fold is the case a target records a name written without quotes in.
type Fold string

const (
	// FoldUpper records an unquoted name in upper case, as Oracle does.
	FoldUpper Fold = "upper"
	// FoldLower records an unquoted name in lower case, as PostgreSQL does.
	FoldLower Fold = "lower"
)

// IndexNamespace describes where index names must be unique.
type IndexNamespace string

const (
	// IndexNamespaceTable scopes index names to their owning table.
	IndexNamespaceTable IndexNamespace = "table"
	// IndexNamespaceSchema scopes index names to their owning schema.
	IndexNamespaceSchema IndexNamespace = "schema"
)

// Semantics contains the identifier rules needed by schema comparison and
// migration planning. CatalogCollation is diagnostic metadata; the comparison
// fields are the authoritative rules.
//
// DefaultSchema is the schema an object named without one is created in.
// SearchPath is every schema a name written without one may resolve in, in
// the order the server searches them, the default schema first; on
// PostgreSQL it is the session's current_schemas(false). It is empty where it
// is not known, and a caller must then take an unqualified name to be in any
// schema rather than in the default one: PostgreSQL resolves `orders` to the
// first schema of the path that has it, and prints back without a schema
// every relation the path reaches.
type Semantics struct {
	// ConstraintNamesPerType separates same-named constraints by kind.
	ConstraintNamesPerType bool           `json:"constraint_names_per_type,omitempty"`
	DefaultSchema          string         `json:"default_schema,omitempty"`
	SearchPath             []string       `json:"search_path,omitempty"`
	IndexNamespace         IndexNamespace `json:"index_namespace,omitempty"`
	IndexNames             Comparison     `json:"index_names,omitempty"`
	TableNames             Comparison     `json:"table_names,omitempty"`
	ColumnNames            Comparison     `json:"column_names,omitempty"`
	CatalogCollation       string         `json:"catalog_collation,omitempty"`
	ResolvedNames          []ResolvedName `json:"resolved_names,omitempty"`
	// SchemaSeparator is the one character that separates nested schemas in
	// a normalized schema spelling, or empty where schemas do not nest. An
	// executable provider's engine declares it, such as / for a YDB directory
	// path, so a coverage region can cover a schema and the schemas below it.
	SchemaSeparator string `json:"schema_separator,omitempty"`
	// UnquotedFold is the case the target records an unquoted name in, on a
	// target that keeps a quoted name's spelling exactly; empty states no
	// fold. [ForDialect] takes it from the dialect's descriptor. Where it is
	// set, a name keys as the target stores it, compared exactly, and only a
	// name written bare is folded. A double-quoted name that is written bare
	// once its quotes are gone, and is not in the fold's case, keeps its
	// spelling, quotes included, as both its identity and its conflict key:
	// on Oracle `"orders"` names the table stored as orders, which ORDERS and
	// `orders` (both stored as ORDERS) do not. A quoted name in the fold's
	// case keys as its unquoted spelling, which reaches it. A name that is
	// never written bare, quoted or not, keys as written without its quotes:
	// on Oracle Free 23.26 `"a b"` and `"A B"`, `"Comment"` and `"COMMENT"`,
	// and `"_a"` and `"_A"` are two tables each. Which names are written bare
	// is decided by BareChars, LetterFirst and Keywords, the test the
	// target's SQL writer uses.
	UnquotedFold Fold `json:"unquoted_fold,omitempty"`
	// BareChars lists the characters besides ASCII letters, digits and the
	// underscore that an unquoted name may hold after its first character,
	// such as "$#" on Oracle. It decides which names UnquotedFold folds,
	// because only a name that could be written without quotes has an
	// unquoted spelling to be confused with.
	BareChars string `json:"bare_chars,omitempty"`
	// LetterFirst reports that a name written without quotes starts with a
	// letter rather than a letter or an underscore, as on Oracle. It is read
	// only where UnquotedFold is set, and decides which names UnquotedFold
	// folds as BareChars does.
	LetterFirst bool `json:"letter_first,omitempty"`
	// Keywords are the words the target's SQL writer quotes wherever they
	// stand, in upper case and sorted. [ForDialect] takes them from the
	// descriptor's Quoting.Keywords where the descriptor states an
	// UnquotedFold, and leaves them empty elsewhere. A keyword is written
	// quoted and stored as written, so UnquotedFold does not fold it.
	Keywords []string `json:"keywords,omitempty"`
	// TrailingSpacesIgnored reports that trailing ASCII spaces do not
	// distinguish names on the target. StoredName and principal identities
	// apply this rule; the source spelling still keeps its bytes.
	TrailingSpacesIgnored bool `json:"trailing_spaces_ignored,omitempty"`
}

// ResolvedName maps one raw identifier to a deterministic catalog-equivalence
// key. Names with the same key compare equal in the target database.
type ResolvedName struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

// ForDialect returns conservative offline identifier semantics for dialect:
// the rules its descriptor in the process registry states, through
// [FromDescriptor]. The argument is folded through [platform.NormalizeDialect],
// so every accepted spelling of a dialect name selects the same rules. A
// dialect Ptah does not model, or one whose descriptor states rules this
// package does not declare, still receives usable rules rather than a zero
// value: comparison that never treats two different spellings as one object,
// and no default schema. Those are a fallback for an unmodelled target rather
// than a description of one, so a caller who knows the target's rules should
// build [Semantics] directly.
func ForDialect(dialect string) Semantics {
	registry := platform.Dialects()
	table := semanticsTables.Load()
	if table == nil || table.registry != registry {
		table = newSemanticsTable(registry)
		semanticsTables.Store(table)
	}
	semantics, found := table.byName[registry.Normalize(dialect)]
	if !found {
		return unmodelled()
	}
	return semantics
}

// semanticsTable is the answer [ForDialect] gives for every dialect of one
// registry, keyed by name. ForDialect runs once per name compared on the
// render and plan paths, and a descriptor lookup copies the whole descriptor,
// so the answers are derived once per registry. A registry never changes, and
// a registration replaces the process registry, which makes a table for an
// older registry stale rather than wrong; ForDialect builds a new one.
type semanticsTable struct {
	registry *descriptor.Registry
	byName   map[string]Semantics
}

// semanticsTables holds the table for the latest registry ForDialect read.
var semanticsTables atomic.Pointer[semanticsTable]

func newSemanticsTable(registry *descriptor.Registry) *semanticsTable {
	dialects := registry.Dialects()
	byName := make(map[string]Semantics, len(dialects))
	for _, described := range dialects {
		semantics, err := FromDescriptor(described)
		if err != nil {
			semantics = unmodelled()
		}
		byName[described.Name] = semantics
	}
	return &semanticsTable{registry: registry, byName: byName}
}

// FromDescriptor returns the offline identifier semantics a dialect
// descriptor states: its default schema and its index namespace and name
// comparisons. It refuses, with [descriptor.ErrInvalidDescriptor], a
// descriptor whose rules are not declared values of [IndexNamespace] and
// [Comparison], or that claims a resolved comparison, which needs a live
// catalog to answer and so cannot be stated offline.
func FromDescriptor(described descriptor.Dialect) (Semantics, error) {
	semantics := Semantics{
		DefaultSchema:          described.DefaultSchema,
		ConstraintNamesPerType: described.Identifiers.ConstraintNamesPerType,
		IndexNamespace:         IndexNamespace(described.Identifiers.IndexNamespace),
		IndexNames:             Comparison(described.Identifiers.IndexNames),
		TableNames:             Comparison(described.Identifiers.TableNames),
		ColumnNames:            Comparison(described.Identifiers.ColumnNames),
		UnquotedFold:           Fold(described.Identifiers.UnquotedFold),
		BareChars:              described.Identifiers.BareChars,
		TrailingSpacesIgnored:  described.Names.TrailingSpacesIgnored,
	}
	if semantics.UnquotedFold != "" {
		semantics.LetterFirst = described.Identifiers.LetterFirst
		semantics.Keywords = barename.SortedKeywords(described.Quoting.Keywords)
	}
	if !semantics.valid() {
		return Semantics{}, fmt.Errorf("%w: dialect %q states identifier rules %+v, which are not complete offline rules",
			descriptor.ErrInvalidDescriptor, described.Name, described.Identifiers)
	}
	return semantics, nil
}

// unmodelled returns the rules for a target Ptah does not model.
func unmodelled() Semantics {
	return Semantics{
		IndexNamespace: IndexNamespaceTable,
		IndexNames:     ComparisonExact,
		TableNames:     ComparisonExact,
		ColumnNames:    ComparisonExact,
	}
}

// ForSQLServerCatalog returns SQL Server catalog identifier semantics.
// Call WithResolvedNames before comparing or planning names against a live
// catalog. Unresolved names deliberately share one conservative conflict key.
// Without resolved names the value does not survive [Semantics.Normalize],
// which falls back to the offline [ForDialect] rules instead.
func ForSQLServerCatalog(catalogCollation string) Semantics {
	return Semantics{
		DefaultSchema:         "dbo",
		IndexNamespace:        IndexNamespaceTable,
		IndexNames:            ComparisonCatalogResolved,
		TableNames:            ComparisonCatalogResolved,
		ColumnNames:           ComparisonCatalogResolved,
		CatalogCollation:      catalogCollation,
		TrailingSpacesIgnored: true,
	}
}

// ForMySQLFamilyResolvedNames returns MySQL-family semantics whose index and
// column names carry equivalence classes a live server answered for.
//
// It is [ForDialect] with the index-name and column-name comparisons upgraded
// from [ComparisonASCIIFoldedNonASCIIUnknown] to
// [ComparisonASCIIFoldedNonASCIIResolved], so table names keep the comparison
// stated for them and only the question the engines disagree about is asked of
// the server. One set of classes serves both: a MySQL-family server compares
// an index name and a column name by one rule. The names must cover every
// non-ASCII index and column name the comparison will see; an uncovered one
// falls back to the conservative unknown answer rather than to a guess.
//
// A dialect outside the MySQL family is returned unchanged, because the
// question this answers is that family's.
func ForMySQLFamilyResolvedNames(dialect string, names []ResolvedName) Semantics {
	semantics := ForDialect(dialect)
	if semantics.IndexNames != ComparisonASCIIFoldedNonASCIIUnknown {
		return semantics
	}
	semantics.IndexNames = ComparisonASCIIFoldedNonASCIIResolved
	if semantics.ColumnNames == ComparisonASCIIFoldedNonASCIIUnknown {
		semantics.ColumnNames = ComparisonASCIIFoldedNonASCIIResolved
	}
	return semantics.WithResolvedNames(names)
}

// WithResolvedNames returns a copy with deterministic catalog-equivalence
// mappings, sorted by raw name; the input may arrive in any order. The sort
// is part of the value: lookups rely on it, and two semantics built from the
// same mappings in different orders compare [Semantics.Equal].
//
// For [Semantics.Normalize] to keep them, the mappings must form canonical
// equivalence classes: every Name and Key non-empty, Names strictly ascending
// and therefore unique, every Key itself present as a Name, and each Key equal
// to the byte-wise smallest Name in its class. Anything else makes Normalize
// fall back to the conservative [ForDialect] rules.
func (s Semantics) WithResolvedNames(names []ResolvedName) Semantics {
	s.ResolvedNames = slices.Clone(names)
	sort.Slice(s.ResolvedNames, func(i, j int) bool {
		return s.ResolvedNames[i].Name < s.ResolvedNames[j].Name
	})
	return s
}

// Clone returns a deep copy.
func (s Semantics) Clone() Semantics {
	s.SearchPath = slices.Clone(s.SearchPath)
	s.ResolvedNames = slices.Clone(s.ResolvedNames)
	s.Keywords = slices.Clone(s.Keywords)
	return s
}

// IsZero reports whether no identifier rules are present.
func (s Semantics) IsZero() bool {
	return s.DefaultSchema == "" &&
		len(s.SearchPath) == 0 &&
		!s.ConstraintNamesPerType && s.IndexNamespace == "" &&
		s.IndexNames == "" &&
		s.TableNames == "" &&
		s.ColumnNames == "" &&
		s.CatalogCollation == "" &&
		len(s.ResolvedNames) == 0 &&
		s.SchemaSeparator == "" &&
		s.UnquotedFold == "" &&
		s.BareChars == "" &&
		!s.LetterFirst &&
		len(s.Keywords) == 0 &&
		!s.TrailingSpacesIgnored
}

// Equal reports whether two semantics values carry the same rules and resolved
// catalog equivalence classes. CatalogCollation is diagnostic and does not
// participate in equality.
func (s Semantics) Equal(other Semantics) bool {
	return s.DefaultSchema == other.DefaultSchema &&
		slices.Equal(s.SearchPath, other.SearchPath) &&
		s.ConstraintNamesPerType == other.ConstraintNamesPerType &&
		s.IndexNamespace == other.IndexNamespace &&
		s.IndexNames == other.IndexNames &&
		s.TableNames == other.TableNames &&
		s.ColumnNames == other.ColumnNames &&
		slices.Equal(s.ResolvedNames, other.ResolvedNames) &&
		s.SchemaSeparator == other.SchemaSeparator &&
		s.UnquotedFold == other.UnquotedFold &&
		s.BareChars == other.BareChars &&
		s.LetterFirst == other.LetterFirst &&
		slices.Equal(s.Keywords, other.Keywords) &&
		s.TrailingSpacesIgnored == other.TrailingSpacesIgnored
}

// Normalize returns a deep copy of s when it is complete and internally
// consistent, and the conservative [ForDialect] rules for dialect otherwise.
// Complete means: IndexNamespace and all three comparison fields hold
// declared values, and UnquotedFold is empty or a declared [Fold];
// catalog-resolved comparison is all-or-nothing across the
// three name kinds and requires both a CatalogCollation and at least one
// resolved name, while every other mode carries neither; and ResolvedNames
// satisfy the validity rules on [Semantics.WithResolvedNames]. Zero and
// partial values therefore fall back too, which is the safety valve for a
// [Semantics] deserialized from JSON.
func (s Semantics) Normalize(dialect string) Semantics {
	fallback := ForDialect(dialect)
	if !s.valid() {
		return fallback
	}
	return s.Clone()
}

// IndexIdentityKey returns the confirmed comparison key for an index name.
func (s Semantics) IndexIdentityKey(value string) string {
	return s.identityKey(s.IndexNames, value)
}

// IndexConflictKey returns the conservative collision key for an index name.
func (s Semantics) IndexConflictKey(value string) string {
	return s.conflictKey(s.IndexNames, value)
}

// IndexConflictUnresolved reports whether an index name's conflict key stands
// for an equivalence class this target cannot resolve.
//
// A caller grouping names by conflict key needs this, because such a key is
// not one more bucket: it may collide with every other name in the namespace,
// ASCII ones included. It is asked of the [Semantics] rather than of the
// [Comparison] on purpose -- a catalog-resolved target answers false for a
// name its ResolvedNames cover, and asking the bare comparison would report
// every name unresolved and collapse a resolved namespace into one bucket
// (stokaro/ptah#2768).
func (s Semantics) IndexConflictUnresolved(value string) bool {
	return s.IndexConflictKey(value) == unresolvedCatalogKey
}

// TableIdentityKey returns the confirmed comparison key for a schema or table
// name.
func (s Semantics) TableIdentityKey(value string) string {
	return s.identityKey(s.TableNames, value)
}

// NameIdentityKey returns the confirmed comparison key for a name the
// semantics state no comparison for, compared under comparison, such as a
// CHECK name under the comparison its dialect's descriptor states. A quoted
// name the target's unquoted fold keeps apart keys as written, as it does for
// a table. The empty comparison compares exactly.
func (s Semantics) NameIdentityKey(comparison Comparison, value string) string {
	return s.identityKey(comparison, value)
}

// TableConflictKey returns the conservative collision key for a schema or table
// name.
func (s Semantics) TableConflictKey(value string) string {
	return s.conflictKey(s.TableNames, value)
}

// QualifiedTableIdentityKey returns the confirmed comparison key for a
// schema-qualified table name. Unqualified names use DefaultSchema.
func (s Semantics) QualifiedTableIdentityKey(value string) string {
	return s.qualifiedTableKey(value, s.TableIdentityKey)
}

// QualifiedTableConflictKey returns the conservative collision key for a
// schema-qualified table name. Unqualified names use DefaultSchema.
func (s Semantics) QualifiedTableConflictKey(value string) string {
	return s.qualifiedTableKey(value, s.TableConflictKey)
}

// ColumnIdentityKey returns the confirmed comparison key for a column name.
func (s Semantics) ColumnIdentityKey(value string) string {
	return s.identityKey(s.ColumnNames, value)
}

// ColumnConflictUnresolved reports whether a column name's conflict key stands
// for an equivalence class this target cannot resolve.
//
// The index counterpart states the reasoning; the column case is the same
// shape and the same measurement. MySQL treats `İ` and ASCII `i` as one column
// and MariaDB does not, so a name carrying a non-ASCII rune has to be compared
// against every column in its table rather than against the bucket it hashes
// into -- one side of that pair is ASCII (stokaro/ptah#2771). Semantics a
// server answered for ([ForMySQLFamilyResolvedNames]) resolve every name they
// cover, so this reports false for each of them.
func (s Semantics) ColumnConflictUnresolved(value string) bool {
	return s.ColumnConflictKey(value) == unresolvedCatalogKey
}

// ColumnConflictKey returns the conservative collision key for a column name.
func (s Semantics) ColumnConflictKey(value string) string {
	return s.conflictKey(s.ColumnNames, value)
}

// Resolves reports whether value is covered when catalog-resolved comparison
// is active. Static comparison modes resolve every value.
func (s Semantics) Resolves(value string) bool {
	if s.IndexNames != ComparisonCatalogResolved &&
		s.TableNames != ComparisonCatalogResolved &&
		s.ColumnNames != ComparisonCatalogResolved {
		return true
	}
	_, found := slices.BinarySearchFunc(
		s.ResolvedNames,
		value,
		func(resolved ResolvedName, target string) int {
			return strings.Compare(resolved.Name, target)
		},
	)
	return found
}

// ResolvesQualifiedTable reports whether both parts of a table identifier are
// covered by catalog-resolved semantics. Unqualified names use DefaultSchema.
func (s Semantics) ResolvesQualifiedTable(value string) bool {
	ref, ok := tableref.Parse(value)
	if !ok {
		return false
	}
	schema := ref.Schema
	if !ref.Qualified {
		schema = s.DefaultSchema
	}
	return s.Resolves(schema) && s.Resolves(ref.Name)
}

// IdentityKey returns the canonical key used for confirmed identifier
// equality: two values with equal keys are the same object under this
// comparison. A bare Comparison holds no resolved-name table, so under
// [ComparisonCatalogResolved] every value maps to one shared unresolved key
// and compares identity-equal to every other. Callers holding a [Semantics]
// must use its key methods -- [Semantics.TableIdentityKey] and its index and
// column siblings -- which consult ResolvedNames and keep an unresolved
// name's spelling as its identity (stokaro/ptah#1290).
func (c Comparison) IdentityKey(value string) string {
	switch c {
	case ComparisonASCIIInsensitive,
		ComparisonASCIIFoldedNonASCIIUnknown,
		ComparisonASCIIFoldedNonASCIIResolved:
		return foldASCII(value)
	case ComparisonUnicodeInsensitive:
		return strings.ToLower(value)
	case ComparisonCatalogResolved:
		return unresolvedCatalogKey
	default:
		return value
	}
}

// ConflictKey returns the canonical key used to detect identifiers that may
// collide in the target database. Under [ComparisonCatalogUnknown] and
// [ComparisonCatalogResolved] every value shares one key -- the conservative
// answer when nothing is known about the target's equivalence classes; the
// other modes collide exactly where their identity keys agree.
func (c Comparison) ConflictKey(value string) string {
	switch c {
	case ComparisonCatalogUnknown:
		return unresolvedCatalogKey
	case ComparisonCatalogResolved:
		return unresolvedCatalogKey
	case ComparisonASCIIFoldedNonASCIIUnknown, ComparisonASCIIFoldedNonASCIIResolved:
		if isASCII(value) {
			return foldASCII(value)
		}
		return unresolvedCatalogKey
	default:
		return c.IdentityKey(value)
	}
}

// isASCII reports whether every byte is ASCII, which for UTF-8 is the same
// question as whether every rune is.
func isASCII(value string) bool {
	for index := range len(value) {
		if value[index] >= 0x80 {
			return false
		}
	}
	return true
}

const unresolvedCatalogKey = "\x00ptah:unresolved-catalog-identifier"

// resolvedKey returns the target's equivalence key for a name and whether the
// catalog resolved it at all.
func (s Semantics) resolvedKey(value string) (string, bool) {
	position, found := slices.BinarySearchFunc(
		s.ResolvedNames,
		value,
		func(resolved ResolvedName, target string) int {
			return strings.Compare(resolved.Name, target)
		},
	)
	if !found {
		return "", false
	}
	return s.ResolvedNames[position].Key, true
}

// identityKey answers "are these two names the same object".
//
// A name the catalog did not resolve has no equivalence class, so it falls back
// to what [ComparisonCatalogUnknown] already does for identity: it keeps its
// spelling. Returning one shared constant instead made every unresolved name
// equal to every other, and a map keyed by identity then kept exactly one of
// them -- two grants declared on two tables that do not exist yet became one
// grant, silently (stokaro/ptah#1290).
//
// The names that reach here unresolved are the desired schema's, because the
// database side is read from the catalog and therefore always resolves. A
// desired name the target does not have is a name it does not have, so keeping
// such names distinct is also the answer that describes the target truthfully.
func (s Semantics) identityKey(comparison Comparison, value string) string {
	if name, quoted := s.quotedName(value); quoted {
		if s.caseSensitive(name) {
			return value
		}
		return s.identityKey(comparison, name)
	}
	if s.storedExactly(value) {
		return value
	}
	if comparison == ComparisonASCIIFoldedNonASCIIResolved {
		if key, ok := s.resolvedKey(value); ok {
			return foldASCII(key)
		}
		return comparison.IdentityKey(value)
	}
	if comparison != ComparisonCatalogResolved {
		return comparison.IdentityKey(value)
	}
	if key, ok := s.resolvedKey(value); ok {
		return key
	}
	return ComparisonCatalogUnknown.IdentityKey(value)
}

// conflictKey answers "could these two names collide in the target", which is
// the conservative question and keeps the shared key for anything unresolved.
//
// The split from [Semantics.identityKey] is the point. Two unresolved names
// differing only in case are distinct objects as far as identity goes, and may
// still collide once the target's collation has its say -- so identity
// distinguishes them and conflict detection warns about them. That is exactly
// what [ComparisonCatalogUnknown] documents, and an unresolved name under
// [ComparisonCatalogResolved] is in the same position: nothing is known about
// its equivalence class.
func (s Semantics) conflictKey(comparison Comparison, value string) string {
	if name, quoted := s.quotedName(value); quoted {
		if s.caseSensitive(name) {
			return value
		}
		return s.conflictKey(comparison, name)
	}
	if s.storedExactly(value) {
		return value
	}
	if comparison == ComparisonASCIIFoldedNonASCIIResolved {
		if key, ok := s.resolvedKey(value); ok {
			return foldASCII(key)
		}
		return comparison.ConflictKey(value)
	}
	if comparison != ComparisonCatalogResolved {
		return comparison.ConflictKey(value)
	}
	if key, ok := s.resolvedKey(value); ok {
		return key
	}
	return unresolvedCatalogKey
}

func (s Semantics) qualifiedTableKey(
	value string,
	key func(string) string,
) string {
	ref, ok := tableref.Parse(value)
	if !ok {
		return key(value)
	}
	ref = s.keepQuotedParts(value, ref)
	schema := ref.Schema
	if !ref.Qualified {
		if s.DefaultSchema == "" {
			return tableref.Canonical("", key(ref.Name))
		}
		schema = s.DefaultSchema
	}
	return tableref.Canonical(key(schema), key(ref.Name))
}

// quotedName returns value without its double quotes, and whether it had them,
// on a target that states an unquoted fold. A target that states none keys a
// quoted name as it always has, so it reports false.
func (s Semantics) quotedName(value string) (string, bool) {
	if s.UnquotedFold == "" || len(value) < 2 || value[0] != '"' || value[len(value)-1] != '"' {
		return "", false
	}
	return strings.ReplaceAll(value[1:len(value)-1], `""`, `"`), true
}

// StoredName returns the name the target stores an object under when a
// statement names it as value, so two spellings of one object give one
// answer. On Oracle reader and READER both give READER, and "reader" gives
// reader. A double-quoted value gives the name inside its quotes, and a plain
// identifier gives the name [Semantics.UnquotedFold] folds it to. Any other
// value, and every value on a target that states no fold, comes back as
// written. A target that states TrailingSpacesIgnored receives the name
// without trailing ASCII spaces, since they identify the same principal.
func (s Semantics) StoredName(value string) string {
	if s.TrailingSpacesIgnored {
		value = strings.TrimRight(value, " ")
	}
	if s.UnquotedFold == "" {
		return value
	}
	if name, quoted := s.quotedName(value); quoted {
		if s.TrailingSpacesIgnored {
			name = strings.TrimRight(name, " ")
		}
		return name
	}
	if !s.bare(value) {
		return value
	}
	return s.UnquotedFold.Apply(value)
}

// caseSensitive reports whether name, written quoted, is a name no unquoted
// spelling reaches: a name written bare that the target's fold would change.
// A name never written bare has no unquoted spelling at all, and one already
// in the fold's case is what its unquoted spelling folds to.
func (s Semantics) caseSensitive(name string) bool {
	return s.bare(name) && s.UnquotedFold.Apply(name) != name
}

// storedExactly reports whether name, without quotes, is stored as written on
// a target that states an UnquotedFold: a name its SQL writer never writes
// bare, which the target compares exactly. Oracle keeps `a b` and `A B` apart.
func (s Semantics) storedExactly(name string) bool {
	return s.UnquotedFold != "" && name != "" && !s.bare(name)
}

// bare reports whether the target's SQL writer writes name without quotes,
// by the one test it uses ([barename.Rules.Bare]).
func (s Semantics) bare(name string) bool {
	return barename.Rules{Extra: s.BareChars, LetterFirst: s.LetterFirst, Keywords: s.Keywords}.Bare(name)
}

// keepQuotedParts puts back the quotes [tableref.Parse] removed from a part
// that is case-sensitive under the target's fold, so `app."orders"` keys its
// table as `"orders"` does. Every other part keys the same quoted or not.
func (s Semantics) keepQuotedParts(value string, ref tableref.Ref) tableref.Ref {
	if s.UnquotedFold == "" || !strings.Contains(value, `"`) {
		return ref
	}
	parts := splitKeepingQuotes(value)
	switch {
	case len(parts) == 1 && !ref.Qualified:
		ref.Name = s.spelledPart(parts[0], ref.Name)
	case len(parts) == 2 && ref.Qualified:
		ref.Schema = s.spelledPart(parts[0], ref.Schema)
		ref.Name = s.spelledPart(parts[1], ref.Name)
	}
	return ref
}

// spelledPart is raw, trimmed, where it is a quoted case-sensitive name, and
// parsed otherwise.
func (s Semantics) spelledPart(raw, parsed string) string {
	raw = strings.TrimSpace(raw)
	if name, quoted := s.quotedName(raw); quoted && name == parsed && s.caseSensitive(name) {
		return raw
	}
	return parsed
}

// splitKeepingQuotes splits a dotted reference at the dots outside double
// quotes, leaving each part's quotes in place.
func splitKeepingQuotes(value string) []string {
	var parts []string
	start := 0
	quoted := false
	for index := 0; index < len(value); index++ {
		switch value[index] {
		case '"':
			quoted = !quoted
		case '.':
			if !quoted {
				parts = append(parts, value[start:index])
				start = index + 1
			}
		}
	}
	return append(parts, value[start:])
}

// Apply returns value in the case f names, which is the name a target
// stating f stores for value written unquoted. The empty Fold returns value
// unchanged.
//
// FoldUpper maps every letter to its one-rune uppercase, as Oracle stores a
// bare name in an AL32UTF8 database: été is stored as ÉTÉ and ıdx as IDX, and
// straße as STRAßE, because ß has no one-rune uppercase. FoldLower maps only
// the ASCII letters, as PostgreSQL stores a bare name in a UTF-8 database:
// STRAßE is stored as straße and ÉTÉ as ÉtÉ.
func (f Fold) Apply(value string) string {
	switch f {
	case FoldUpper:
		return strings.ToUpper(value)
	case FoldLower:
		return foldASCII(value)
	default:
		return value
	}
}

// validResolutionShape holds the rules about which modes may carry a resolved
// name table, and what else each of them requires.
//
// Two modes carry one, for different reasons. [ComparisonCatalogResolved] is
// all-or-nothing across the three name kinds and always records the collation
// that decided, because SQL Server resolves every kind under one catalog
// collation. [ComparisonASCIIFoldedNonASCIIResolved] is per-field and records
// no collation: what the MySQL family was asked is which index names collide,
// and there is no collation to name (stokaro/ptah#2768).
func (s Semantics) validResolutionShape() bool {
	catalogResolved := s.IndexNames == ComparisonCatalogResolved ||
		s.TableNames == ComparisonCatalogResolved ||
		s.ColumnNames == ComparisonCatalogResolved
	if catalogResolved != (s.CatalogCollation != "") {
		return false
	}
	if catalogResolved &&
		(s.IndexNames != ComparisonCatalogResolved ||
			s.TableNames != ComparisonCatalogResolved ||
			s.ColumnNames != ComparisonCatalogResolved) {
		return false
	}
	asciiResolved := s.IndexNames == ComparisonASCIIFoldedNonASCIIResolved ||
		s.TableNames == ComparisonASCIIFoldedNonASCIIResolved ||
		s.ColumnNames == ComparisonASCIIFoldedNonASCIIResolved
	return (catalogResolved || asciiResolved) == (len(s.ResolvedNames) > 0)
}

func (s Semantics) valid() bool {
	if s.UnquotedFold != "" && s.UnquotedFold != FoldUpper && s.UnquotedFold != FoldLower {
		return false
	}
	if s.IndexNamespace != IndexNamespaceTable &&
		s.IndexNamespace != IndexNamespaceSchema {
		return false
	}
	if !validComparison(s.IndexNames) ||
		!validComparison(s.TableNames) ||
		!validComparison(s.ColumnNames) {
		return false
	}
	if !s.validResolutionShape() {
		return false
	}
	return validResolvedNames(s.ResolvedNames)
}

func validResolvedNames(names []ResolvedName) bool {
	nameSet := make(map[string]struct{}, len(names))
	classMinimums := make(map[string]string, len(names))
	for position, resolved := range names {
		if resolved.Name == "" || resolved.Key == "" {
			return false
		}
		if position > 0 && names[position-1].Name >= resolved.Name {
			return false
		}
		nameSet[resolved.Name] = struct{}{}
		minimum, exists := classMinimums[resolved.Key]
		if !exists || resolved.Name < minimum {
			classMinimums[resolved.Key] = resolved.Name
		}
	}
	for _, resolved := range names {
		if _, exists := nameSet[resolved.Key]; !exists {
			return false
		}
		if classMinimums[resolved.Key] != resolved.Key {
			return false
		}
	}
	return true
}

func validComparison(comparison Comparison) bool {
	switch comparison {
	case ComparisonExact,
		ComparisonASCIIInsensitive,
		ComparisonASCIIFoldedNonASCIIUnknown,
		ComparisonASCIIFoldedNonASCIIResolved,
		ComparisonUnicodeInsensitive,
		ComparisonCatalogUnknown,
		ComparisonCatalogResolved:
		return true
	default:
		return false
	}
}

func foldASCII(value string) string {
	for index := range len(value) {
		if value[index] < 'A' || value[index] > 'Z' {
			continue
		}
		folded := []byte(value)
		for position := index; position < len(folded); position++ {
			if folded[position] >= 'A' && folded[position] <= 'Z' {
				folded[position] += 'a' - 'A'
			}
		}
		return string(folded)
	}
	return value
}

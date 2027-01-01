package sqlschema

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgname"
	"ptah.run/internal/pgnamespace"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/sqlident"
)

// ErrStoredNameCollision is the refusal of a file in which two different names
// are stored as one, in a namespace where the server refuses the second.
var ErrStoredNameCollision = errors.New("two names the file writes are stored as one")

// checkKind is the kind a CHECK's name is recorded under.
const checkKind = "check"

// indexKind is the kind an index's name is recorded under.
const indexKind = "index"

// ErrNameInUse is the refusal of a file that declares a name already in use in
// a namespace where the server refuses the second declaration, such as an
// index named like a table, or a table created twice without IF NOT EXISTS.
var ErrNameInUse = errors.New("a name the file declares is already in use")

// StoredName is a name a statement wrote longer than the identifier limit of a
// server that cuts it, and the name that server keeps.
//
// The reader records objects under Stored, as the server does, so render,
// compare and planning all use the name the database will hold. Written is
// kept so a notice or a refusal can say what the file said.
type StoredName struct {
	// Kind is what the name names: "table", "column", "index", "view",
	// "materialized view", "sequence", or a constraint kind such as
	// "foreign key".
	Kind string
	// Scope is where the name has to be unique, such as `schema "public"` or
	// `table "public.orders"`.
	Scope string
	// Written is the name as the statement wrote it, case folded as the
	// server folds it.
	Written string
	// Stored is the name the server keeps.
	Stored string
	// Limit is the number of bytes the server keeps.
	Limit int
}

// String is the notice for one cut name.
func (n StoredName) String() string {
	return fmt.Sprintf("%s %q in %s is %d bytes; the server keeps its first %d: %q",
		n.Kind, n.Written, n.Scope, len(n.Written), len(n.Stored), n.Stored)
}

// StoredNameRecord is the run diagnostic for name, read from source: keyed by
// the object, so the same name read twice in one run counts once, and carrying
// the written and the stored name for the debug log.
func StoredNameRecord(source string, name StoredName) rundiag.Record {
	return rundiag.Record{
		Key:  name.Kind + "\x00" + name.Scope + "\x00" + name.Written,
		Line: source + ": " + name.String(),
		Attrs: []slog.Attr{
			slog.String("source", source), slog.String("kind", name.Kind), slog.String("scope", name.Scope),
			slog.String("written", name.Written), slog.String("stored", name.Stored), slog.Int("limit", name.Limit),
		},
	}
}

// storedNames follows, statement by statement, the names a document declares
// in each namespace of a server that cuts long names, so a name cut to one
// already in use is found before the conversion records both under it.
//
// PostgreSQL keeps these namespaces apart, measured on 15.19:
//
//   - tables, views, materialized views, sequences and indexes share one per
//     schema, and so does the index a PRIMARY KEY, UNIQUE or EXCLUDE
//     constraint builds, under the constraint's name;
//   - constraint names are unique per table, so two tables may each have a
//     foreign key of the same name;
//   - column names are unique per table.
//
// A collision that cutting causes, two different written names stored as one,
// is refused at once. A name written twice is held until the conversion has
// run: the reader refuses some of those itself, in words of its own, such as
// two constraints of one CREATE TABLE, and the rest it would merge into one
// object, where the server refuses the second statement (stokaro/ptah#4914).
type storedNames struct {
	checkCrossFile bool
	sourcePlatform string
	defaultSchema  string
	spaces         map[string]map[string]storedEntry
	cut            []StoredName
	// collided records every name a declaration wrote that its namespace
	// already held under another spelling, for a linter to report; the
	// reader refuses what it refuses from the error instead.
	collided []NameCollision
	// duplicate is the first name the current file declares again without
	// IF NOT EXISTS, refused once its conversion has run.
	duplicate error
	// file numbers the file being read, counted from one, so a name an
	// earlier file of a schema directory declared is told from this file's.
	file int
	// skipped are the statements the server skips: a CREATE ... IF NOT EXISTS
	// whose name its namespace already holds, measured on PostgreSQL 15.19.
	// The conversion skips exactly these; see [Document.skips].
	skipped map[ast.Node]bool
	// derived holds the names the statement being followed leaves to the
	// server, claimed once its written names are. That is the server's order
	// for the CHECK and NOT NULL constraints a CREATE TABLE writes, which it
	// creates before any index; an index a key builds takes its name at its
	// own turn instead, so a later key written under that name is refused by
	// the server, and by the conversion for one CREATE TABLE.
	derived []func()
	// sharedOnly follows only the names of the kinds that share the tables'
	// namespace, on a server that cuts no names; see
	// [storedNames.followShared].
	sharedOnly bool
	// sameName is the key two names the server takes for one name share in
	// the tables' namespace, and nil where the server compares the names it
	// stores exactly; see [sharedNameKey].
	sameName func(string) string
	// serials holds each serial or identity column's sequence, which
	// it numbers where a relation holds the plain name. It is keyed by the
	// column's declaration, since a later statement may declare another column
	// under the same name.
	serials map[*ast.ColumnNode]string
}

type storedEntry struct {
	kind    string
	written string
	// file numbers the file of a schema directory that declared the name.
	file int
	ownership
}

// ownership is what removes a name with something else: the table whose DROP
// TABLE drops the index on it, the index of one of its keys, or a serial or
// identity sequence, and the columns whose DROP COLUMN drops it too, such as
// a column's own key, sequence and constraints. An index or a table key over
// a column needs no column here: the conversion refuses a DROP COLUMN that
// one still reads, as it models no cascade, so one a DROP COLUMN leaves is
// one the server keeps.
type ownership struct {
	// paired binds the constraint to its backing index, which moves with it.
	paired  bool
	schema  string
	table   string
	columns []string
}

// droppedWith reports whether a DROP COLUMN of column on table removes the
// name.
func (o ownership) droppedWith(table, column string) bool {
	return o.table == table && slices.Contains(o.columns, column)
}

const (
	relationSpace   = "relation"
	constraintSpace = "constraint"
	columnSpace     = "column"
	// routineSpace holds functions and procedures, unique per schema and
	// argument types, as pg_proc keeps them.
	routineSpace = "routine"
	// triggerSpace holds triggers, unique per table.
	triggerSpace = "trigger"
)

func newStoredNames(sourcePlatform string, folding catalog.NameFolding) *storedNames {
	names := &storedNames{
		sourcePlatform: sourcePlatform,
		defaultSchema:  factsOf(sourcePlatform).defaultSchema,
		spaces:         make(map[string]map[string]storedEntry),
		skipped:        make(map[ast.Node]bool),
		sharedOnly:     !cutsNames(sourcePlatform),
		serials:        make(map[*ast.ColumnNode]string),
	}
	if names.sharedOnly {
		names.sameName = sharedNameKey(sourcePlatform, folding)
	}
	return names
}

// sharedNameKey is the key under which the server of sourcePlatform takes two
// names of the tables' namespace for one, from the identifier rules its
// descriptor states and, on MySQL and MariaDB, the name folding a connection
// read. Measured on each server with a table and then a view or an index whose
// name differs only in case:
//
//   - SQLite 3.54 folds ASCII letters: `CREATE TABLE t ...; CREATE INDEX T ON
//     t (a)` answers "there is already a table named T", and a table ä beside
//     a table Ä is accepted.
//   - Oracle Free 23.26 compares the name it stores exactly, an unquoted name
//     in upper case: `t` and `"T"` answer ORA-00955, and `t` beside `"t"`,
//     `"ab"` beside `"Ab"` and `"a b"` beside `"A B"` are accepted.
//     `"_a"` beside a view `"_A"`, `"Comment"` beside `"COMMENT"` and
//     `"Table"` beside a view `"TABLE"` are accepted too. The key reads the
//     name as the read spells it, [sqlident.CatalogName] of the stored name,
//     and [sqlident.StoredName] takes it back with the same test. A second
//     test that took _a or Comment for a bare name folded it again. A bare
//     name with a non-ASCII letter is stored with every letter folded:
//     `été` beside a view `"ÉTÉ"` answers ORA-00955. The read gives such a
//     name the stored spelling ([sqlident.UnquotedName]), which the key
//     keeps as it is.
//   - SQL Server 2025 under its default collation, SQL_Latin1_General_CP1_CI_AS,
//     folds every letter and ignores trailing spaces: `t` and `T`, ä and Ä,
//     and `[t ]` and `t` answer Msg 2714, and cafe beside café is accepted.
//     Under Latin1_General_CS_AS `t` beside `T` is accepted and `[t ]` beside
//     `t` still answers Msg 2714. The read has no collation to tell the two
//     apart, so it compares the letters exactly and ignores trailing spaces,
//     which both collations agree on. The comparison of a connection asks the
//     server which names are one under COLLATE CATALOG_DEFAULT (the SQL Server
//     connector's ResolveIdentifierSemantics) and refuses `t` beside `T` on a
//     case-insensitive database before any statement runs, so the collision
//     is refused once, where the collation is known.
//   - MySQL 26.10 and MariaDB 12.3 under lower_case_table_names 0 keep `t`
//     and `T` apart. A connection that read 1 or 2 is compared without the
//     case of ASCII letters only. Under lower_case_table_names=1 both servers
//     answer Error 1050 for a view `T` beside a table `t`, and for ä beside
//     Ä and é beside É, but accept a view Ა (U+1C90) beside a table ა
//     (U+10D0) and ẞ beside ß. Their fold of the other letters follows
//     neither Unicode nor a rule this read can state, so it takes no
//     non-ASCII pair for one name. Where the server folds one, the apply
//     fails on the second statement. A wider fold refuses a pair the server
//     keeps apart, and under IF NOT EXISTS it skips the second table, which
//     the plan then drops.
//   - ClickHouse 26.11 keeps `t` and `T` apart.
func sharedNameKey(sourcePlatform string, folding catalog.NameFolding) func(string) string {
	semantics := identifier.ForDialect(sourcePlatform)
	comparison := semantics.TableNames
	switch {
	case semantics.UnquotedFold != "":
		// The stored name is compared exactly.
		comparison = identifier.ComparisonExact
	case comparison == identifier.ComparisonCatalogUnknown:
		// The catalog's collation decides, and the read has none: two names
		// in two cases are one name under a case-insensitive collation and
		// two under a case-sensitive one. Compared exactly, the read refuses
		// only what every collation refuses, such as a trailing space, and a
		// file a case-sensitive database accepts is not refused. The
		// comparison of a connection refuses the pair a case-insensitive
		// collation reads as one.
		comparison = identifier.ComparisonExact
	}
	if folding == catalog.NameFoldingFolds {
		comparison = identifier.ComparisonASCIIInsensitive
	}
	if comparison == identifier.ComparisonExact && !semantics.TrailingSpacesIgnored && semantics.UnquotedFold == "" {
		return nil
	}
	if semantics.UnquotedFold != "" {
		return func(name string) string {
			return comparison.IdentityKey(sqlident.StoredName(sourcePlatform, name))
		}
	}
	return func(name string) string {
		return comparison.IdentityKey(semantics.StoredName(name))
	}
}

// cutsNames reports whether the source dialect's server cuts long names, which
// is the only case in which two different names can be stored as one.
func cutsNames(sourcePlatform string) bool {
	limit := factsOf(sourcePlatform).identifierLimit
	return limit.Truncates && limit.Max > 0
}

// sharesTableNames reports whether the source dialect's descriptor names a
// kind of object that takes its name from the tables' namespace
// ([descriptor.Identifiers.TableNamespace]).
func sharesTableNames(sourcePlatform string) bool {
	return factsOf(sourcePlatform).tableNamespace != descriptor.TableNamespace{}
}

// relation names a table-like object: its schema, as the server stores it with
// the default filled in, and its name as written and as stored.
type relation struct {
	schema  string
	written string
	stored  string
}

func (s *storedNames) relation(raw string) relation {
	parts := splitSQLIdentifier(strings.TrimSpace(raw))
	for i := range parts {
		parts[i] = foldedIdentifierPart(s.sourcePlatform, parts[i])
	}
	written := parts[len(parts)-1]
	schema := strings.Join(parts[:len(parts)-1], ".")
	if schema == "" {
		schema = s.defaultSchema
	}
	return relation{schema: s.nameKey(schema), written: written, stored: s.nameKey(written)}
}

// nameKey is the key a namespace holds written under: the name the server
// stores, and on a server that cuts no names, that name as the server compares
// it in the tables' namespace ([sharedNameKey]).
func (s *storedNames) nameKey(written string) string {
	stored := storedIdentifier(s.sourcePlatform, written)
	if s.sameName == nil {
		return stored
	}
	return s.sameName(stored)
}

func (r relation) tableKey() string { return r.schema + "." + r.stored }

func spaceKey(space, owner string) string { return space + ":" + owner }

func scopeLabel(space, owner string) string {
	switch space {
	case relationSpace, triggerSchemaSpace:
		if owner == "" {
			return "the default schema"
		}
		return fmt.Sprintf("schema %q", owner)
	case routineSpace:
		schema, arguments, _ := strings.Cut(owner, "\x00")
		return fmt.Sprintf("schema %q with arguments (%s)", schema, arguments)
	default:
		return fmt.Sprintf("table %q", owner)
	}
}

// onExisting is what a statement does when its name is already stored.
type onExisting uint8

const (
	// refuseExisting is a statement the server refuses on a name in use.
	refuseExisting onExisting = iota
	// skipExisting is a statement guarded by IF NOT EXISTS, or a CREATE OR
	// REPLACE, which the server skips or applies to the object it finds.
	skipExisting
	// replaceOwnKind is a CREATE OR REPLACE that the server applies to an
	// object of its own kind and refuses over an object of another kind.
	replaceOwnKind
	// skipOwnSide is a statement guarded by IF NOT EXISTS on a server that
	// keeps indexes apart from the other kinds of the tables' namespace for
	// the guard ([descriptor.TableNamespace.IndexGuardsApart]): it is skipped
	// over an object of its own side and refused over one of the other.
	skipOwnSide
	// skipViewKinds is a CREATE VIEW or a CREATE MATERIALIZED VIEW guarded by
	// IF NOT EXISTS on a server that skips it only over a view or a
	// materialized view ([descriptor.TableNamespace.ViewGuardsOwnKinds]): it
	// is refused over a table or a sequence.
	skipViewKinds
)

// existingRule is the rule of a statement whose IF NOT EXISTS, or OR REPLACE,
// is the key.
var existingRule = map[bool]onExisting{false: refuseExisting, true: skipExisting}

// replaceRule is the rule of a CREATE VIEW whose OR REPLACE is the key:
// measured on PostgreSQL, CockroachDB, Oracle, MySQL, MariaDB and SQL Server,
// the server refuses CREATE OR REPLACE VIEW over a table or a sequence, which
// [descriptor.TableNamespace.ReplaceTakesOtherKinds] says otherwise.
var replaceRule = map[bool]onExisting{false: refuseExisting, true: replaceOwnKind}

// refuses reports whether the server refuses a statement of kind under the
// rule where an object of previousKind holds its name.
func (rule onExisting) refuses(previousKind, kind string) bool {
	switch rule {
	case skipExisting:
		return false
	case replaceOwnKind:
		// A name an earlier file holds is seeded without its kind, and the
		// conversion decides what replacing it does.
		return previousKind != kind && previousKind != seededKind
	case skipOwnSide:
		return (previousKind == indexKind) != (kind == indexKind)
	case skipViewKinds:
		return previousKind != "view" && previousKind != "materialized view" && previousKind != seededKind
	default:
		return true
	}
}

// declare records one name. existed reports that the namespace already held
// a name stored the same way.
func (s *storedNames) declare(space, owner, kind, raw string, rule onExisting) (existed bool, err error) {
	if strings.TrimSpace(raw) == "" {
		return false, nil
	}
	return s.declareName(space, owner, kind, foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(raw)), rule)
}

// declareName is [storedNames.declare] for a name already read the way the
// server reads it, as [storedNames.relation] reads one. A cut name is recorded
// for the declaration that takes it: one that finds its name taken, as a
// statement the server skips does, declares no object of its own.
func (s *storedNames) declareName(space, owner, kind, written string, rule onExisting) (existed bool, err error) {
	existed, err = s.claimName(space, owner, kind, written, rule)
	if stored := storedIdentifier(s.sourcePlatform, written); err == nil && !existed && written != stored {
		s.cut = append(s.cut, StoredName{
			Kind: kind, Scope: scopeLabel(space, owner), Written: written, Stored: stored,
			Limit: factsOf(s.sourcePlatform).identifierLimit.Max,
		})
	}
	return existed, err
}

// claim takes a name in a second namespace for an object [storedNames.declare]
// has already recorded, such as the index a PRIMARY KEY or UNIQUE constraint
// builds under the constraint's name. The statement wrote the name once, so a
// cut is reported once, for the declaration.
func (s *storedNames) claim(space, owner, kind, raw string, rule onExisting) (existed bool, err error) {
	if strings.TrimSpace(raw) == "" {
		return false, nil
	}
	return s.claimName(space, owner, kind, foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(raw)), rule)
}

// claimName enters written in a namespace and refuses a second declaration
// the server refuses. Two names written differently and stored as one are
// refused under IF NOT EXISTS and OR REPLACE too, where the server takes the
// second for the first and skips or replaces it: the file names two objects,
// and the server keeps one of them.
func (s *storedNames) claimName(space, owner, kind, written string, rule onExisting) (existed bool, err error) {
	stored := storedIdentifier(s.sourcePlatform, written)
	key := spaceKey(space, owner)
	names := s.spaces[key]
	if names == nil {
		names = make(map[string]storedEntry)
		s.spaces[key] = names
	}
	previous, found := names[s.keyIn(space, written)]
	if !found {
		names[s.keyIn(space, written)] = storedEntry{kind: kind, written: written, file: s.file}
		return false, nil
	}
	if previous.written != written {
		s.collided = append(s.collided, NameCollision{
			Name: StoredName{
				Kind: kind, Scope: scopeLabel(space, owner), Written: written, Stored: stored,
				Limit: factsOf(s.sourcePlatform).identifierLimit.Max,
			},
			HeldBy: previous.kind, HeldAs: previous.written, Refused: rule.refuses(previous.kind, kind),
		})
	}
	// A name written as the bytes the server keeps is the object stored under
	// them, whichever of the two spellings comes first; any other second
	// spelling stored the same way is a second object.
	if previous.written != written && written != stored && previous.written != stored {
		return true, storedNameCollision(previous, kind, written, scopeLabel(space, owner), stored, rule)
	}
	if !rule.refuses(previous.kind, kind) {
		return true, nil
	}
	// Directories can report same-kind redeclarations in their own words.
	// An ordered source list or import chain uses this check for tables,
	// views and indexes, whose names are released here by DROP statements.
	crossFileCheck := s.checkCrossFile && (kind == "table" || kind == "view" || kind == indexKind)
	if previous.file != s.file && previous.kind == kind && !crossFileCheck {
		return true, nil
	}
	// Two CHECKs of one name are refused for every kind of source, in the
	// server's words, where the descriptor states where it keeps the name.
	if kind == checkKind && previous.kind == checkKind && factsOf(s.sourcePlatform).checkNamesRefused {
		return true, nil
	}
	if s.duplicate == nil {
		s.duplicate = fmt.Errorf("%w: %s %q in %s takes the name of %s %q, and the server refuses the second declaration",
			ErrNameInUse, kind, written, scopeLabel(space, owner), previous.kind, previous.written)
	}
	return true, nil
}

// claimDerived enters a name the server derives for an object the statement
// leaves unnamed, such as a serial column's sequence or an unnamed primary
// key's index. The name was chosen free in its namespace, as the server
// chooses it, and records no cut: the file wrote no name.
func (s *storedNames) claimDerived(space, owner, kind, name string, owned ownership) {
	key := spaceKey(space, owner)
	if s.spaces[key] == nil {
		s.spaces[key] = make(map[string]storedEntry)
	}
	if _, found := s.spaces[key][name]; !found {
		s.spaces[key][name] = storedEntry{kind: kind, written: name, file: s.file, ownership: owned}
	}
}

// declareOwned is [storedNames.declare] for a name that goes with what owned
// names. A name the namespace held before keeps the owner it had.
func (s *storedNames) declareOwned(space, owner, kind, raw string, rule onExisting, owned ownership) (existed bool, err error) {
	existed, err = s.declare(space, owner, kind, raw, rule)
	if err == nil && !existed {
		s.setOwner(space, owner, raw, owned)
	}
	return existed, err
}

// claimOwned is [storedNames.claim] for a name that goes with what owned
// names.
func (s *storedNames) claimOwned(space, owner, kind, raw string, rule onExisting, owned ownership) (existed bool, err error) {
	existed, err = s.claim(space, owner, kind, raw, rule)
	if err == nil && !existed {
		s.setOwner(space, owner, raw, owned)
	}
	return existed, err
}

// setOwner ties a name a declaration has just entered to what removes it with
// it.
func (s *storedNames) setOwner(space, owner, raw string, owned ownership) {
	if strings.TrimSpace(raw) == "" {
		return
	}
	key := spaceKey(space, owner)
	stored := s.keyIn(space, foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(raw)))
	if entry, found := s.spaces[key][stored]; found {
		entry.ownership = owned
		s.spaces[key][stored] = entry
	}
}

// taken reports whether a namespace holds a name, for choosing a derived one.
func (s *storedNames) taken(space, owner string) func(string) bool {
	return func(name string) bool {
		_, found := s.spaces[spaceKey(space, owner)][name]
		return found
	}
}

// keyNameTaken reports whether the derived name of a constraint that builds an
// index is taken in schema: by a relation, or by a constraint of any table of
// the schema, which is where the server looks when it picks one.
func (s *storedNames) keyNameTaken(schema string) func(string) bool {
	prefix := spaceKey(constraintSpace, schema+".")
	return func(name string) bool {
		if s.taken(relationSpace, schema)(name) {
			return true
		}
		for key, names := range s.spaces {
			if _, found := names[name]; found && strings.HasPrefix(key, prefix) {
				return true
			}
		}
		return false
	}
}

// claimDerivedNames claims the names the statement followed last leaves to the
// server, in the order it writes the objects.
func (s *storedNames) claimDerivedNames() {
	for _, claim := range s.derived {
		claim()
	}
	s.derived = nil
}

// storedNameCollision is the refusal of written, which the server stores as
// the name an earlier declaration took. What the server does with the second
// statement depends on its guard, and the refusal says which.
func storedNameCollision(previous storedEntry, kind, written, scope, stored string, rule onExisting) error {
	outcome := "the server refuses the second"
	if !rule.refuses(previous.kind, kind) {
		outcome = "the server keeps only one of them"
	}
	return fmt.Errorf("%w: %s %q and %s %q in %s are both stored as %q, and %s",
		ErrStoredNameCollision, previous.kind, previous.written, kind, written, scope, stored, outcome)
}

func (s *storedNames) drop(space, owner, raw string) {
	s.dropName(space, owner, foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(raw)))
}

// dropName is [storedNames.drop] for a name already read.
func (s *storedNames) dropName(space, owner, written string) {
	delete(s.spaces[spaceKey(space, owner)], s.nameKey(written))
}

func (s *storedNames) rename(space, owner, kind, from, to string) error {
	return s.renameName(space, owner, kind, foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(from)), to)
}

// renameName keeps ownership when a name changes. A key and its backing index
// move together, but a check can share a name with an unrelated relation.
func (s *storedNames) renameName(space, owner, kind, from, to string) error {
	previous := s.spaces[spaceKey(space, owner)][s.keyIn(space, from)]
	s.dropName(space, owner, from)
	if _, err := s.declareOwned(space, owner, cmp.Or(previous.kind, kind), to, refuseExisting, previous.ownership); err != nil {
		return err
	}
	if !previous.paired {
		return nil
	}
	other, scope := constraintSpace, previous.table
	if space == constraintSpace {
		other = relationSpace
		scope = previous.schema
	}
	pair := s.spaces[spaceKey(other, scope)][s.keyIn(other, from)]
	s.dropName(other, scope, from)
	_, err := s.claimOwned(other, scope, pair.kind, to, refuseExisting, pair.ownership)
	return err
}

// repeatsIndexConstraint reports whether a PRIMARY KEY or UNIQUE constraint is
// written, name and definition alike, by one that comes before it in the same
// CREATE TABLE. The server keeps one of the two, measured on PostgreSQL 15.19;
// it does that only for the constraints that build an index, and it refuses
// two definitions under one name.
func repeatsIndexConstraint(before []*ast.ConstraintNode, constraint *ast.ConstraintNode) bool {
	if constraint == nil || (constraint.Type != ast.PrimaryKeyConstraint && constraint.Type != ast.UniqueConstraint) {
		return false
	}
	return slices.ContainsFunc(before, func(earlier *ast.ConstraintNode) bool {
		return earlier != nil && reflect.DeepEqual(*earlier, *constraint)
	})
}

// dropTable forgets a table and everything declared on it: its constraints,
// columns and triggers, and the indexes and sequences it owns. A sequence it
// does not own, such as one a column default draws from, stays.
func (s *storedNames) dropTable(table relation) {
	relations := s.spaces[spaceKey(relationSpace, table.schema)]
	delete(relations, table.stored)
	for name, entry := range relations {
		if entry.table == table.tableKey() {
			delete(relations, name)
		}
	}
	for _, space := range []string{constraintSpace, columnSpace, triggerSpace} {
		delete(s.spaces, spaceKey(space, table.tableKey()))
	}
	triggers := s.spaces[spaceKey(triggerSchemaSpace, table.schema)]
	for name, entry := range triggers {
		if entry.table == table.tableKey() {
			delete(triggers, name)
		}
	}
}

// dropColumn forgets a column of table and the names the server drops with
// it: the keys and indexes over it, and its own sequence and constraints.
func (s *storedNames) dropColumn(table relation, raw string) {
	s.drop(columnSpace, table.tableKey(), raw)
	column := s.storedColumn(raw)
	for _, key := range []string{spaceKey(relationSpace, table.schema), spaceKey(constraintSpace, table.tableKey())} {
		for name, entry := range s.spaces[key] {
			if entry.droppedWith(table.tableKey(), column) {
				delete(s.spaces[key], name)
			}
		}
	}
}

// storedColumn is a column name as the server stores it.
func (s *storedNames) storedColumn(raw string) string {
	return storedIdentifier(s.sourcePlatform, foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(raw)))
}

// storedColumns is [storedNames.storedColumn] for each of columns.
func (s *storedNames) storedColumns(columns []string) []string {
	stored := make([]string, 0, len(columns))
	for _, column := range columns {
		stored = append(stored, s.storedColumn(column))
	}
	return stored
}

// follow records the names one statement declares, drops or renames, and
// then the names the server derives for what it leaves unnamed. declares
// reports a statement of a kind that writes names of its own.
func (s *storedNames) follow(statement ast.Node) (declares bool, err error) {
	s.derived = nil
	declares, err = s.followWritten(statement)
	if err != nil {
		return declares, err
	}
	s.claimDerivedNames()
	return declares, nil
}

// followWritten records the names one statement writes. declares reports a
// statement of a kind that writes names of its own: a drop, and an ALTER
// INDEX that renames nothing, only forget names.
func (s *storedNames) followWritten(statement ast.Node) (declares bool, err error) {
	if s.sharedOnly {
		return s.followShared(statement)
	}
	switch node := statement.(type) {
	case *ast.CreateTableNode:
		return true, s.createTable(node)
	case *ast.IndexNode:
		return true, s.index(node)
	case *ast.AlterTableNode:
		return true, s.alterTable(node)
	case *ast.CreateViewNode:
		_, err := s.declareRelation("view", node.Name, replaceRule[node.Replace])
		return true, err
	case *ast.CreateMaterializedViewNode:
		rule := existingRule[node.IfNotExists]
		return true, s.skipIfExisted(node, rule)(s.declareRelation("materialized view", node.Name, rule))
	case *ast.CreateSequenceNode:
		rule := existingRule[node.IfNotExists]
		written := schemaQualified(node.Schema, node.Name)
		existed, err := s.declareRelation("sequence", written, rule)
		if err == nil && !existed {
			s.sequenceOwner(written, node.OwnedBy)
		}
		return true, s.skipIfExisted(node, rule)(existed, err)
	case *ast.AlterSequenceNode:
		if node.OwnedBy != "" {
			s.sequenceOwner(schemaQualified(node.Schema, node.Name), node.OwnedBy)
		}
	case *ast.CreateFunctionNode:
		return true, s.routine(string(ast.RoutineKindFunction), node.Name, node.Parameters, node.Replace)
	case *ast.RoutineNode:
		return true, s.routine(strings.ToLower(string(node.Kind)), node.Name, node.Parameters, node.Replace)
	case *ast.CreateTriggerNode:
		return true, s.trigger(node)
	default:
		return s.followDropOrRename(statement)
	}
	return false, nil
}

func (s *storedNames) followDropOrRename(statement ast.Node) (bool, error) {
	switch node := statement.(type) {
	case *ast.DropTableNode:
		for _, name := range append([]string{node.Name}, node.Names...) {
			if strings.TrimSpace(name) != "" {
				s.dropTable(s.relation(name))
			}
		}
	case *ast.AlterIndexNode:
		if strings.TrimSpace(node.NewName) == "" {
			return false, nil
		}
		index := s.relation(node.Name)
		return true, s.renameName(relationSpace, index.schema, "index", index.written, node.NewName)
	case *ast.DropIndexNode:
		s.dropRelation(node.Name)
	case *ast.DropViewNode:
		s.dropRelation(node.Name)
	case *ast.DropMaterializedViewNode:
		s.dropTable(s.relation(node.Name))
	case *ast.DropSequenceNode:
		s.dropRelation(schemaQualified(node.Schema, node.Name))
	}
	return false, nil
}

// followShared is [storedNames.followWritten] on a server that cuts no names.
// It follows only tables and the kinds that take their names from the tables'
// namespace ([descriptor.Identifiers.TableNamespace]), so a declaration that
// takes a name one of these objects holds is refused, as the server refuses
// it, whether the object is of its own kind or of another. A guarded statement
// over such a name is skipped where the server skips it ([storedNames.guardRule]),
// and names compare as the server compares them ([sharedNameKey]). A kind with
// a namespace of its own declares nothing here.
func (s *storedNames) followShared(statement ast.Node) (declares bool, err error) {
	shared := factsOf(s.sourcePlatform).tableNamespace
	switch node := statement.(type) {
	case *ast.CreateTableNode:
		rule := s.guardRule(node.IfNotExists)
		return true, s.skipIfExisted(node, rule)(s.declareRelation("table", node.Name, rule))
	case *ast.CreateViewNode:
		if !shared.Views {
			return true, nil
		}
		return true, s.sharedView(node, shared)
	case *ast.CreateMaterializedViewNode:
		if !shared.MaterializedViews {
			return true, nil
		}
		rule := s.viewGuardRule(node.IfNotExists)
		return true, s.skipIfExisted(node, rule)(s.declareRelation("materialized view", node.Name, rule))
	case *ast.CreateSequenceNode:
		if !shared.Sequences {
			return true, nil
		}
		rule := s.guardRule(node.IfNotExists)
		return true, s.skipIfExisted(node, rule)(s.declareRelation("sequence", schemaQualified(node.Schema, node.Name), rule))
	case *ast.IndexNode:
		if !shared.Indexes || strings.TrimSpace(node.Name) == "" {
			return true, nil
		}
		table := s.relation(node.Table)
		rule := s.guardRule(node.IfNotExists)
		return true, s.skipIfExisted(node, rule)(s.declareOwned(relationSpace, table.schema, indexKind, node.Name, rule, ownership{table: table.tableKey()}))
	case *ast.CreateTriggerNode:
		return true, s.trigger(node)
	case *ast.DropTableNode:
		for _, name := range append([]string{node.Name}, node.Names...) {
			if strings.TrimSpace(name) != "" {
				s.dropTable(s.relation(name))
			}
		}
	case *ast.DropIndexNode:
		s.dropRelation(node.Name)
	case *ast.DropViewNode:
		s.dropRelation(node.Name)
	case *ast.DropMaterializedViewNode:
		s.dropTable(s.relation(node.Name))
	case *ast.DropSequenceNode:
		s.dropRelation(schemaQualified(node.Schema, node.Name))
	}
	// A rename is not followed: the conversion refuses ALTER TABLE ... RENAME
	// TO, since every other declaration names the table by its old name.
	return false, nil
}

// guardRule is the rule of a statement of the tables' namespace whose IF NOT
// EXISTS is the key, on a server that cuts no names.
//
// IF NOT EXISTS skips the statement over an object of another kind as over one
// of its own kind, measured with a guarded CREATE TABLE after a view, and on
// MariaDB a guarded CREATE SEQUENCE after a table or a view and a guarded CREATE
// TABLE after a sequence: MySQL 26.10 and MariaDB 12.3 answer Note 1050 and keep
// the first object, Oracle Free 23.26 and ClickHouse 26.11 keep it in silence.
// SQLite 3.54 keeps tables and views in one hash and indexes in another, and
// skips only over an object of the statement's own hash: `CREATE TABLE IF NOT
// EXISTS i1` after an index i1 answers "there is already an index named i1",
// `CREATE INDEX IF NOT EXISTS v1` after a view v1 answers "there is already a
// table named v1", and `CREATE TABLE IF NOT EXISTS v1` after the view is
// skipped ([descriptor.TableNamespace.IndexGuardsApart]).
func (s *storedNames) guardRule(ifNotExists bool) onExisting {
	switch {
	case !ifNotExists:
		return refuseExisting
	case factsOf(s.sourcePlatform).tableNamespace.IndexGuardsApart:
		return skipOwnSide
	default:
		return skipExisting
	}
}

// sharedView records a CREATE VIEW on a server whose views take their names
// from the tables' namespace: an OR REPLACE replaces an object of its own kind,
// or of any kind where the descriptor says so, and IF NOT EXISTS skips the
// statement where [storedNames.viewGuardRule] says the server skips it.
func (s *storedNames) sharedView(node *ast.CreateViewNode, shared descriptor.TableNamespace) error {
	switch {
	case node.Replace && shared.ReplaceTakesOtherKinds:
		return s.replaceRelation("view", node.Name)
	case node.Replace:
		_, err := s.declareRelation("view", node.Name, replaceRule[true])
		return err
	default:
		rule := s.viewGuardRule(node.IfNotExists)
		return s.skipIfExisted(node, rule)(s.declareRelation("view", node.Name, rule))
	}
}

// viewGuardRule is [storedNames.guardRule] for a CREATE VIEW or a CREATE
// MATERIALIZED VIEW. A server whose guard skips such a statement only over a
// view or a materialized view refuses it over a table or a sequence
// ([descriptor.TableNamespace.ViewGuardsOwnKinds]): measured on CockroachDB
// 26.4, `CREATE VIEW IF NOT EXISTS t1` and `CREATE MATERIALIZED VIEW IF NOT
// EXISTS t1` after a table t1 answer `"t1" is not a view`, and both are
// skipped after a view or a materialized view of the name.
func (s *storedNames) viewGuardRule(ifNotExists bool) onExisting {
	switch {
	case ifNotExists && factsOf(s.sourcePlatform).tableNamespace.ViewGuardsOwnKinds:
		return skipViewKinds
	default:
		return s.guardRule(ifNotExists)
	}
}

// replaceRelation records a CREATE OR REPLACE of kind on a server whose
// replacement takes an object of another kind
// ([descriptor.TableNamespace.ReplaceTakesOtherKinds]): the name is the new
// object's, whatever held it, as the conversion replaces it.
func (s *storedNames) replaceRelation(kind, raw string) error {
	name := s.relation(raw)
	if entry, found := s.spaces[spaceKey(relationSpace, name.schema)][name.stored]; found && entry.kind != kind {
		s.dropTable(name)
	}
	_, err := s.declareName(relationSpace, name.schema, kind, name.written, skipExisting)
	return err
}

// schemaQualified is name as a statement writes it, with the schema the node
// holds apart in front when there is one.
func schemaQualified(schema, name string) string {
	if schema == "" {
		return name
	}
	return schema + "." + name
}

func (s *storedNames) declareRelation(kind, raw string, rule onExisting) (existed bool, err error) {
	name := s.relation(raw)
	return s.declareName(relationSpace, name.schema, kind, name.written, rule)
}

// skipIfExisted records statement as one the server skips when its name was
// already in use and rule skips such a statement, as IF NOT EXISTS does, and
// passes the error on.
func (s *storedNames) skipIfExisted(statement ast.Node, rule onExisting) func(existed bool, err error) error {
	return func(existed bool, err error) error {
		if err == nil && existed && (rule == skipExisting || rule == skipOwnSide || rule == skipViewKinds) {
			s.skipped[statement] = true
		}
		return err
	}
}

// routine records a function or a procedure, which pg_proc keeps unique per
// schema, name and argument types: an overload with other arguments is
// another routine, and a function and a procedure of one signature collide.
func (s *storedNames) routine(kind, raw, parameters string, replace bool) error {
	name := s.relation(raw)
	owner := name.schema + "\x00" + routineargs.InputTypes(parameters)
	_, err := s.declareName(routineSpace, owner, kind, name.written, existingRule[replace])
	return err
}

func (s *storedNames) dropRelation(raw string) {
	name := s.relation(raw)
	s.dropName(relationSpace, name.schema, name.written)
}

func (s *storedNames) createTable(node *ast.CreateTableNode) error {
	table := s.relation(node.Name)
	existed, err := s.declareName(relationSpace, table.schema, "table", table.written, existingRule[node.IfNotExists])
	if err != nil || existed {
		// A table declared again declares nothing new on it: the server either
		// skipped the statement or refused it, and the reader decides which.
		return s.skipIfExisted(node, existingRule[node.IfNotExists])(existed, err)
	}
	for _, column := range node.Columns {
		if _, err := s.column(table, column, refuseExisting); err != nil {
			return err
		}
	}
	keys := s.tableKeys(node)
	for i, constraint := range node.Constraints {
		if constraint == nil || repeatsIndexConstraint(node.Constraints[:i], constraint) {
			continue
		}
		if !buildsIndex(constraint) {
			if err := s.constraint(table, constraint); err != nil {
				return err
			}
			continue
		}
		// A key folded into another, or one left unnamed, declares no name
		// here; the key that names its index declares it.
		if key := keys.namedBy(constraint); key != nil {
			if err := s.indexConstraint(table, key.kind(), key.name, key.ownership(table)); err != nil {
				return err
			}
		}
	}
	for _, key := range keys {
		if key.name == "" {
			s.derived = append(s.derived, func() {
				s.claimIndexConstraintName(table, key.kind(), s.foldedKeyName(table, key), key.ownership(table))
			})
		}
	}
	for _, owned := range node.OwnedConstraints {
		if err := s.indexConstraint(table, "constraint", owned.Name, ownership{table: table.tableKey()}); err != nil {
			return err
		}
	}
	for _, index := range node.Indexes {
		if _, err := s.declareOwned(relationSpace, table.schema, "index", index.Name, existingRule[index.IfNotExists], ownership{table: table.tableKey()}); err != nil {
			return err
		}
	}
	return nil
}

// foldedKey is the keys of one CREATE TABLE the server builds one index for.
// transformIndexConstraints puts the primary key first and folds each later
// key whose columns, INCLUDE columns and [keyClauses] equal an earlier one's
// into it; when the earlier key has no name, it takes the later key's.
// Measured on PostgreSQL 15.19 and 18.6: `id int PRIMARY KEY, CONSTRAINT k
// UNIQUE (id)` builds one index, the primary key named k, and `CONSTRAINT k1
// UNIQUE (a), CONSTRAINT k2 UNIQUE (a)` builds k1 alone. ALTER TABLE folds no
// keys: `ADD UNIQUE (a), ADD UNIQUE (a)` builds t_a_key and t_a_key1.
type foldedKey struct {
	primary bool
	// name is the name the index takes, empty for one the server derives,
	// and namedBy the constraint that wrote it.
	name      string
	namedBy   *ast.ConstraintNode
	columns   []string
	include   []string
	signature string
}

func (k *foldedKey) kind() string {
	if k.primary {
		return primaryKeyKind
	}
	return "unique constraint"
}

func (k *foldedKey) ownership(table relation) ownership {
	return ownership{table: table.tableKey(), columns: append(slices.Clone(k.columns), k.include...)}
}

type foldedKeys []*foldedKey

// namedBy is the key whose name constraint writes, or nil for a constraint
// whose key took no name from it.
func (keys foldedKeys) namedBy(constraint *ast.ConstraintNode) *foldedKey {
	for _, key := range keys {
		if key.namedBy == constraint {
			return key
		}
	}
	return nil
}

// tableKeys folds the keys a CREATE TABLE writes as the server does. The
// parser lifts every named key, and every key with a clause of its own, into
// the table's constraints in the order the statement writes them, so the
// columns' own keys are unnamed and plain, and where they stand among the rest
// changes no name.
func (s *storedNames) tableKeys(node *ast.CreateTableNode) foldedKeys {
	var written []foldedKey
	for _, column := range node.Columns {
		columns := []string{s.storedColumn(column.Name)}
		if column.Primary {
			written = append(written, foldedKey{primary: true, columns: columns})
		}
		if column.Unique {
			written = append(written, foldedKey{columns: columns})
		}
	}
	for i, constraint := range node.Constraints {
		if constraint == nil || !buildsIndex(constraint) || repeatsIndexConstraint(node.Constraints[:i], constraint) {
			continue
		}
		key := foldedKey{
			primary: constraint.Type == ast.PrimaryKeyConstraint,
			name:    strings.TrimSpace(constraint.Name),
			columns: s.storedColumns(constraint.Columns),
			include: s.storedColumns(constraint.IncludeColumns),
		}
		if key.name != "" {
			key.namedBy = constraint
		}
		key.signature = keyClauses(constraint)
		written = append(written, key)
	}
	slices.SortStableFunc(written, primaryFirst)
	var keys foldedKeys
	for _, key := range written {
		key.signature = strings.Join(key.columns, "\x00") + "\x01" + strings.Join(key.include, "\x00") + "\x01" + key.signature
		index := slices.IndexFunc(keys, func(earlier *foldedKey) bool { return earlier.signature == key.signature })
		if index < 0 {
			keys = append(keys, &key)
			continue
		}
		if keys[index].name == "" && key.name != "" {
			keys[index].name, keys[index].namedBy = key.name, key.namedBy
		}
	}
	return keys
}

// keyClauses is what a key writes beyond its columns that keeps it apart from
// an equal one: its NULLS clause, WITHOUT OVERLAPS, which builds a GiST index,
// and its deferral. A column's own key writes none of them.
// [schemaprep.FoldedIndexConstraints] holds the same rule for the model.
func keyClauses(constraint *ast.ConstraintNode) string {
	var clauses []string
	if constraint.NullsDistinct != nil && !*constraint.NullsDistinct {
		clauses = append(clauses, "nulls not distinct")
	}
	if constraint.WithoutOverlaps {
		clauses = append(clauses, "without overlaps")
	}
	if constraint.Deferrable {
		clauses = append(clauses, "deferrable "+strings.ToLower(cmp.Or(constraint.Initially, "immediate")))
	}
	return strings.Join(clauses, " ")
}

// primaryFirst orders a primary key before the other keys, and keeps the
// order of the rest.
func primaryFirst(a, b foldedKey) int {
	switch {
	case a.primary == b.primary:
		return 0
	case a.primary:
		return -1
	default:
		return 1
	}
}

// buildsIndex reports whether a constraint builds an index of its own name.
func buildsIndex(constraint *ast.ConstraintNode) bool {
	return constraint.Type == ast.PrimaryKeyConstraint || constraint.Type == ast.UniqueConstraint
}

// foldedKeyName is the name the server derives for an unnamed key.
func (s *storedNames) foldedKeyName(table relation, key *foldedKey) string {
	taken := s.keyNameTaken(table.schema)
	if key.primary {
		return pgname.PrimaryKey(table.stored, taken)
	}
	return pgname.Unique(table.stored, key.columns, key.include, taken)
}

// column records a column and the names it writes for its own constraints,
// and leaves the name of its sequence to be derived. Its PRIMARY KEY and
// UNIQUE are the caller's: a CREATE TABLE folds them with the table's keys.
func (s *storedNames) column(table relation, column *ast.ColumnNode, rule onExisting) (existed bool, err error) {
	existed, err = s.declare(columnSpace, table.tableKey(), "column", column.Name, rule)
	if err != nil || existed {
		return existed, err
	}
	owner := table.tableKey()
	owned := ownership{table: owner, columns: []string{s.storedColumn(column.Name)}}
	names := []struct{ kind, name string }{{checkKind, column.CheckName}, {"not-null constraint", column.NotNullConstraintName}}
	if column.ForeignKey != nil {
		names = append(names, struct{ kind, name string }{"foreign key", column.ForeignKey.Name})
	}
	for _, named := range names {
		if _, err := s.declareOwned(constraintSpace, owner, named.kind, named.name, refuseExisting, owned); err != nil {
			return false, err
		}
	}
	s.derived = append(s.derived, func() { s.claimColumnSequence(table, column) })
	return false, nil
}

// claimColumnSequence enters the name of the sequence a serial or identity
// column builds, which the column owns. An identity column's SEQUENCE NAME is
// that name; one in an unwritten schema is left out, because the server puts
// it in the first schema of the search path, which a file does not state.
func (s *storedNames) claimColumnSequence(table relation, column *ast.ColumnNode) {
	stored := s.storedColumn(column.Name)
	owned := ownership{table: table.tableKey(), columns: []string{stored}}
	if written, _, named := pgname.SplitIdentitySequence(column.IdentityOptions); named {
		if written == "" {
			return
		}
		sequence := s.relation(written)
		if len(splitSQLIdentifier(written)) > 1 || sequence.schema == table.schema {
			s.claimDerived(relationSpace, sequence.schema, "sequence", sequence.stored, owned)
		}
		return
	}
	if column.IdentityGeneration != "" || isSerialType(column.Type) {
		name := pgname.Constraint(table.stored, []string{stored}, "seq", s.taken(relationSpace, table.schema))
		s.claimDerived(relationSpace, table.schema, "sequence", name, owned)
		s.serials[column] = name
	}
}

// claimColumnKeys enters the names of the keys a column ALTER TABLE ADD
// COLUMN adds writes for itself. One column's PRIMARY KEY and UNIQUE build one
// index, as within a CREATE TABLE.
func (s *storedNames) claimColumnKeys(table relation, column *ast.ColumnNode) {
	stored := s.storedColumn(column.Name)
	owned := ownership{table: table.tableKey(), columns: []string{stored}}
	taken := s.keyNameTaken(table.schema)
	switch {
	case column.Primary:
		s.claimIndexConstraintName(table, primaryKeyKind, pgname.PrimaryKey(table.stored, taken), owned)
	case column.Unique:
		s.claimIndexConstraintName(table, "unique constraint", pgname.Unique(table.stored, []string{stored}, nil, taken), owned)
	}
}

// claimIndexConstraintName enters the derived name of an unnamed constraint
// that builds an index, on the table and in the schema.
func (s *storedNames) claimIndexConstraintName(table relation, kind, name string, owned ownership) {
	owned.paired = true
	owned.schema = table.schema
	s.claimDerived(constraintSpace, table.tableKey(), kind, name, owned)
	s.claimDerived(relationSpace, table.schema, "index of "+kind, name, owned)
}

// isSerialType reports whether a column type is one of PostgreSQL's serial
// shorthands, which create a sequence named for the column.
func isSerialType(columnType string) bool {
	switch strings.ToLower(strings.TrimSpace(columnType)) {
	case "serial", "serial4", "bigserial", "serial8", "smallserial", "serial2":
		return true
	default:
		return false
	}
}

func constraintKind(kind ast.ConstraintType) string {
	switch kind {
	case ast.PrimaryKeyConstraint:
		return primaryKeyKind
	case ast.UniqueConstraint:
		return "unique constraint"
	case ast.ForeignKeyConstraint:
		return "foreign key"
	case ast.CheckConstraint:
		return checkKind
	default:
		return "constraint"
	}
}

func (s *storedNames) constraint(table relation, constraint *ast.ConstraintNode) error {
	if constraint == nil {
		return nil
	}
	kind := constraintKind(constraint.Type)
	owned := ownership{table: table.tableKey(), columns: append(s.storedColumns(constraint.Columns), s.storedColumns(constraint.IncludeColumns)...)}
	if constraint.UsingIndex != "" {
		// A key made of an existing index takes the index as its own, renamed
		// to the constraint's name, or keeping its name where the statement
		// names none. PostgreSQL 18.6 renames it, so the name it held is free
		// again: `ADD CONSTRAINT k UNIQUE USING INDEX i` and then `CREATE INDEX
		// i ...` build a second index. Recorded as a key that lists its
		// columns, an unnamed key takes a name derived from no columns, and the
		// index's name stays taken: a key named as its index collides with it,
		// and a later index of that name is skipped or refused.
		s.drop(relationSpace, table.schema, constraint.UsingIndex)
		return s.indexConstraint(table, kind, cmp.Or(strings.TrimSpace(constraint.Name), constraint.UsingIndex), owned)
	}
	if buildsIndex(constraint) {
		if strings.TrimSpace(constraint.Name) == "" {
			s.derived = append(s.derived, func() { s.claimIndexConstraintName(table, kind, s.derivedKeyName(table, constraint), owned) })
			return nil
		}
		return s.indexConstraint(table, kind, constraint.Name, owned)
	}
	if constraint.Type != ast.ForeignKeyConstraint {
		// A CHECK may read any column, and which ones is not followed here, so
		// it goes with its table alone.
		owned.columns = nil
	}
	_, err := s.declareOwned(constraintSpace, table.tableKey(), kind, constraint.Name, refuseExisting, owned)
	return err
}

// indexConstraint records a constraint that builds an index of its own name,
// which lives in the schema's relation namespace as well as on the table. A cut
// name is the constraint's, reported once.
func (s *storedNames) indexConstraint(table relation, kind, name string, owned ownership) error {
	owned.paired = true
	owned.schema = table.schema
	if _, err := s.declareOwned(constraintSpace, table.tableKey(), kind, name, refuseExisting, owned); err != nil {
		return err
	}
	_, err := s.claimOwned(relationSpace, table.schema, "index of "+kind, name, refuseExisting, owned)
	return err
}

// derivedKeyName is the name the server gives an unnamed table PRIMARY KEY or
// UNIQUE constraint.
func (s *storedNames) derivedKeyName(table relation, constraint *ast.ConstraintNode) string {
	taken := s.keyNameTaken(table.schema)
	if constraint.Type == ast.PrimaryKeyConstraint {
		return pgname.PrimaryKey(table.stored, taken)
	}
	columns := make([]string, 0, len(constraint.Columns))
	for _, column := range constraint.Columns {
		columns = append(columns, storedIdentifier(s.sourcePlatform, foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(column))))
	}
	include := make([]string, 0, len(constraint.IncludeColumns))
	for _, column := range constraint.IncludeColumns {
		include = append(include, storedIdentifier(s.sourcePlatform, foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(column))))
	}
	return pgname.Unique(table.stored, columns, include, taken)
}

func (s *storedNames) index(node *ast.IndexNode) error {
	if strings.TrimSpace(node.Name) == "" {
		return nil
	}
	// An index lives in the schema of the table it is on.
	table := s.relation(node.Table)
	rule := existingRule[node.IfNotExists]
	return s.skipIfExisted(node, rule)(s.declareOwned(relationSpace, table.schema, "index", node.Name, rule, ownership{table: table.tableKey()}))
}

func (s *storedNames) alterTable(node *ast.AlterTableNode) error {
	table := s.relation(node.Name)
	if node.IfExists && !s.taken(relationSpace, table.schema)(table.stored) {
		return nil
	}
	operations := primaryKeyDropFirst(node.Operations, s.sourcePlatform, func(constraint string) bool {
		return s.heldConstraint(table, constraint).kind == primaryKeyKind
	})
	for _, operation := range operations {
		if err := s.alterOperation(&table, operation); err != nil {
			return err
		}
	}
	return nil
}

func (s *storedNames) alterOperation(table *relation, operation ast.AlterOperation) error {
	owner := table.tableKey()
	switch op := operation.(type) {
	case *ast.AddColumnOperation:
		existed, err := s.column(*table, op.Column, existingRule[op.IfNotExists])
		if err == nil && !existed {
			added := *table
			s.derived = append(s.derived, func() { s.claimColumnKeys(added, op.Column) })
		}
		return err
	case *ast.AddConstraintOperation:
		return s.constraint(*table, op.Constraint)
	case *ast.AlterColumnOperation:
		if op.Action == ast.AlterColumnAddIdentity {
			added := *table
			identity := &ast.ColumnNode{Name: op.ColumnName, IdentityGeneration: op.IdentityGeneration, IdentityOptions: op.IdentityOptions}
			s.derived = append(s.derived, func() { s.claimColumnSequence(added, identity) })
			return nil
		}
		if op.NotNullConstraintName != "" {
			_, err := s.declareOwned(constraintSpace, owner, "not-null constraint", op.NotNullConstraintName, skipExisting,
				ownership{table: owner, columns: []string{s.storedColumn(op.ColumnName)}})
			return err
		}
	case *ast.AddIndexOperation:
		if op.Index != nil && strings.TrimSpace(op.Index.Name) != "" {
			_, err := s.declareOwned(relationSpace, table.schema, "index", op.Index.Name, existingRule[op.Index.IfNotExists], ownership{table: table.tableKey()})
			return err
		}
	case *ast.DropConstraintOperation:
		constraint := s.heldConstraint(*table, op.ConstraintName)
		s.drop(constraintSpace, owner, op.ConstraintName)
		if constraint.paired {
			s.drop(relationSpace, table.schema, op.ConstraintName)
		}
	case *ast.DropColumnOperation:
		s.dropColumn(*table, op.ColumnName)
	case *ast.RenameColumnOperation:
		s.renameOwnedColumn(owner, s.storedColumn(op.OldName), s.storedColumn(op.NewName))
		return s.rename(columnSpace, owner, "column", op.OldName, op.NewName)
	case *ast.RenameConstraintOperation:
		return s.rename(constraintSpace, owner, "constraint", op.From, op.To)
	case *ast.RenameIndexOperation:
		return s.rename(relationSpace, table.schema, "index", op.From, op.To)
	case *ast.RenameTableOperation:
		return s.renameTable(table, op.NewName)
	}
	return nil
}

// heldConstraint returns the entry of the constraint of table that a
// statement writes as name, and the zero entry where table holds none.
func (s *storedNames) heldConstraint(table relation, name string) storedEntry {
	written := foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(name))
	return s.spaces[spaceKey(constraintSpace, table.tableKey())][s.keyIn(constraintSpace, written)]
}

func (s *storedNames) renameTable(table *relation, newName string) error {
	renamed := s.relation(newName)
	renamed.schema = table.schema
	s.dropName(relationSpace, table.schema, table.written)
	if _, err := s.declareName(relationSpace, table.schema, "table", renamed.written, refuseExisting); err != nil {
		return err
	}
	for _, space := range []string{constraintSpace, columnSpace, triggerSpace} {
		if names, ok := s.spaces[spaceKey(space, table.tableKey())]; ok {
			delete(s.spaces, spaceKey(space, table.tableKey()))
			s.spaces[spaceKey(space, renamed.tableKey())] = names
		}
	}
	for _, names := range s.spaces {
		for name, entry := range names {
			if entry.table == table.tableKey() {
				entry.table = renamed.tableKey()
				names[name] = entry
			}
		}
	}
	*table = renamed
	return nil
}

// renameOwnedColumn moves the names a column of table owns to its new name.
func (s *storedNames) renameOwnedColumn(table, from, to string) {
	for _, names := range s.spaces {
		for name, entry := range names {
			if entry.table == table && slices.Contains(entry.columns, from) {
				entry.columns = slices.Clone(entry.columns)
				for i, column := range entry.columns {
					if column == from {
						entry.columns[i] = to
					}
				}
				names[name] = entry
			}
		}
	}
}

// primaryKeyKind is the kind of a primary key's name.
const primaryKeyKind = "primary key"

// seededKind is the kind of a name [storedNames.seed] enters, which the model of
// an earlier document names without saying which kind of relation holds it.
const seededKind = "relation"

// seed enters the relation names of base, the earlier documents a document
// was handed rather than read itself, so a statement of this document finds
// them in use as the server would: its relations, the indexes of its named
// keys, and the index of a primary key it left unnamed, which no fold
// removes. The derived name of a UNIQUE is left out, because a fold may have
// removed the key. An index or key goes with its table.
func (s *storedNames) seed(base *schemamodel.Database) {
	if base == nil {
		return
	}
	schemas := map[string]bool{"": true}
	for _, table := range base.Tables {
		schemas[table.Schema] = true
	}
	for _, sequence := range base.Sequences {
		schemas[sequence.Schema] = true
	}
	for schema := range schemas {
		owner := cmp.Or(schema, s.defaultSchema)
		for name := range pgnamespace.RelationNames([]*schemamodel.Database{base}, schema) {
			s.claimDerived(relationSpace, owner, seededKind, name, ownership{})
		}
		s.seedKeys(base, schema, owner)
	}
	for _, index := range base.Indexes {
		table := s.relation(cmp.Or(index.TableName, tableNameOf(base, index.StructName)))
		if entry, found := s.spaces[spaceKey(relationSpace, table.schema)][index.Name]; found && entry.table == "" {
			entry.ownership = ownership{table: table.tableKey()}
			s.spaces[spaceKey(relationSpace, table.schema)][index.Name] = entry
		}
	}
}

// seedKeys enters the index names of the keys base gives the tables of schema.
func (s *storedNames) seedKeys(base *schemamodel.Database, schema, owner string) {
	for _, table := range base.Tables {
		if table.Schema != schema {
			continue
		}
		stored := relation{schema: owner, written: table.Name, stored: table.Name}
		owned := ownership{table: stored.tableKey()}
		switch {
		case table.PrimaryKeyName != "":
			s.claimIndexConstraintName(stored, primaryKeyKind, table.PrimaryKeyName, owned)
		case hasPrimaryKey([]*schemamodel.Database{base}, table):
			s.claimIndexConstraintName(stored, primaryKeyKind, pgname.PrimaryKey(table.Name, s.keyNameTaken(owner)), owned)
		}
		for _, constraint := range base.Constraints {
			kind, builds := keyKinds[strings.ToUpper(constraint.Type)]
			if builds && constraint.Name != "" && constraint.StructName == table.StructName {
				s.claimIndexConstraintName(stored, kind, constraint.Name, owned)
			}
		}
	}
}

// keyKinds names the model's constraint types that build an index.
var keyKinds = map[string]string{"PRIMARY KEY": primaryKeyKind, "UNIQUE": "unique constraint"}

// tableNameOf is the qualified name of the table base declares under
// structName, or empty.
func tableNameOf(base *schemamodel.Database, structName string) string {
	for _, table := range base.Tables {
		if table.StructName == structName {
			return table.QualifiedName()
		}
	}
	return ""
}

// followStoredNames checks the names statements declare against the names the
// document already holds and reports each name it cuts to notice. It runs
// before the conversion, which records only the stored names and could not
// tell a collision from a redeclaration, and refuses a collision that cutting
// causes there. A name the file declares again is returned as pending, for
// the caller to refuse once the conversion has run.
//
// The namespaces are PostgreSQL's catalog, measured on 15.19, for the
// dialects whose descriptor says their server cuts long names the way
// PostgreSQL's lexer does, PostgreSQL and YugabyteDB, which keep that catalog.
// On a dialect whose server cuts no names, the check follows only the tables'
// namespace the descriptor states ([descriptor.Identifiers.TableNamespace]),
// starts from nothing an earlier document declared, refuses a name a statement
// takes there, and skips a guarded statement the server skips
// ([storedNames.followShared]).
func (d *Document) followStoredNames(
	statements *ast.StatementList, dialect string, folding catalog.NameFolding, notice func(StoredName),
) (pending, err error) {
	d.nameFolding = folding
	if statements == nil || (!cutsNames(dialect) && !sharesTableNames(dialect) && !followsTriggers(dialect)) {
		return nil, nil
	}
	if d.names == nil || d.names.sourcePlatform != dialect {
		d.names = newStoredNames(dialect, folding)
		if !d.names.sharedOnly {
			d.names.seed(d.base)
		}
	}
	d.names.duplicate = nil
	d.names.checkCrossFile = d.checkCrossFile
	d.names.file++
	reported := len(d.names.cut)
	for _, statement := range statements.Statements {
		if _, err := d.names.follow(statement); err != nil {
			return nil, err
		}
	}
	if notice != nil {
		for _, name := range d.names.cut[reported:] {
			notice(name)
		}
	}
	return d.names.duplicate, nil
}

func (s *storedNames) sequenceOwner(name, owner string) {
	sequence := s.relation(name)
	relations := s.spaces[spaceKey(relationSpace, sequence.schema)]
	entry, ok := relations[sequence.stored]
	if !ok {
		return
	}
	entry.ownership = ownership{}
	if table, col, err := ownedByColumn(owner); err == nil {
		entry.ownership = ownership{table: s.relation(table).tableKey(), columns: []string{s.storedColumn(col)}}
	}
	relations[sequence.stored] = entry
}

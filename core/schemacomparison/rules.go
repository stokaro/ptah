// Package schemacomparison declares the rules a target gives the shared
// comparison of the common schema model, where the target's catalog reports a
// declaration in a form the shared comparison cannot read on its own. A target
// registers its rules with its runtime, and a comparison asks the runtime for
// the rules of the target it compares for. A target that registers none is
// compared by the shared rules alone.
package schemacomparison

import (
	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// Rules are one target's comparison rules. A nil member, and a false switch,
// leave the shared comparison's own rule for that area in place. The zero
// value is a target with no rules of its own.
type Rules struct {
	// Columns compares column definitions and reads a reported default.
	Columns Columns
	// ColumnService owns contextful column batches. It cannot coexist with Columns.
	ColumnService ColumnService
	// ColumnCollations reports that ColumnService answers [ColumnCollation]
	// for every column pair, apart from the type, so a comparison asks it and
	// records a changed collation as a change of its own. False asks no
	// collation, and a service that compares one compares it inside the type.
	ColumnCollations bool
	// Checks decides whether a declared CHECK and the held one are one
	// constraint.
	Checks Checks
	// Constraints compares settings the target keeps on table constraints.
	Constraints Constraints
	// Indexes compares index definitions.
	Indexes Indexes
	// IndexDefinitions compares whole index definitions, in place of the
	// shared comparison of an index's uniqueness and keys and of Indexes.
	IndexDefinitions IndexDefinitions
	// IndexPredicates reads the predicates of partial indexes.
	IndexPredicates IndexPredicates
	// ForeignKeyIndexes finds the indexes the server builds for foreign keys.
	ForeignKeyIndexes ForeignKeyIndexes
	// GeneratedExpressions reads the expressions of generated columns.
	GeneratedExpressions GeneratedExpressions
	// Views compares the queries of views and materialized views.
	Views Views
	// ViewQueries decides the queries of views and materialized views the
	// comparison pairs, in one batch, in place of Views and the shared
	// reading. A target registers one of the two.
	ViewQueries ViewQueries
	// Routines gives a routine the attributes the target applies where its
	// declaration states none.
	Routines Routines
	// Namespaces reports that a read of the target lists every schema of its
	// scope, so the comparison adds a schema the desired schema declares and
	// the read does not hold, as it does on a target whose dialect descriptor
	// states [ptah.run/core/platform/descriptor.Comparison.DeclaredSchemas].
	// A schema a read left undescribed is withheld, not added. False leaves
	// the descriptor's answer in place.
	Namespaces bool
	// SequenceStartIsNextValue reports that an inspected sequence's start is
	// the next value its counter will issue, rather than the START value used
	// to create it. A counter that has reached the declared start then keeps
	// the declaration satisfied.
	SequenceStartIsNextValue bool
	// Read gives the rules of a comparison with one read of the database, on a
	// target where an answer depends on more of the read than the pair a rule
	// compares. Nil leaves these rules in place for every read.
	Read ReadRules
}

// ReadRules binds the rules of one target to one read of its database.
type ReadRules interface {
	// RulesFor returns registered, the rules the target registered, with the
	// members that read current bound to it, and every other member as it is. A
	// comparison asks it once, before it compares an object, and uses the
	// answer in place of registered. It must not modify current.
	RulesFor(current *catalog.Database, registered Rules) Rules
}

// Columns compares the column definitions of one target, and reads back the
// defaults its catalog reports.
type Columns interface {
	// TypeChange returns how the type of current, which the catalog reports
	// as currentType, differs from the type desired declares, written as
	// "<current> -> <desired>", or "" when current holds the declared type.
	// It replaces the shared type comparison of a column that is no domain.
	TypeChange(desired schemamodel.Field, current catalog.Column, currentType string) string
	// DefaultChange returns how held, the default current holds, differs
	// from declared, the default desired declares, written as
	// "<held> -> <declared>", or "" when they are one default. Either side
	// may be empty. It replaces the shared default comparison.
	DefaultChange(desired schemamodel.Field, current catalog.Column, declared, held string) string
	// AlwaysNotNull reports whether the target creates a column declared as
	// desired NOT NULL whatever its declaration says about nullability.
	AlwaysNotNull(desired schemamodel.Field) bool
	// SequenceChanges returns how the start and the increment of the
	// sequence current draws its values from differ from what desired
	// declares, keyed by the attribute a declaration spells each with, or
	// nil when they agree. The shared comparison asks it on a target with
	// [ptah.run/core/platform/capability.SerialSequenceOptions] only.
	SequenceChanges(desired schemamodel.Field, current catalog.Column) map[string]string
	// DefaultValue returns the value a default the catalog reported was
	// written from, where the target stores every default as a typed value
	// and reports it as a literal, and false for a default that is no such
	// literal. A column read back into a declaration carries that value.
	DefaultValue(reported string) (value string, ok bool)
}

// Constraints compares settings an engine owns on its table constraints.
type Constraints interface {
	// OptionsChanged reports whether the declaration requires a rebuild of
	// the held constraint, beyond what their common definitions require.
	OptionsChanged(desired schemamodel.Constraint, current catalog.Constraint) bool
	// Rebuild carries the held settings a declaration leaves unspecified
	// into a rebuilt constraint on the same table.
	Rebuild(desired schemamodel.Constraint, current catalog.Constraint) schemamodel.Constraint
}

// Indexes compares the index definitions of one target.
type Indexes interface {
	// OptionsEqual reports whether current holds the index options desired
	// declares: its kind and the settings fixed when the index is built. A
	// target that registers it, and no [IndexDefinitions], has the whole
	// definition compared, its uniqueness, key parts and covered columns
	// included, and an index whose definition differs is dropped and built
	// again. A key the catalog could not read whole
	// ([catalog.Index.KeyPartsIncomplete]) is compared by the names it was
	// read with, in order. Where the target's table preparation states the
	// kind of the declared index
	// ([ptah.run/core/schemapreparation.Table.IndexMethods]), desired carries
	// that kind in Type in place of the type the source wrote. It must not
	// modify either index.
	OptionsEqual(desired schemamodel.Index, current catalog.Index) bool
	// RenameCarries reports whether an index renamed in place keeps a facet
	// of kind, so that the comparison may pair a dropped and an added index
	// as a rename. Without it, an index that carries any facet is dropped and
	// built again rather than renamed.
	RenameCarries(kind schemaext.Kind) bool
}

// UniqueKeyIndexes is an optional extension to Indexes for an engine that
// reports one unique key through both an index and an equivalent constraint.
type UniqueKeyIndexes interface {
	// NeedsIndexKeyParts reports whether the index has key parts that are
	// incomplete in the corresponding catalog constraint.
	NeedsIndexKeyParts(catalog.Index) bool
}

// IndexDefinitions compares the index definitions of a target whose index the
// shared comparison of uniqueness and keys cannot read, such as an index that
// has no uniqueness or whose key is a single expression.
type IndexDefinitions interface {
	// DefinitionChanged reports whether current, the index the catalog
	// reports under the name desired declares, has to be dropped and desired
	// built in its place. The shared comparison asks it after its own
	// comparison of the predicate, the NULLS DISTINCT setting and the covered
	// columns finds no difference, and compares nothing else of the
	// definition: not the uniqueness, not the keys and not
	// [Indexes.OptionsEqual]. desired carries the key expression a server
	// reported for its declaration, where one was asked, and in Type the kind
	// the target's table preparation states, as for [Indexes.OptionsEqual].
	// semantics are the identifier rules of the comparison. It must not modify
	// either index.
	DefinitionChanged(desired schemamodel.Index, current catalog.Index, semantics identifier.Semantics) bool
}

// IndexPredicates reads the predicate of a partial index on one target.
type IndexPredicates interface {
	// Spelling returns predicate, as a declaration or the catalog writes it,
	// without the decorations the target's catalog adds to a predicate it
	// stores, such as the quoting it puts around every name. The shared
	// comparison then compares the two sides as it compares CHECK
	// expressions, without case, spacing or redundant parentheses.
	Spelling(predicate string) string
}

// ForeignKeyIndexes finds the indexes the server of one target builds for its
// foreign keys. Such an index is the key's: no declaration names it, and a
// plan must not drop it while the key needs it.
type ForeignKeyIndexes interface {
	// BackingIndexes returns the indexes of current the server built for
	// key, a foreign key current reports, or none. The shared comparison asks
	// it on a target whose descriptor states
	// [ptah.run/core/platform/descriptor.Comparison.ForeignKeyBackingIndex],
	// and compares an index a declaration names as an index whatever it
	// answers. semantics are the identifier rules of the comparison. It must
	// not modify current.
	BackingIndexes(current *catalog.Database, key catalog.Constraint, semantics identifier.Semantics) []catalog.Index
}

// GeneratedExpressions reads the expression of a generated column on one
// target.
type GeneratedExpressions interface {
	// Spelling returns expression, the expression of a generated column as a
	// declaration or the catalog writes it, in the spelling every way of
	// writing one expression shares on the target. The shared comparison
	// removes surrounding space and redundant outer parentheses first, then
	// compares the two spellings, and a change it reports quotes them.
	Spelling(expression string) string
}

// Views compares view queries on one target.
type Views interface {
	// QueryEqual reports whether desired and current are one query on the
	// target. It replaces the shared comparison's reading of a view's or a
	// materialized view's query.
	QueryEqual(desired, current string) bool
}

// Routines states what a target applies to a routine whose declaration leaves
// an attribute out. The shared comparison reads an omitted attribute as the
// target's on both sides, so a declaration that leaves it out compares equal
// to the routine the catalog reports, and the declaration is still written as
// it was declared.
type Routines interface {
	// Defaults returns the values the target applies, as its reader reports
	// them. An empty value leaves the attribute as declared.
	Defaults() RoutineDefaults
}

// RoutineDefaults are the values a target applies to a routine that states
// none. It is itself a [Routines] that answers with its own values, which is
// what a target with fixed defaults registers.
type RoutineDefaults struct {
	// Language is the routine language, such as plpgsql or sql.
	Language string
	// Security is the security mode, DEFINER or INVOKER: whose rights the
	// routine runs with.
	Security string
}

// Defaults returns d.
func (d RoutineDefaults) Defaults() RoutineDefaults {
	return d
}

// Runtime selects the rules a registered target gives the comparison.
type Runtime interface {
	// ComparisonRules returns the rules of target, the zero Rules for a
	// target that registers none. An unregistered target is an error.
	ComparisonRules(target string) (Rules, error)
}

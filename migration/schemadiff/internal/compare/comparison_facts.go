package compare

import (
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/precedence"
	"ptah.run/internal/roundingrules"
)

// The tables below hold what each descriptor of the process registry states
// about comparing, for the helpers that read them once per column, index and
// key a comparison visits. platform.Lookup copies the whole descriptor on every
// call, which costs more than most of the decisions these helpers serve. A
// caller must not modify what a helper returns: the answers are shared.
var (
	comparisons = descriptortable.New(func(described descriptor.Dialect) descriptor.Comparison {
		return described.Comparison
	})
	roundingBuiltIns = descriptortable.New(func(described descriptor.Dialect) []string {
		return described.Rounding.BuiltIns
	})
	columnFacts = descriptortable.New(func(described descriptor.Dialect) descriptor.Columns {
		return described.Columns
	})
	foreignKeyNameRules = descriptortable.New(func(described descriptor.Dialect) descriptor.ForeignKeyNameRules {
		return described.ForeignKeyNameRules
	})
	constraintNamings = descriptortable.New(func(described descriptor.Dialect) descriptor.ConstraintNaming {
		return described.ConstraintNaming
	})
	checkNamings = descriptortable.New(func(described descriptor.Dialect) descriptor.CheckNaming {
		return described.CheckNaming
	})
	foreignKeyNamings = descriptortable.New(func(described descriptor.Dialect) descriptor.ForeignKeyNaming {
		return described.ForeignKeyNaming
	})
	secondKeyRefusals = descriptortable.New(func(described descriptor.Dialect) string {
		return described.SecondKeyRefusal
	})
	describedDialects = descriptortable.New(func(described descriptor.Dialect) bool {
		return described.Name != ""
	})
	qualifiedCollations = descriptortable.New(func(described descriptor.Dialect) bool {
		return described.Grammar.Columns.QualifiedCollations
	})
	niladicFunctions = descriptortable.New(func(described descriptor.Dialect) []string {
		return described.Grammar.Columns.NiladicFunctions
	})
	sequencePseudocolumns = descriptortable.New(func(described descriptor.Dialect) []string {
		return described.Grammar.Columns.SequencePseudocolumns
	})
	nextValueClause = descriptortable.New(func(described descriptor.Dialect) []string {
		return strings.Fields(described.Grammar.Columns.NextValueClause)
	})
	checkWordFolds               = descriptortable.New(checkWordFold)
	storedViewBodiesNameDatabase = descriptortable.New(func(described descriptor.Dialect) bool {
		return described.Schemas.StoredViewBodyNamesDatabase
	})
	externalRoutineLanguages = descriptortable.New(func(described descriptor.Dialect) []string {
		return described.Grammar.Routines.ExternalLanguages
	})
)

// storedViewBodyNamesDatabase reports whether dialect's server stores a view
// body with each relation of the view's own database qualified; see
// [descriptor.Schemas.StoredViewBodyNamesDatabase].
func storedViewBodyNamesDatabase(dialect string) bool {
	return storedViewBodiesNameDatabase.Get(dialect)
}

// checkWordFoldOf returns the words the CHECK comparison lowers on dialect, as
// a test, or nil where it lowers every letter; see [checkWordFold].
func checkWordFoldOf(dialect string) func(word string) bool {
	return checkWordFolds.Get(dialect)
}

// checkWordFold is nil, which lowers every letter of a CHECK condition, unless
// the dialect's names keep the case they are written in: its column names
// compare exactly, an unquoted name is recorded as written, and no lookup
// reaches a name in another case. There, a column `V` is another column from
// `v`, so only the words the dialect's operator precedence reads as keywords
// or literals are lowered ([precedence.Keyword]). Measured on ClickHouse 24.10
// and 26.10, the server prints `and`, `is null` and `like` in upper case and
// keeps `V`, `Length` and `toInt64` as written. A dialect that states no
// precedence cannot tell a keyword from a name, and lowers every letter.
func checkWordFold(described descriptor.Dialect) func(word string) bool {
	keepsCase := described.Identifiers.ColumnNames == string(identifier.ComparisonExact) &&
		described.Names.Unquoted == "" && described.Names.Lookup == ""
	scheme := described.Comparison.OperatorPrecedence
	if !keepsCase || scheme == "" {
		return nil
	}
	return func(word string) bool { return precedence.Keyword(scheme, word) }
}

// builtInsOf returns the names dialect's own types begin with, as its
// descriptor lists them ([descriptor.Rounding.BuiltIns]), or as the provider of
// an engine the registry does not describe declares them
// ([roundingrules.Lookup]), so a provider's engine tells its own types from a
// user's as a built-in engine does. Empty reads every name as the engine's own.
func builtInsOf(dialect string) []string {
	if describedDialects.Get(dialect) {
		return roundingBuiltIns.Get(dialect)
	}
	declared, _ := roundingrules.Lookup(dialect)
	return declared.BuiltIns
}

// comparisonOf returns what dialect's descriptor states about comparing a
// declaration with its catalog, folding the spelling as
// platform.NormalizeDialect does, and the zero value for a dialect the
// registry does not know.
func comparisonOf(dialect string) descriptor.Comparison {
	return comparisons.Get(dialect)
}

// columnFactsOf returns what dialect's descriptor states about how its server
// reads a column definition, and the zero value for a dialect the registry
// does not know.
func columnFactsOf(dialect string) descriptor.Columns {
	return columnFacts.Get(dialect)
}

// foreignKeyNameRulesOf returns the names dialect's server gives an unnamed
// foreign key beside the ones its ForeignKeyNaming gives, and the zero value
// for a dialect the registry does not know.
func foreignKeyNameRulesOf(dialect string) descriptor.ForeignKeyNameRules {
	return foreignKeyNameRules.Get(dialect)
}

// constraintNamingOf returns how dialect's server names a constraint a schema
// leaves unnamed, and the zero value for a dialect the registry does not know.
func constraintNamingOf(dialect string) descriptor.ConstraintNaming {
	return constraintNamings.Get(dialect)
}

// checkNamingOf returns how dialect's server names a CHECK a schema leaves
// unnamed, and the zero value for a dialect the registry does not know or
// that names it as its other constraints ([constraintNamingOf]).
func checkNamingOf(dialect string) descriptor.CheckNaming {
	return checkNamings.Get(dialect)
}

// foreignKeyNamingOf returns how dialect's server names an unnamed foreign key,
// and the zero value for a dialect the registry does not know.
func foreignKeyNamingOf(dialect string) descriptor.ForeignKeyNaming {
	return foreignKeyNamings.Get(dialect)
}

// isDescribed reports whether the process registry describes dialect.
func isDescribed(dialect string) bool {
	return describedDialects.Get(dialect)
}

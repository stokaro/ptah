// Package oraclecomparison holds the rules Oracle gives the shared schema
// comparison ([schemacomparison.Rules]): how an index definition reads on
// Oracle. The built-in runtime registers them on its Oracle target, so the
// shared comparison holds no Oracle knowledge of its own.
package oraclecomparison

import (
	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/storedexpr"
)

// Rules returns Oracle's comparison rules.
func Rules() schemacomparison.Rules {
	return schemacomparison.Rules{IndexDefinitions: IndexDefinitions{}}
}

// IndexDefinitions compares Oracle index definitions: the uniqueness, and each
// key's column or expression and its direction, in order. Oracle changes none
// of them in place, so a changed definition is a DROP INDEX and a CREATE INDEX.
//
// Oracle stores a rewrite of an expression rather than its text, and spells some
// keys over a column as an expression too, so a key is a change only where the
// two spellings prove it ([storedexpr.CompareKey]). An index whose keys prove
// nothing is kept, because a plan that replaced it would replace it again on
// every run, and the shared comparison names it in
// [ptah.run/core/difftypes.SchemaDiff.UndecidedExpressions].
type IndexDefinitions struct{}

// DefinitionChanged reports whether current has another uniqueness or other
// keys than desired declares.
func (IndexDefinitions) DefinitionChanged(desired schemamodel.Index, current catalog.Index, _ identifier.Semantics) bool {
	declared, held := storedexpr.DeclaredKeys(desired, platform.Oracle), storedexpr.HeldKeys(current)
	return desired.Unique != current.IsUnique || len(declared) != len(held) ||
		storedexpr.CompareKeys(declared, held, platform.Oracle) == storedexpr.Different
}

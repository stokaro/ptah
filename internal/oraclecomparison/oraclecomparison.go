// Package oraclecomparison holds the rules Oracle gives the shared schema
// comparison ([schemacomparison.Rules]): how an index definition reads on
// Oracle. The built-in runtime registers them on its Oracle target, so the
// shared comparison holds no Oracle knowledge of its own.
package oraclecomparison

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexkey"
	"ptah.run/internal/sqlident"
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
// Oracle stores a rewrite of an expression rather than its text, so an
// expression is a change only where the two texts prove it
// ([storedexpr.Compare]). An index whose texts prove nothing is kept, because a
// plan that replaced it would replace it again on every run, and the shared
// comparison names it in
// [ptah.run/core/difftypes.SchemaDiff.UndecidedExpressions].
type IndexDefinitions struct{}

// DefinitionChanged reports whether current has another uniqueness or other
// keys than desired declares.
func (IndexDefinitions) DefinitionChanged(desired schemamodel.Index, current catalog.Index, semantics identifier.Semantics) bool {
	if desired.Unique != current.IsUnique {
		return true
	}
	declared, reported := declaredKeys(desired), reportedKeys(current)
	if len(declared) != len(reported) {
		return true
	}
	for position, key := range declared {
		held := reported[position]
		if reducedTo(key, held) {
			continue
		}
		if key.desc != held.desc || (key.expression == "") != (held.expression == "") ||
			semantics.ColumnIdentityKey(key.column) != semantics.ColumnIdentityKey(held.column) ||
			key.expression != "" && storedexpr.Compare(key.expression, held.expression, platform.Oracle) == storedexpr.Different {
			return true
		}
	}
	return false
}

// reducedTo reports a declared CASE the server may have reduced to the column
// the catalog holds: Oracle stores `CASE WHEN 1 = 1 THEN a END` as "A", and a
// descending key that is "A" reads as one over the column.
func reducedTo(declared, held key) bool {
	return declared.desc && held.desc && held.expression == "" &&
		strings.HasPrefix(strings.ToUpper(strings.TrimSpace(declared.expression)), "CASE") &&
		storedexpr.Compare(declared.expression, sqlident.Quote(platform.Oracle, sqlident.UnquoteDoubleQuoted(held.column)), platform.Oracle) != storedexpr.Different
}

// key is one key of an index: a column or an expression, and its direction.
type key struct {
	column, expression string
	desc               bool
}

func declaredKeys(index schemamodel.Index) []key {
	if len(index.Parts) == 0 {
		return columnKeys(index.Fields)
	}
	keys := make([]key, len(index.Parts))
	for position, part := range index.Parts {
		column, expression := part.Name, part.Expr
		if name, ok := columnOf(expression); ok {
			column, expression = name, ""
		}
		keys[position] = keyOver(column, expression, part.Desc)
	}
	return keys
}

// columnOf names the column a declared expression is, where it is one and
// nothing else, as in the `"A"` an HCL file may hold for a key of the column.
func columnOf(expression string) (name string, ok bool) {
	keys, suffixed, ok := indexkey.Read(expression, platform.Oracle)
	if !ok || suffixed || len(keys) != 1 || keys[0].Column == "" {
		return "", false
	}
	if quoted := keys[0].Column; strings.HasPrefix(quoted, `"`) {
		return sqlident.CatalogName(platform.Oracle, sqlident.UnquoteDoubleQuoted(quoted)), true
	}
	return sqlident.UnquotedName(platform.Oracle, keys[0].Column), true
}

func reportedKeys(index catalog.Index) []key {
	if len(index.Parts) == 0 {
		return columnKeys(index.Columns)
	}
	keys := make([]key, len(index.Parts))
	for position, part := range index.Parts {
		keys[position] = keyOver(part.Name, part.Expr, part.Desc)
	}
	return keys
}

func columnKeys(columns []string) []key {
	keys := make([]key, len(columns))
	for position, column := range columns {
		keys[position] = key{column: column}
	}
	return keys
}

// keyOver is the key over expression, or over the column name where there is
// no expression.
func keyOver(name, expression string, desc bool) key {
	if expression == "" {
		return key{column: name, desc: desc}
	}
	return key{expression: expression, desc: desc}
}

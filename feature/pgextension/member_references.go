package pgextension

import (
	"slices"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/pgtypename"
	"ptah.run/sqlsyntax/pgsyntax"
)

// UsesMembers returns a predicate shared by desired objects and objects
// a drop policy can retain. A qualified reference needs the installation
// in that schema. Literal text in an expression cannot call a function.
func UsesMembers(refs schemaext.DeclarationReferences, columns []schemaext.DeclaredColumn) func(*ObservedExtension) bool {
	members := make(map[string][]string)
	for _, column := range columns {
		recordType(members, column.Type)
	}
	for _, typ := range refs.Types {
		recordType(members, typ)
	}
	for _, operator := range refs.OperatorClasses {
		recordType(members, operator)
	}
	for _, expr := range refs.Expressions {
		recordCalls(members, expr)
	}
	return func(extension *ObservedExtension) bool {
		for _, member := range extension.Provides {
			if slices.ContainsFunc(members[member], func(schema string) bool {
				return schema == "" || extension.Schema == "" || schema == extension.Schema
			}) {
				return true
			}
		}
		return false
	}
}

// ExtensionDependency reports whether retained references need this
// installation and which extensions it needs in turn.
func (v *Change) ExtensionDependency(refs schemaext.DeclarationReferences) (used bool, prerequisites []string) {
	if v == nil || v.Before == nil || v.After != nil {
		return false, nil
	}
	return UsesMembers(refs, nil)(v.Before), slices.Clone(v.Before.Requires)
}

func recordType(used map[string][]string, typ string) {
	if ref, ok := pgtypename.Parse(typ); ok {
		used[ref.Name] = append(used[ref.Name], ref.Schema)
	}
}

func recordCalls(used map[string][]string, expr string) {
	tokens, err := pgsyntax.Scan(expr, pgsyntax.Options{})
	if err != nil {
		return
	}
	var schema, name string
	for i, token := range tokens {
		switch token.Kind {
		case pgsyntax.Whitespace, pgsyntax.LineComment, pgsyntax.BlockComment:
			continue
		case pgsyntax.Word, pgsyntax.QuotedIdentifier:
			if name != "" {
				schema = ""
			}
			if token.Kind == pgsyntax.QuotedIdentifier {
				name, _, _ = pgsyntax.Value(expr, tokens, i, pgsyntax.Options{})
			} else {
				name = identifier.ComparisonASCIIInsensitive.IdentityKey(token.Text(expr))
			}
		default:
			if token.Text(expr) == "." {
				schema, name = name, ""
				continue
			}
			if token.Text(expr) == "(" && name != "" {
				used[name] = append(used[name], schema)
			}
			schema, name = "", ""
		}
	}
}

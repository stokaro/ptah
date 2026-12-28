package extensioncompare

import (
	"slices"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/pgtypeext"
	"ptah.run/internal/pgtypename"
	"ptah.run/sqlsyntax/pgsyntax"
)

// resolveReferences matches declarations to what each installed extension
// actually supplies. A qualified reference can only keep the installation
// in the named schema. Defaults contribute function calls, never literals.
func (s comparisonScope) resolveReferences(pairs []pair) {
	refs := s.request.References
	members := make(map[string]extensionNeed)
	for _, column := range s.request.DeclaredColumns {
		recordType(members, column.Type)
	}
	for _, typ := range refs.Types {
		recordType(members, typ)
		if name, schema, ok := pgtypeext.ExtensionFor(typ); ok {
			s.needed[name] = append(s.needed[name], schema)
		}
	}
	for _, operator := range refs.OperatorClasses {
		recordType(members, operator)
	}
	for _, expr := range refs.Expressions {
		recordCalls(members, expr)
	}
	dependencies := make(map[string][]string)
	var kept []string
	for _, p := range pairs {
		name := pgextension.Name(p.ref)
		if p.desired != nil {
			kept = append(kept, name)
			if p.observed == nil {
				s.resolveVersion(name, p.desired)
				dependencies[name] = p.desired.Requires
			}
		}
		if p.observed == nil {
			continue
		}
		dependencies[name] = p.observed.Requires
		for _, member := range p.observed.Provides {
			if members[member].holds(p.observed.Schema) {
				s.needed[name] = append(s.needed[name], p.observed.Schema)
				break
			}
		}
		if s.needed[name].holds(p.observed.Schema) || s.excluded[name] {
			kept = append(kept, name)
		}
	}
	// A surviving extension still needs its prerequisites even when the
	// declaration mentions only the objects the dependent supplies.
	seen := make(map[string]bool)
	for len(kept) > 0 {
		name := kept[0]
		kept = kept[1:]
		if seen[name] {
			continue
		}
		seen[name] = true
		for _, required := range dependencies[name] {
			s.needed[required] = extensionNeed{""}
			kept = append(kept, required)
		}
	}
}

func recordType(used map[string]extensionNeed, typ string) {
	if ref, ok := pgtypename.Parse(typ); ok {
		used[ref.Name] = append(used[ref.Name], ref.Schema)
	}
}

func recordCalls(used map[string]extensionNeed, expr string) {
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

func (s comparisonScope) resolveVersion(name string, declared *pgextension.DesiredExtension) {
	version := strings.TrimSpace(declared.Version)
	for _, entry := range s.request.References.ExtensionRequirements {

		if entry.Name == name && (version == entry.Version || version == "" && entry.Default) {
			declared.Requires = append(declared.Requires, entry.Required)
		}
	}
	slices.Sort(declared.Requires)
	declared.Requires = slices.Compact(declared.Requires)

}

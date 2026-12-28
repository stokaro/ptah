package extensioncompare

import (
	"slices"
	"strings"

	"ptah.run/feature/pgextension"
	"ptah.run/internal/pgtypeext"
)

// resolveReferences matches declarations to what each installed extension
// actually supplies. A qualified reference can only keep the installation
// in the named schema. Defaults contribute function calls, never literals.
func (s comparisonScope) resolveReferences(pairs []pair) {
	refs := s.request.References
	uses := pgextension.UsesMembers(refs, s.request.DeclaredColumns)
	for _, typ := range refs.Types {
		if name, schema, ok := pgtypeext.ExtensionFor(typ); ok {
			s.needed[name] = append(s.needed[name], schema)
		}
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
		if uses(p.observed) {
			s.needed[name] = append(s.needed[name], p.observed.Schema)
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

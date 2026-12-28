package compare

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/tableref"
)

// InTargetScope keeps a live object if any declaration of its identity
// includes the target. An object absent from every declaration stays
// visible too, so comparison can plan its removal.
func InTargetScope(current *catalog.Database, all *schemamodel.Database, target schemaext.TargetSelection, names identifier.Semantics) catalog.Database {
	filtered := *current
	dialect := target.Name()
	type routine struct {
		identity  objectIdentity
		arguments string
	}
	routines := make(omissions[routine])
	for _, fn := range all.Functions {
		key := newQualifiedObjectIdentity(routineIdentityKind(fn.Kind), qualifiedRoutineIdentityKey(fn.Name, dialect), names)
		routines.record(routine{key, routineargs.Signature(fn.Parameters)}, target.Includes(fn.Dialects))
	}
	filtered.Functions = outside(current.Functions, func(fn catalog.Function) bool {
		key := newObjectIdentity(routineIdentityKind(fn.Kind), fn.Schema, routineIdentityKey(fn.Name, dialect), names)
		return routines[routine{key, routineargs.Signature(fn.Signature())}]
	})
	type trigger struct {
		table tableIdentity
		name  string
	}
	triggers := make(omissions[trigger])
	for _, v := range all.Triggers {
		triggers.record(trigger{newQualifiedTableIdentity(v.Table, names), names.TableIdentityKey(v.Name)}, target.Includes(v.Dialects))
	}
	filtered.Triggers = outside(current.Triggers, func(v catalog.Trigger) bool {
		return triggers[trigger{newQualifiedTableIdentity(v.QualifiedTable(), names), names.TableIdentityKey(v.Name)}]
	})
	roles := make(omissions[string])
	for _, role := range all.Roles {
		roles.record(roleKey(role.Name, names), target.Includes(role.Dialects))
	}
	filtered.Roles = outside(current.Roles, func(role catalog.Role) bool { return roles[roleKey(role.Name, names)] })

	// Rebuilding a view can remove even grants outside the comparison.
	// Keep those rows available to the planner for restoration.
	grants := make(omissions[grantIdentity])
	for _, g := range all.Grants {
		for _, ref := range grantRefsFromGenerated(g) {
			grants.record(newGrantIdentity(ref, names), target.Includes(g.Dialects))
		}
	}
	for _, g := range all.RevokedGrants {
		if target.Includes(g.Dialects) {
			for _, ref := range grantRefsFromGenerated(g) {
				delete(grants, newGrantIdentity(ref, names))
			}
		}
	}
	var ignored []catalog.Grant
	filtered.Grants = outside(current.Grants, func(g catalog.Grant) bool {
		if !grants[newGrantIdentity(grantRefFromDatabase(g), names)] {
			return false
		}
		ignored = append(ignored, g)
		return true
	})
	if len(ignored) > 0 {
		filtered.OutOfScope.Grants = slices.Concat(current.OutOfScope.Grants, ignored)
	}

	filtered.Views = filterNamed(all.Views, current.Views, target, names,
		func(v schemamodel.View) (string, []string) { return v.Name, v.Dialects },
		func(v catalog.View) (string, string) { return v.Schema, v.Name })
	filtered.MatViews = filterNamed(all.MaterializedViews, current.MatViews, target, names,
		func(v schemamodel.MaterializedView) (string, []string) { return v.Name, v.Dialects },
		func(v catalog.MaterializedView) (string, string) { return v.Schema, v.Name })
	filtered.Sequences = filterNamed(all.Sequences, current.Sequences, target, names,
		func(v schemamodel.Sequence) (string, []string) { return v.QualifiedName(), v.Dialects },
		func(v catalog.Sequence) (string, string) { return v.Schema, v.Name })
	return filtered
}

type omissions[K comparable] map[K]bool

func (m omissions[K]) record(key K, included bool) {
	if _, seen := m[key]; !seen || included {
		m[key] = !included
	}
}

func outside[T any](items []T, omitted func(T) bool) []T {
	var kept []T
	for i, item := range items {
		if omitted(item) {
			if kept == nil {
				kept = make([]T, i, len(items))
				copy(kept, items)
			}
		} else if kept != nil {
			kept = append(kept, item)
		}
	}
	if kept == nil {
		return items
	}
	return slices.Clip(kept)
}

// A blank catalog schema means the connection's own schema. Retain
// schema-qualified identities whenever the reader supplied a schema.
func filterNamed[D, C any](declared []D, held []C, target schemaext.TargetSelection, names identifier.Semantics, declaration func(D) (string, []string), observed func(C) (string, string)) []C {
	qualified := make(omissions[tableIdentity])
	bare := make(omissions[string])
	unqualified := make(omissions[string])
	for _, value := range declared {
		name, dialects := declaration(value)
		qualified.record(newQualifiedTableIdentity(name, names), target.Includes(dialects))
		ref, ok := tableref.Parse(name)
		if ok {
			bare.record(names.TableIdentityKey(ref.Name), target.Includes(dialects))
			if !ref.Qualified {
				unqualified.record(names.TableIdentityKey(ref.Name), target.Includes(dialects))
			}
		}
	}
	return outside(held, func(v C) bool {
		schema, name := observed(v)
		if schema == "" {
			return bare[names.TableIdentityKey(name)]
		}
		if omitted, found := qualified[newTableIdentity(schema, name, names)]; found {
			return omitted
		}
		return names.DefaultSchema == "" && unqualified[names.TableIdentityKey(name)]
	})
}

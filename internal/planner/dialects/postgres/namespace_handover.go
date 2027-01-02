package postgres

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/deporder"
)

type namespaceObject struct {
	space, kind, name, arguments string
}

type namespaceKey struct{ space, name, arguments string }

func (o namespaceObject) key(semantics identifier.Semantics) namespaceKey {
	return namespaceKey{o.space, semantics.QualifiedTableIdentityKey(o.name), o.arguments}
}

// releaseNamespaceNames advances the old object of a different kind whose
// name the plan takes. The drop is RESTRICT so it cannot remove another
// object through a dependency the plan did not identify.
func releaseNamespaceNames(nodes []ast.Node, diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics) ([]ast.Node, error) {
	type creation struct {
		position int
		object   namespaceObject
	}
	created := make(map[namespaceKey]creation)
	moved := make(map[int]bool)
	before := make(map[int][]ast.Node)
	for at, node := range nodes {
		if object := namespaceCreation(node); object.name != "" {
			created[object.key(semantics)] = creation{position: at, object: object}
			continue
		}
		objects, restrict := namespaceRemoval(node)
		for _, old := range objects {
			creation, found := created[old.key(semantics)]
			if !found || creation.object.kind == old.kind {
				continue
			}
			if len(objects) != 1 || namesakeHasReader(diff, old, dialect, semantics) || hasNamesakeRevoke(nodes[creation.position:at], old, semantics) {
				return nil, fmt.Errorf("%w: cannot release %s %s ahead of creating %s %s while the old object has dependent operations; make the change in two migrations",
					ptaherr.ErrUnsupportedFeature, old.kind, old.name, creation.object.kind, creation.object.name)
			}
			before[creation.position] = append(before[creation.position], restrict)
			moved[at] = true
		}
	}
	if len(moved) == 0 {
		return nodes, nil
	}
	result := make([]ast.Node, 0, len(nodes))
	for at, node := range nodes {
		result = append(result, before[at]...)
		if !moved[at] {
			result = append(result, node)
		}
	}
	return result, nil
}

func namesakeHasReader(diff *difftypes.SchemaDiff, old namespaceObject, dialect string, semantics identifier.Semantics) bool {
	same := func(name string) bool {
		return semantics.QualifiedTableIdentityKey(name) == semantics.QualifiedTableIdentityKey(old.name)
	}
	switch old.space {
	case "routine":
		for caller, dependencies := range diff.DeclaredFunctions.Dependencies {
			if !same(caller) && slices.ContainsFunc(dependencies, same) {
				return true
			}
		}
		if viewNamesakeHasReader(diff, same, func(query string) bool { return deporder.ReferencesRelation(query, old.name, semantics) }, semantics) {
			return true
		}
		return slices.ContainsFunc(diff.DeclaredTriggers, func(trigger schemamodel.Trigger) bool { return same(trigger.ExecuteFunction) })
	case "relation":
		return relationNamesakeHasReader(diff, old, dialect, semantics, same)
	default:
		return false
	}
}

func relationNamesakeHasReader(diff *difftypes.SchemaDiff, old namespaceObject, dialect string, semantics identifier.Semantics, same func(string) bool) bool {
	if old.kind == "index" {
		return false
	}
	return viewNamesakeHasReader(diff, same, func(query string) bool { return deporder.QueryReadsRelation(query, old.name, dialect, semantics) }, semantics) ||
		old.kind == "table" && (tableDropRelies(diff, old.name, nil, nil) ||
			slices.ContainsFunc(diff.DeclaredForeignKeys, func(key difftypes.ForeignKeyDeclaration) bool {
				return !same(key.TableName) && same(key.ForeignTable)
			}))
}

// viewNamesakeHasReader reports whether a view or a materialized view the plan
// keeps or removes reads the object same names. A view the plan adds reads the new
// object.
func viewNamesakeHasReader(diff *difftypes.SchemaDiff, same, named func(string) bool, semantics identifier.Semantics) bool {
	newViews := make(map[string]bool)
	for _, name := range append(diff.ViewsAdded.Names(), diff.MaterializedViewsAdded.Names()...) {
		newViews[semantics.QualifiedTableIdentityKey(name)] = true
	}
	reads := func(view, query string, dependencies []string) bool {
		return !same(view) && !newViews[semantics.QualifiedTableIdentityKey(view)] &&
			(slices.ContainsFunc(dependencies, same) || named(query))
	}
	for _, view := range diff.DeclaredViewLikes.Views {
		if reads(view.Name, view.Body, view.DependsOn) {
			return true
		}
	}
	for _, view := range diff.DeclaredViewLikes.MaterializedViews {
		if reads(view.Name, view.Body, view.DependsOn) {
			return true
		}
	}
	for _, view := range removedViewLikes(diff) {
		if reads(view.Name, view.Body, view.DependsOn) {
			return true
		}
	}
	return false
}

func hasNamesakeRevoke(nodes []ast.Node, old namespaceObject, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(nodes, func(node ast.Node) bool {
		revoke, ok := node.(*ast.RevokePrivilegeNode)
		return ok && old.key(semantics).name == semantics.QualifiedTableIdentityKey(revoke.ObjectName)
	})
}

package postgres

import (
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgaggregate"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/tableref"
)

func namespaceCreation(node ast.Node) namespaceObject {
	switch node := node.(type) {
	case *ast.CreateTableNode:
		return namespaceObject{space: "relation", kind: "table", name: node.Name}
	case *ast.CreateViewNode:
		return namespaceObject{space: "relation", kind: "view", name: node.Name}
	case *ast.CreateMaterializedViewNode:
		return namespaceObject{space: "relation", kind: "materialized view", name: node.Name}
	case *ast.CreateSequenceNode:
		return namespaceObject{space: "relation", kind: "sequence", name: tableref.Canonical(node.Schema, node.Name)}
	case *ast.IndexNode:
		return namespaceObject{space: "relation", kind: "index", name: indexNamespaceName(node.Name, node.Table)}
	case *ast.CreateFunctionNode:
		return routineNamespace(node.Kind, node.Name, node.Parameters)
	case *ast.EnumNode:
		return namespaceObject{space: "type", kind: "enum", name: node.Name}
	case *ast.ExtensionStatement:
		return namespaceTypeCreation(node.Payload)
	default:
		return namespaceObject{}
	}
}

func namespaceTypeCreation(payload ast.ExtensionPayload) namespaceObject {
	switch operation := payload.(type) {
	case *pgtype.CreateDomain:
		return namespaceObject{space: "type", kind: "domain", name: operation.Target.QualifiedName()}
	case *pgtype.CreateComposite:
		return namespaceObject{space: "type", kind: "composite type", name: operation.Target.QualifiedName()}
	case *pgtype.CreateRange:
		return namespaceObject{space: "type", kind: "range type", name: operation.Target.QualifiedName()}
	case *pgaggregate.Operation:
		if operation.Action == pgaggregate.Create {
			return aggregateNamespace(operation)
		}
		return namespaceObject{}
	default:
		return namespaceObject{}
	}
}

func namespaceRemoval(node ast.Node) ([]namespaceObject, ast.Node) {
	switch node := node.(type) {
	case *ast.DropTableNode:
		var objects []namespaceObject
		for _, name := range node.TableNames() {
			objects = append(objects, namespaceObject{space: "relation", kind: "table", name: name})
		}
		restricted := *node
		restricted.Cascade = false
		return objects, &restricted
	case *ast.DropViewNode:
		restricted := *node
		restricted.Cascade = false
		return []namespaceObject{{space: "relation", kind: "view", name: node.Name}}, &restricted
	case *ast.DropMaterializedViewNode:
		restricted := *node
		restricted.Cascade = false
		return []namespaceObject{{space: "relation", kind: "materialized view", name: node.Name}}, &restricted
	case *ast.DropSequenceNode:
		restricted := *node
		restricted.Cascade = false
		return []namespaceObject{{space: "relation", kind: "sequence", name: tableref.Canonical(node.Schema, node.Name)}}, &restricted
	case *ast.DropIndexNode:
		restricted := *node
		restricted.Cascade = false
		return []namespaceObject{{space: "relation", kind: "index", name: indexNamespaceName(node.Name, node.Table)}}, &restricted
	case *ast.DropTypeNode:
		restricted := *node
		restricted.Cascade = false
		return []namespaceObject{{space: "type", kind: "enum", name: node.Name}}, &restricted
	case *ast.DropFunctionNode:
		return routineNamespaceRemoval(node)
	case *ast.ExtensionStatement:
		return namespaceTypeRemoval(node)
	default:
		return nil, nil
	}
}

// aggregateNamespace is an aggregate among the routines, whose names and argument
// types are one namespace.
func aggregateNamespace(operation *pgaggregate.Operation) namespaceObject {
	return namespaceObject{space: "routine", kind: "aggregate", name: tableref.CanonicalExact(operation.Schema, operation.Name),
		arguments: routineargs.InputTypes(schemaext.DefinedRoutine{ID: operation.Subject()}.Arguments())}
}

func namespaceTypeRemoval(node *ast.ExtensionStatement) ([]namespaceObject, ast.Node) {
	if operation, ok := node.Payload.(*pgaggregate.Operation); ok && operation.Action == pgaggregate.Drop {
		return []namespaceObject{aggregateNamespace(operation)}, node
	}
	drop, ok := node.Payload.(*pgtype.Drop)
	if !ok || drop.Rebuild {
		return nil, nil
	}
	kinds := map[schemaext.Kind]string{pgtype.DomainKind: "domain", pgtype.CompositeKind: "composite type", pgtype.RangeKind: "range type"}
	restricted, operation := *node, *drop
	operation.Cascade = false
	restricted.Payload = &operation
	return []namespaceObject{{space: "type", kind: kinds[drop.Target.Kind], name: drop.Target.QualifiedName()}}, &restricted
}

func routineNamespaceRemoval(node *ast.DropFunctionNode) ([]namespaceObject, ast.Node) {
	var objects []namespaceObject
	for _, target := range node.Targets() {
		if target.Parameters != nil {
			objects = append(objects, routineNamespace(node.Kind, target.Name, *target.Parameters))
		}
	}
	restricted := *node
	restricted.Cascade = false
	return objects, &restricted
}

func routineNamespace(kind, name, arguments string) namespaceObject {
	kind = strings.ToLower(strings.TrimSpace(kind))
	if kind != "procedure" {
		kind = "function"
	}
	return namespaceObject{space: "routine", kind: kind, name: name, arguments: routineargs.InputTypes(arguments)}
}

func indexNamespaceName(name, table string) string {
	if ref, ok := tableref.Parse(table); ok && ref.Qualified {
		return tableref.Canonical(ref.Schema, name)
	}
	return name
}

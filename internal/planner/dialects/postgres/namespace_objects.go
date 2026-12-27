package postgres

import (
	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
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
		return routineNamespace(node.IsProcedure(), node.Name, node.Parameters)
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
		copy := *node
		copy.Cascade = false
		return objects, &copy
	case *ast.DropViewNode:
		copy := *node
		copy.Cascade = false
		return []namespaceObject{{space: "relation", kind: "view", name: node.Name}}, &copy
	case *ast.DropMaterializedViewNode:
		copy := *node
		copy.Cascade = false
		return []namespaceObject{{space: "relation", kind: "materialized view", name: node.Name}}, &copy
	case *ast.DropSequenceNode:
		copy := *node
		copy.Cascade = false
		return []namespaceObject{{space: "relation", kind: "sequence", name: tableref.Canonical(node.Schema, node.Name)}}, &copy
	case *ast.DropIndexNode:
		copy := *node
		copy.Cascade = false
		return []namespaceObject{{space: "relation", kind: "index", name: indexNamespaceName(node.Name, node.Table)}}, &copy
	case *ast.DropTypeNode:
		copy := *node
		copy.Cascade = false
		return []namespaceObject{{space: "type", kind: "enum", name: node.Name}}, &copy
	case *ast.DropFunctionNode:
		return routineNamespaceRemoval(node)
	case *ast.ExtensionStatement:
		return namespaceTypeRemoval(node)
	default:
		return nil, nil
	}
}

func namespaceTypeRemoval(node *ast.ExtensionStatement) ([]namespaceObject, ast.Node) {
	drop, ok := node.Payload.(*pgtype.Drop)
	if !ok || drop.Rebuild {
		return nil, nil
	}
	kinds := map[schemaext.Kind]string{pgtype.DomainKind: "domain", pgtype.CompositeKind: "composite type", pgtype.RangeKind: "range type"}
	copy, operation := *node, *drop
	operation.Cascade = false
	copy.Payload = &operation
	return []namespaceObject{{space: "type", kind: kinds[drop.Target.Kind], name: drop.Target.QualifiedName()}}, &copy
}

func routineNamespaceRemoval(node *ast.DropFunctionNode) ([]namespaceObject, ast.Node) {
	var objects []namespaceObject
	for _, target := range node.Targets() {
		if target.Parameters != nil {
			objects = append(objects, routineNamespace(node.IsProcedure(), target.Name, *target.Parameters))
		}
	}
	copy := *node
	copy.Cascade = false
	return objects, &copy
}

func routineNamespace(procedure bool, name, arguments string) namespaceObject {
	kind := "function"
	if procedure {
		kind = "procedure"
	}
	return namespaceObject{space: "routine", kind: kind, name: name, arguments: routineargs.InputTypes(arguments)}
}

func indexNamespaceName(name, table string) string {
	if ref, ok := tableref.Parse(table); ok && ref.Qualified {
		return tableref.Canonical(ref.Schema, name)
	}
	return name
}

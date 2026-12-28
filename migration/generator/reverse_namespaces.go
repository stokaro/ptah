package generator

import (
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
)

// A planner may create a namespace for a table even when the schema did
// not declare the namespace itself. Only an unconditional creation proves
// the up migration owns it. A guarded creation can reuse an existing one.
func reverseCreatedSchemas(forward, reverse *difftypes.SchemaDiff, nodes []ast.Node, dialect string) {
	semantics := forward.EffectiveIdentifierSemantics(dialect)
	seen := map[string]bool{semantics.TableIdentityKey(semantics.DefaultSchema): true}
	for _, name := range forward.HeldSchemas {
		seen[semantics.TableIdentityKey(name)] = true
	}
	for _, name := range reverse.SchemasRemoved {
		seen[semantics.TableIdentityKey(name)] = true
	}
	for _, node := range nodes {
		created, ok := node.(*ast.CreateSchemaNode)
		if !ok || created.IfNotExists {
			continue
		}
		key := semantics.TableIdentityKey(created.Name)
		if !seen[key] {
			seen[key] = true
			reverse.SchemasRemoved = append(reverse.SchemasRemoved, created.Name)
			reverse.HeldSchemas = append(reverse.HeldSchemas, created.Name)
		}
	}
}

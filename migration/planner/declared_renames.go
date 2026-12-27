package planner

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/tableref"
)

// declaredRenames plans the name changes separately from the dialect's
// structural changes. Those changes address the names the forward renames
// establish, in either direction.
func declaredRenames(diff *difftypes.SchemaDiff, dialect string, opts planext.Options) (renamePlan, error) {
	result := renamePlan{ordinary: diff}
	if diff == nil || len(diff.Renames) == 0 {
		return result, nil
	}
	described, _ := platform.Lookup(dialect)
	semantics := diff.EffectiveIdentifierSemantics(dialect)
	caps := opts.CapabilitiesFor(dialect)
	result.after = diff.RenamesAfterChanges
	result.nodes = make([]ast.Node, 0, len(diff.Renames))
	for _, change := range diff.Renames {
		node, err := declaredRename(change, semantics, described.Schemas.Selection, caps)
		if err != nil {
			return renamePlan{}, err
		}
		result.nodes = append(result.nodes, node)
	}

	ordinary := *diff
	ordinary.Renames = nil
	ordinary.RenamesAfterChanges = false
	result.ordinary = &ordinary
	return result, nil
}

type renamePlan struct {
	ordinary *difftypes.SchemaDiff
	nodes    []ast.Node
	after    bool
}

func (r renamePlan) placeAround(nodes []ast.Node) []ast.Node {
	if len(r.nodes) == 0 {
		return nodes
	}
	if r.after {
		return slices.Concat(nodes, r.nodes)
	}
	return slices.Concat(r.nodes, nodes)
}

func declaredRename(
	change difftypes.DeclaredRename,
	semantics identifier.Semantics,
	scope descriptor.SchemaSelection,
	caps capability.Capabilities,
) (*ast.AlterTableNode, error) {
	if change.From == "" || change.To == "" || change.From == change.To {
		return nil, fmt.Errorf("%w: invalid declared rename from %q to %q", ptaherr.ErrInvalidSchemaDiff, change.From, change.To)
	}
	if change.Table == "" {
		return declaredTableRename(change, semantics, scope, caps)
	}
	if _, ok := tableref.Parse(change.Table); !ok {
		return nil, fmt.Errorf("%w: invalid table reference %q for a declared column rename", ptaherr.ErrInvalidSchemaDiff, change.Table)
	}
	if !caps.Has(capability.RenameColumnClause) {
		return nil, fmt.Errorf("%w: cannot rename column %q to %q on table %q: target capability %s is unavailable",
			ptaherr.ErrUnsupportedFeature, change.From, change.To, change.Table, capability.RenameColumnClause)
	}
	return &ast.AlterTableNode{
		Name: change.Table,
		Operations: []ast.AlterOperation{&ast.RenameColumnOperation{
			OldName: change.From,
			NewName: change.To,
		}},
	}, nil
}

func declaredTableRename(
	change difftypes.DeclaredRename,
	semantics identifier.Semantics,
	scope descriptor.SchemaSelection,
	caps capability.Capabilities,
) (*ast.AlterTableNode, error) {
	from, fromOK := tableref.Parse(change.From)
	to, toOK := tableref.Parse(change.To)
	if !fromOK || !toOK || renameSchemaKey(from, semantics) != renameSchemaKey(to, semantics) {
		return nil, fmt.Errorf("%w: declared table rename from %q to %q requires two names in the same schema",
			ptaherr.ErrInvalidSchemaDiff, change.From, change.To)
	}
	if !caps.Has(capability.RenameTable) {
		return nil, fmt.Errorf("%w: cannot rename table %q to %q: target capability %s is unavailable",
			ptaherr.ErrUnsupportedFeature, change.From, change.To, capability.RenameTable)
	}
	target := to.Name
	if scope == descriptor.SchemaSelectionDatabase {
		// In this grammar the destination of a rename can name a different
		// database. Keep the explicit database to preserve same-schema moves
		// even when the session's default database is somewhere else.
		target = change.To
	}
	return &ast.AlterTableNode{
		Name: change.From,
		Operations: []ast.AlterOperation{&ast.RenameTableOperation{
			NewName:            target,
			PreserveReferences: true,
		}},
	}, nil
}

func renameSchemaKey(ref tableref.Ref, semantics identifier.Semantics) string {
	name := ref.Schema
	if !ref.Qualified {
		name = semantics.DefaultSchema
	}
	return semantics.TableIdentityKey(name)
}

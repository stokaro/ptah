package oracle

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/feature/oratype"
	"ptah.run/feature/synonym"
	"ptah.run/internal/oraclephysical"
)

// Registry is the handler registry of the Oracle owners: synonyms, domains and
// object types, which are statements, and the statement that rewrites a table
// or an index with new physical attributes, which belongs to an ALTER TABLE.
func Registry() (renderer.Extensions, error) {
	return renderer.NewExtensions(slices.Concat(synonym.Handlers(), oratype.Handlers(),
		oraclephysical.Handlers(RenderReorganize))...)
}

// RenderReorganize writes the statement that rewrites a table, `ALTER TABLE t
// MOVE ONLINE PCTFREE n INITRANS m` in the ALTER TABLE that names it, or an
// index, `ALTER INDEX i REBUILD ONLINE PCTFREE n INITRANS m`, qualified with
// the schema the operation names.
func RenderReorganize(ctx renderer.ExtensionContext, op *oraclephysical.Reorganize) ([]string, error) {
	clause := oraclephysical.Clause(op.Change.After)
	if op.Index != "" {
		index := escapeIdentifier(op.Index)
		if op.Schema != "" {
			index = escapeIdentifier(op.Schema) + "." + index
		}
		return []string{fmt.Sprintf("ALTER INDEX %s REBUILD ONLINE %s;", index, clause)}, nil
	}
	if ctx.Parent == nil {
		return nil, &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff,
			Message: fmt.Sprintf("extension %q of a table requires an ALTER TABLE parent", op.Kind())}
	}
	return []string{fmt.Sprintf("ALTER TABLE %s MOVE ONLINE %s;", escapeQualifiedIdentifier(ctx.Parent.Name), clause)}, nil
}

// prepareAlterExtensions checks every owned operation of an ALTER before any
// of its operations is written, so a refused payload leaves no partial SQL.
func (r *Renderer) prepareAlterExtensions(node *ast.AlterTableNode) error {
	registry, err := Registry()
	if err != nil {
		return err
	}
	for _, operation := range node.Operations {
		extension, ok := operation.(*ast.ExtensionAlterOperation)
		if !ok {
			continue
		}
		if extension == nil {
			return fmt.Errorf("%w: extension alter-table operation is nil", ptaherr.ErrInvalidSchemaDiff)
		}
		if _, err := registry.Prepare(r.extensionContext(node), ast.AlterExtension, extension.Payload); err != nil {
			return err
		}
	}
	return nil
}

// renderOwnedAlter writes an owned operation of an ALTER TABLE. One without its
// parent is refused by the registry.
func (r *Renderer) renderOwnedAlter(parent *ast.AlterTableNode, payload ast.ExtensionPayload) error {
	registry, err := Registry()
	if err != nil {
		return err
	}
	statements, err := registry.Render(r.extensionContext(parent), ast.AlterExtension, payload)
	if err != nil {
		return err
	}
	for _, statement := range statements {
		r.w.WriteLine(statement)
	}
	return nil
}

func (r *Renderer) extensionContext(parent *ast.AlterTableNode) renderer.ExtensionContext {
	return renderer.ExtensionContext{Target: r.GetDialect(), Capabilities: r.capabilities(), Parent: parent}
}

// renderExtensionNode renders an owner statement through the handlers of the
// Oracle owners. A payload no Oracle owner renders is refused.
func (r *Renderer) renderExtensionNode(node ast.Node) error {
	statement, ok := node.(*ast.ExtensionStatement)
	if !ok {
		return fmt.Errorf("%w: expected an extension statement, got %T", ptaherr.ErrInvalidSchemaDiff, node)
	}
	registry, err := Registry()
	if err != nil {
		return err
	}
	context := renderer.ExtensionContext{Target: r.GetDialect(), Capabilities: r.capabilities()}
	statements, err := registry.Render(context, ast.StatementExtension, statement.Payload)
	if err != nil {
		return err
	}
	for _, line := range statements {
		r.w.WriteLine(line)
	}
	return nil
}

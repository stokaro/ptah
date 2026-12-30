package postgres

import (
	"crypto/sha256"
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/sqlident"
)

// renderMaterializedSwap uses one DO statement for the name changes so
// even a connection in autocommit mode cannot publish half of a swap.
// Temporary names must be new. A guarded CREATE could adopt an unrelated
// view or index on collision.
func (r *Renderer) renderMaterializedSwap(node *ast.CreateMaterializedViewNode) error {
	temp := func(kind, name string) string {
		digest := sha256.Sum256([]byte(name))
		return fmt.Sprintf("ptah_%s_%x", kind, digest[:10])
	}
	parts := sqlident.SplitQualified(node.Name)
	final := sqlident.UnquoteDoubleQuoted(parts[len(parts)-1])
	parts[len(parts)-1] = temp("mv", node.Name)
	replacement := *node
	replacement.Name = strings.Join(parts, ".")
	replacement.IfNotExists = false
	replacement.SwapIndexes = nil
	replacement.Owner = ""
	if err := r.renderCreateMaterializedView(&replacement); err != nil {
		return err
	}
	var swap strings.Builder
	fmt.Fprintf(&swap, "BEGIN\nDROP MATERIALIZED VIEW %s;\nALTER MATERIALIZED VIEW %s RENAME TO %s;\n", r.escapeQualifiedIdentifier(node.Name), r.escapeQualifiedIdentifier(replacement.Name), r.escapeIdentifier(final))
	for _, index := range node.SwapIndexes {
		build := *index
		build.Name = temp("idx", node.Name+"."+index.Name)
		build.Table = replacement.Name
		build.IfNotExists = false
		if err := r.renderIndex(&build); err != nil {
			return err
		}
		fmt.Fprintf(&swap, "ALTER INDEX %s RENAME TO %s;\n", r.qualifiedIndexTarget(build.Table, build.Name), r.escapeIdentifier(index.Name))
	}
	tag := "ptah"
	for strings.Contains(swap.String(), "$"+tag+"$") {
		tag += "_"
	}
	r.w.WriteLinef("DO $%s$\n%sEND;\n$%s$;", tag, swap.String(), tag)
	return r.writeOwner(objectowner.MaterializedView, node.Name, node.Owner)
}

package featureplan

import (
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
)

// CommonStep describes an accepted host operation before feature planning.
// Its identity and effects let an owner request ordering or propose a rewrite
// without comparing common objects again. Empty Effects remains unknown.
// Parent identifies a captured table for a table-bound operation.
type CommonStep struct {
	ID          plangraph.StepID
	Parent      objectidentity.ID
	Effects     []plangraph.Effect
	Transaction plangraph.Transaction
	Impact      schemaext.Effect
	// AddedColumn supplies the exact planned definition when the step adds a
	// column. Nil supplies no column-addition operand; it never means an empty
	// definition. Providers must refuse rewrites whose required facts are absent.
	// This is local planning data. A process adapter maps common definitions to
	// its explicit protocol schema rather than serializing Go AST structs.
	AddedColumn *ast.ColumnNode
	// CommonObject is the planned node when the step changes a common object
	// beyond tables: a view, a materialized view, a sequence, a role, a role
	// membership, a grant, a revocation or a comment. Nil otherwise. The node
	// is read-only; a process adapter maps it to its explicit protocol schema.
	CommonObject ast.Node
	// RenamedIndex names the index the step renames in place on Parent: From
	// as the table holds it and To as the declaration names it. Nil when the
	// step renames no index. Effects then read Parent, drop the index From
	// and create the index To.
	RenamedIndex *ast.RenameIndexOperation
	// ColumnMetadataOnly reports that the step changes only the comment or the
	// default of the one column its Alter effect names: the column's type,
	// nullability and generation stay, and so do the values it holds. False
	// says nothing about what the step changes, and an owner reads such a step
	// as a change to the whole column. The runtime refuses a step that sets it
	// and does not alter exactly one column of Parent, creating and dropping
	// nothing.
	ColumnMetadataOnly bool
}

// Clone returns independent metadata and common column operands. Facets retain
// their immutable value semantics; the runtime validates their local codecs.
func (s CommonStep) Clone() CommonStep {
	s.Effects = slices.Clone(s.Effects)
	if s.RenamedIndex != nil {
		s.RenamedIndex = new(*s.RenamedIndex)
	}
	if s.AddedColumn != nil {
		s.AddedColumn = new(*s.AddedColumn)
		if s.AddedColumn.Default != nil {
			s.AddedColumn.Default = new(*s.AddedColumn.Default)
		}
		if s.AddedColumn.ForeignKey != nil {
			s.AddedColumn.ForeignKey = new(*s.AddedColumn.ForeignKey)
			s.AddedColumn.ForeignKey.Columns = slices.Clone(s.AddedColumn.ForeignKey.Columns)
		}
	}
	return s
}

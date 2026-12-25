// Package astspelling reads the quoted identifiers of an AST built from written
// text, such as parsed SQL, into the names they spell. A renderer writes a
// single name as it stands, quotes included, so such an AST has to hold stored
// names before it is rendered.
package astspelling

import (
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/tableref"
)

// Decode replaces, in each node, every single name written in double quotes,
// backticks or brackets with the name it spells. A table reference, or another
// name that may carry a schema, keeps its spelling, which the renderers read.
// The AST of a target with an unquoted fold, such as Oracle, is left as it is,
// since its renderer reads the spellings.
//
// Decode changes the nodes in place, each once however often the list reaches
// it, so call it once on a freshly built AST.
func Decode(dialect string, nodes ...ast.Node) {
	if identifier.ForDialect(dialect).UnquotedFold != "" {
		return
	}
	d := decoder{seen: make(map[any]bool)}
	for _, node := range nodes {
		d.node(node)
	}
}

// name returns the name value spells where value is one quoted identifier, and
// value otherwise.
func name(value string) string {
	if value == "" || !strings.ContainsRune("\"`[", rune(value[0])) {
		return value
	}
	ref, ok := tableref.Parse(value)
	if !ok || ref.Qualified {
		return value
	}
	return ref.Name
}

// names returns a copy of values with each decoded by [name].
func names(values []string) []string {
	decoded := slices.Clone(values)
	for i, value := range decoded {
		decoded[i] = name(value)
	}
	return decoded
}

// decoder remembers the nodes it has read, since a table's elements share their
// columns and constraints with its lists.
type decoder struct{ seen map[any]bool }

// first reports whether value is read for the first time.
func (d decoder) first(value any) bool {
	if d.seen[value] {
		return false
	}
	d.seen[value] = true
	return true
}

func (d decoder) node(node ast.Node) {
	switch n := node.(type) {
	case *ast.StatementList:
		for _, statement := range n.Statements {
			d.node(statement)
		}
	case *ast.CreateTableNode:
		d.table(n)
	case *ast.AlterTableNode:
		if d.first(n) {
			for _, operation := range slices.Concat(n.Operations, n.OneStatement) {
				d.operation(operation)
			}
		}
	case *ast.IndexNode:
		d.index(n)
	case *ast.DropIndexNode:
		n.Name = name(n.Name)
	case *ast.AlterIndexNode:
		n.NewName = name(n.NewName)
	default:
		d.object(node)
	}
}

// object reads the statements about an object other than a table or an index.
func (d decoder) object(node ast.Node) {
	switch n := node.(type) {
	case *ast.CreateSchemaNode:
		n.Name = name(n.Name)
	case *ast.CreateDatabaseNode:
		n.Name = name(n.Name)
	case *ast.CreateSequenceNode:
		n.Schema, n.Name = name(n.Schema), name(n.Name)
	case *ast.AlterSequenceNode:
		n.Schema, n.Name = name(n.Schema), name(n.Name)
	case *ast.DropSequenceNode:
		n.Schema, n.Name = name(n.Schema), name(n.Name)
	case *ast.CreateTriggerNode:
		n.Name = name(n.Name)
	case *ast.DropTriggerNode:
		n.Name = name(n.Name)
	case *ast.CreateRoleNode:
		n.Name = name(n.Name)
	case *ast.AlterRoleNode:
		n.Name = name(n.Name)
	case *ast.DropRoleNode:
		n.Name = name(n.Name)
	case *ast.GrantRoleMembershipNode:
		n.Role, n.Member = name(n.Role), name(n.Member)
	case *ast.RevokeRoleMembershipNode:
		n.Role, n.Member = name(n.Role), name(n.Member)
	case *ast.GrantPrivilegeNode:
		n.Role, n.Columns = name(n.Role), names(n.Columns)
	case *ast.RevokePrivilegeNode:
		n.Role, n.Columns = name(n.Role), names(n.Columns)
	case *ast.DenyPrivilegeNode:
		n.Role, n.Columns = name(n.Role), names(n.Columns)
	}
}

func (d decoder) table(table *ast.CreateTableNode) {
	if table == nil || !d.first(table) {
		return
	}
	for _, column := range table.Columns {
		d.column(column)
	}
	for _, constraint := range table.Constraints {
		d.constraint(constraint)
	}
	for _, index := range table.Indexes {
		d.index(index)
	}
	for _, element := range table.Elements {
		d.column(element.Column)
		d.column(element.OfColumn)
		d.constraint(element.Constraint)
		d.index(element.Index)
	}
}

func (d decoder) column(column *ast.ColumnNode) {
	if column == nil || !d.first(column) {
		return
	}
	column.Name, column.CheckName = name(column.Name), name(column.CheckName)
	column.NotNullConstraintName = name(column.NotNullConstraintName)
	d.reference(column.ForeignKey)
}

func (d decoder) constraint(constraint *ast.ConstraintNode) {
	if constraint == nil || !d.first(constraint) {
		return
	}
	constraint.Name, constraint.UsingIndex = name(constraint.Name), name(constraint.UsingIndex)
	constraint.Columns, constraint.IncludeColumns = names(constraint.Columns), names(constraint.IncludeColumns)
	constraint.ColumnParts = slices.Clone(constraint.ColumnParts)
	for i := range constraint.ColumnParts {
		constraint.ColumnParts[i].Name = name(constraint.ColumnParts[i].Name)
	}
	d.reference(constraint.Reference)
}

func (d decoder) reference(reference *ast.ForeignKeyRef) {
	if reference == nil || !d.first(reference) {
		return
	}
	reference.Name = name(reference.Name)
	reference.Column, reference.Columns = name(reference.Column), names(reference.Columns)
}

func (d decoder) index(index *ast.IndexNode) {
	if index == nil || !d.first(index) {
		return
	}
	index.Name = name(index.Name)
	index.Columns, index.IncludeColumns = names(index.Columns), names(index.IncludeColumns)
	index.Parts = slices.Clone(index.Parts)
	for i := range index.Parts {
		index.Parts[i].Name = name(index.Parts[i].Name)
	}
}

func (d decoder) operation(operation ast.AlterOperation) {
	if !d.first(operation) {
		return
	}
	switch op := operation.(type) {
	case *ast.AddColumnOperation:
		d.column(op.Column)
	case *ast.ModifyColumnOperation:
		d.column(op.Column)
	case *ast.DropColumnOperation:
		op.ColumnName = name(op.ColumnName)
	case *ast.AlterColumnOperation:
		op.ColumnName = name(op.ColumnName)
	case *ast.AlterGeneratedColumnExpressionOperation:
		op.ColumnName = name(op.ColumnName)
	case *ast.RenameColumnOperation:
		op.OldName, op.NewName = name(op.OldName), name(op.NewName)
	case *ast.RenameTableOperation:
		op.NewName = name(op.NewName)
	case *ast.SetCommentOperation:
		op.Column = name(op.Column)
	default:
		d.constraintOperation(operation)
	}
}

// constraintOperation reads the ALTER TABLE operations on constraints and
// indexes.
func (d decoder) constraintOperation(operation ast.AlterOperation) {
	switch op := operation.(type) {
	case *ast.AddConstraintOperation:
		d.constraint(op.Constraint)
	case *ast.ValidateConstraintOperation:
		op.ConstraintName = name(op.ConstraintName)
	case *ast.DisableConstraintOperation:
		op.ConstraintName = name(op.ConstraintName)
	case *ast.AlterConstraintOperation:
		op.ConstraintName = name(op.ConstraintName)
	case *ast.DropConstraintOperation:
		op.ConstraintName = name(op.ConstraintName)
	case *ast.SetConstraintCommentOperation:
		op.Constraint = name(op.Constraint)
	case *ast.RenameConstraintOperation:
		op.From, op.To = name(op.From), name(op.To)
	case *ast.RenameIndexOperation:
		op.From, op.To = name(op.From), name(op.To)
	case *ast.AlterIndexVisibilityOperation:
		op.IndexName = name(op.IndexName)
	case *ast.AddIndexOperation:
		d.index(op.Index)
	case *ast.ReplaceIndexOperation:
		d.index(op.Index)
		op.Drops = names(op.Drops)
	}
}

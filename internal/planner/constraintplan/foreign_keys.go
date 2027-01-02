package constraintplan

import (
	"cmp"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/modelast"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tablelookup"
)

// ForeignKeys builds the statements that add the foreign keys fields declare.
//
// A change carries its own columns. What it cannot carry is the table a
// reference points at, which is usually one the plan does not touch, so the
// declared tables come from the diff (stokaro/ptah#2315).
type ForeignKeys struct {
	declared []schemamodel.Table
	scope    tablelookup.Scope
}

// ForeignKeysOf returns the builder for a plan for diff on dialect. A reference
// is read by the names and the schemas the comparison's connection reported, or
// the dialect's where none did.
func ForeignKeysOf(diff *difftypes.SchemaDiff, dialect string) ForeignKeys {
	return ForeignKeys{
		declared: diff.DeclaredTables,
		scope:    tablelookup.SessionScopeOf(dialect, diff.EffectiveIdentifierSemantics(dialect)),
	}
}

// OfNewTables adds the foreign keys of the tables a plan creates, in the order
// it creates them: for each table the keys to other tables, then the ones to
// itself. They are statements of their own because a CREATE TABLE cannot
// reference a table that comes after it.
//
// A field with foreign= and no foreign_key_name= declares a foreign key like any
// other. It gets the name [schemaprep.GenerateForeignKeyName] derives, which is
// the one the comparison looks for and a later drop needs.
//
// Whether a field's key is one a table has on itself is asked of the same rule
// that fills [difftypes.TableCreation.SelfReferencingForeignKeys]
// ([tablelookup.ReferencesItself]). A creation that lists none adds no such key:
// a rollback gives them back with the constraints it restores. One that lists a
// key the target reads as a key to another table has that key once.
func (f ForeignKeys) OfNewTables(created difftypes.TableChanges) []ast.Node {
	var nodes []ast.Node
	for _, creation := range created.InDependencyOrder() {
		table := creation.Table
		added := make(map[columnKey]bool)
		for _, field := range creation.Fields {
			if field.StructName != table.StructName {
				continue
			}
			ref := modelast.ForeignKeyReference(field.Foreign)
			if ref == nil || tablelookup.ReferencesItself(f.declared, table, ref.Table, f.scope) {
				continue
			}
			added[columnKeyOf(table, field.ForeignKeyName, field.Name)] = true
			modelast.WithFieldReferenceClauses(ref, field)
			nodes = append(nodes, f.add(table, table.QualifiedName(), field.ForeignKeyName, field.Name, ref))
		}
		for _, self := range creation.SelfReferencingForeignKeys {
			ref := modelast.ForeignKeyReference(self.Foreign)
			if ref == nil || added[columnKeyOf(table, self.ForeignKeyName, self.FieldName)] {
				continue
			}
			modelast.WithSelfReferenceClauses(ref, self)
			nodes = append(nodes, f.add(table, table.QualifiedName(), self.ForeignKeyName, self.FieldName, ref))
		}
	}
	return nodes
}

// OfNewColumns adds the foreign keys of the columns change adds to table, its
// declaration. They go after the columns and the keys of every table, which a
// reference can be to.
func (f ForeignKeys) OfNewColumns(table schemamodel.Table, change difftypes.TableDiff) []ast.Node {
	var nodes []ast.Node
	for _, field := range change.ColumnsAdded {
		ref := modelast.ForeignKeyReference(field.Foreign)
		if ref == nil {
			continue
		}
		modelast.WithFieldReferenceClauses(ref, field)
		nodes = append(nodes, f.add(table, change.TableName, field.ForeignKeyName, field.Name, ref))
	}
	return nodes
}

// add adds the foreign key a column of table declares. written is how the
// statement names the table.
func (f ForeignKeys) add(table schemamodel.Table, written, declaredName, column string, ref *ast.ForeignKeyRef) ast.Node {
	ref.Table = tablelookup.WrittenReference(f.declared, table, ref.Table, f.scope)
	return AddForeignKey(written, columnKeyOf(table, declaredName, column).name, []string{column}, ref)
}

// columnKey is a foreign key of one column, by the name it is created under.
type columnKey struct{ column, name string }

func columnKeyOf(table schemamodel.Table, declaredName, column string) columnKey {
	return columnKey{column: column, name: cmp.Or(declaredName, schemaprep.GenerateForeignKeyName(table.Name, column))}
}

// AddForeignKey is the statement that adds the foreign key name over columns of
// table. It writes the name into ref.
func AddForeignKey(table, name string, columns []string, ref *ast.ForeignKeyRef) *ast.AlterTableNode {
	ref.Name = name
	return &ast.AlterTableNode{
		Name:       table,
		Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: ast.NewForeignKeyConstraint(name, columns, ref)}},
	}
}

// ForeignKeyAddition is the statement that adds the foreign key addition
// describes under name, with everything it says of it. What the target has no
// clause for is for its renderer to refuse or report, which it can do only where
// the statement carries it.
//
// name is [WrittenName] on a target that names a constraint again by itself. The
// PostgreSQL family writes the name every time, as COMMENT ON CONSTRAINT needs
// it.
func ForeignKeyAddition(addition difftypes.ConstraintAdditionInfo, name string) *ast.AlterTableNode {
	node := AddForeignKey(addition.TableName, name, addition.Columns, &ast.ForeignKeyRef{
		Table:       addition.ForeignTable,
		Column:      addition.ForeignColumn,
		Columns:     addition.ForeignColumns,
		OnDelete:    addition.OnDelete,
		OnUpdate:    addition.OnUpdate,
		Deferrable:  addition.Deferrable,
		Initially:   addition.Initially,
		Match:       addition.Match,
		NotEnforced: addition.NotEnforced,
		Period:      addition.Period,
	})
	constraint := node.Operations[0].(*ast.AddConstraintOperation).Constraint
	// The renderer writes the comment after the ADD. Without it a commented
	// foreign key is added bare, and the next comparison plans its comment.
	constraint.Comment = addition.Comment
	constraint.NotValid = addition.NotValid
	constraint.Facets = addition.Facets
	return node
}

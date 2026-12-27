// Package renameprojection carries the observed identities that plain table
// and column renames preserve, so the subsequent comparison and rollback
// both address them under their new names.
package renameprojection

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/tableref"
)

// Project returns the catalog immediately after renames. The caller must
// resolve and validate the changes before use. The original observation and
// its nested slices are left untouched.
func Project(current *catalog.Database, renames []difftypes.DeclaredRename, semantics identifier.Semantics) *catalog.Database {
	if current == nil || len(renames) == 0 {
		return current
	}
	changes := collectChanges(renames, semantics)
	projected := *current
	projected.Tables = applyTo(current.Tables, changes.table)
	projected.Indexes = applyTo(current.Indexes, changes.index)
	projected.Constraints = applyTo(current.Constraints, changes.constraint)
	projected.Sequences = applyTo(current.Sequences, changes.sequence)
	projected.Grants = applyTo(current.Grants, changes.grant)
	projected.ObjectOwners = applyTo(current.ObjectOwners, changes.owner)
	projected.ObjectOwnersOutOfScope = applyTo(current.ObjectOwnersOutOfScope, changes.owner)
	projected.OutOfScope.Grants = applyTo(current.OutOfScope.Grants, changes.grant)
	projected.Dependencies = changes.dependencies(current.Dependencies)
	return &projected
}

type changedTable struct {
	name    string
	columns map[string]string
}

type changes struct {
	semantics identifier.Semantics
	tables    map[string]*changedTable
}

func collectChanges(renames []difftypes.DeclaredRename, semantics identifier.Semantics) changes {
	result := changes{semantics: semantics, tables: make(map[string]*changedTable)}
	origins := make(map[string]string)
	for _, rename := range renames {
		if rename.Table == "" {
			oldKey, newKey := result.key(rename.From), result.key(rename.To)
			name, _ := tableref.Parse(rename.To)
			result.changeAt(oldKey).name = name.Name
			origins[newKey] = oldKey
			continue
		}
		key := result.key(rename.Table)
		if old, renamed := origins[key]; renamed {
			key = old
		}
		result.changeAt(key).columns[semantics.ColumnIdentityKey(rename.From)] = rename.To
	}
	return result
}

func (c changes) key(table string) string { return c.semantics.QualifiedTableIdentityKey(table) }

func (c changes) changeAt(key string) *changedTable {
	if c.tables[key] == nil {
		c.tables[key] = &changedTable{columns: make(map[string]string)}
	}
	return c.tables[key]
}

func (c changes) forTable(schema, table string) *changedTable {
	return c.tables[c.key(tableref.CanonicalExact(schema, table))]
}

func (c changes) column(change *changedTable, column string) string {
	if next, renamed := change.columns[c.semantics.ColumnIdentityKey(column)]; renamed {
		return next
	}
	return column
}

func (c changes) columnList(change *changedTable, columns []string) []string {
	if len(change.columns) == 0 {
		return columns
	}
	return applyTo(columns, func(column string) string { return c.column(change, column) })
}

func newTableName(change *changedTable, original string) string {
	if change.name != "" {
		return change.name
	}
	return original
}

func (c changes) table(table catalog.Table) catalog.Table {
	if change := c.forTable(table.Schema, table.Name); change != nil {
		table.Name = newTableName(change, table.Name)
		table.Columns = applyTo(table.Columns, func(column catalog.Column) catalog.Column {
			column.Name = c.column(change, column.Name)
			return column
		})
	}
	return table
}

func (c changes) index(index catalog.Index) catalog.Index {
	if change := c.forTable(index.Schema, index.TableName); change != nil {
		index.TableName = newTableName(change, index.TableName)
		index.Columns = c.columnList(change, index.Columns)
		index.IncludeColumns = c.columnList(change, index.IncludeColumns)
		index.Parts = c.indexParts(change, index.Parts)
	}
	return index
}

func (c changes) indexParts(change *changedTable, parts []catalog.IndexPart) []catalog.IndexPart {
	return applyTo(parts, func(part catalog.IndexPart) catalog.IndexPart {
		part.Name = c.column(change, part.Name)
		return part
	})
}

func (c changes) constraint(constraint catalog.Constraint) catalog.Constraint {
	if change := c.forTable(constraint.Schema, constraint.TableName); change != nil {
		constraint.TableName = newTableName(change, constraint.TableName)
		constraint.ColumnName = c.column(change, constraint.ColumnName)
		constraint.ColumnNames = c.columnList(change, constraint.ColumnNames)
		constraint.IncludeColumns = c.columnList(change, constraint.IncludeColumns)
		constraint.PrimaryKeyParts = c.indexParts(change, constraint.PrimaryKeyParts)
	}
	if constraint.ForeignTable == nil {
		return constraint
	}
	if change := c.forTable(constraint.ForeignSchema, *constraint.ForeignTable); change != nil {
		constraint.ForeignTable = new(newTableName(change, *constraint.ForeignTable))
		constraint.ForeignColumns = c.columnList(change, constraint.ForeignColumns)
		if constraint.ForeignColumn != nil {
			constraint.ForeignColumn = new(c.column(change, *constraint.ForeignColumn))
		}
	}
	return constraint
}

func (c changes) sequence(sequence catalog.Sequence) catalog.Sequence {
	if owner, ok := tableref.ParseColumn(sequence.OwnedBy); ok {
		if change := c.forTable(owner.Schema, owner.Table); change != nil {
			sequence.OwnedBy = tableref.Column(owner.Schema, newTableName(change, owner.Table), c.column(change, owner.Column))
		}
	}
	return sequence
}

func (c changes) grant(grant catalog.Grant) catalog.Grant {
	if strings.EqualFold(grant.ObjectType, "TABLE") {
		if change := c.forTable(grant.Schema, grant.ObjectName); change != nil {
			grant.ObjectName = newTableName(change, grant.ObjectName)
			grant.Column = c.column(change, grant.Column)
		}
	}
	return grant
}

func (c changes) owner(owner catalog.ObjectOwner) catalog.ObjectOwner {
	if strings.EqualFold(owner.Kind, "TABLE") {
		if change := c.forTable(owner.Schema, owner.Name); change != nil {
			owner.Name = newTableName(change, owner.Name)
		}
	}
	return owner
}

func (c changes) dependencies(dependencies map[catalog.DependencyObject][]catalog.DependencyObject) map[catalog.DependencyObject][]catalog.DependencyObject {
	if dependencies == nil {
		return nil
	}
	projected := make(map[catalog.DependencyObject][]catalog.DependencyObject, len(dependencies))
	projectObject := func(object catalog.DependencyObject) catalog.DependencyObject {
		if object.Kind == catalog.DependencyTable {
			if change := c.forTable(object.Schema, object.Name); change != nil {
				object.Name = newTableName(change, object.Name)
			}
		}
		return object
	}
	for object, needs := range dependencies {
		projected[projectObject(object)] = applyTo(needs, projectObject)
	}
	return projected
}

func applyTo[T any](items []T, apply func(T) T) []T {
	result := slices.Clone(items)
	for i, item := range result {
		result[i] = apply(item)
	}
	return result
}

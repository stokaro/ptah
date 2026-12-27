package clickhouse

import (
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chkey"
	"ptah.run/internal/modelast"
)

// columnChange is one column a table adds, modifies or drops, with the columns
// the statement depends on.
type columnChange struct {
	name string
	kind columnChangeKind
	// retypes reports a modification that changes more than the default and
	// the comment.
	retypes bool
	// reads are the columns the declared value and TTL read, and held the ones
	// the value and TTL of the column in the table read.
	reads, held map[string]bool
	nodes       []ast.Node
}

type columnChangeKind int

const (
	addsColumn columnChangeKind = iota
	modifiesColumn
	dropsColumn
)

// precedes reports whether c has to run before other.
func (c columnChange) precedes(other columnChange) bool {
	switch {
	case other.kind == addsColumn:
		return other.reads[c.name] && (c.kind == addsColumn || c.retypes)
	case other.kind == modifiesColumn && c.kind == addsColumn:
		return other.reads[c.name]
	case c.kind == dropsColumn:
		return c.held[other.name] && (other.kind == dropsColumn || other.retypes)
	case c.kind == modifiesColumn && other.kind == dropsColumn:
		return c.held[other.name]
	}
	return false
}

// orderedColumnChanges returns the statements that change the columns of table,
// in an order in which each one finds the columns it reads. The server resolves
// the value and the TTL of a column when it adds the column, and refuses to drop
// or to change the type of a column that another one reads. Measured on 24.10
// and 26.12, `ADD COLUMN h String DEFAULT upper(raw)` ahead of raw answers code
// 47, `DROP COLUMN raw` ahead of h answers code 44, and a type change to String
// of the column a TTL reads answers code 450.
//
// The additions run first, then the modifications, then the drops, as the
// table states them, and a statement moves only behind one it depends on. The
// additions stay together, because a new sorting key takes them over as one
// statement: where one of them reads a column whose type changes, all of them
// follow the modifications, unless a modification reads an added column.
// Columns that read each other keep the order they have.
func orderedColumnChanges(table *difftypes.TableDiff, enums []schemamodel.Enum) ([]ast.Node, error) {
	read, err := columnChanges(table, enums)
	if err != nil {
		return nil, err
	}
	changes := slices.Concat(read.additions, read.modifications, read.drops)
	if anyPrecedes(read.modifications, read.additions) && !anyPrecedes(read.additions, read.modifications) {
		changes = slices.Concat(read.modifications, read.additions, read.drops)
	}
	var nodes []ast.Node
	for _, change := range inOrder(changes) {
		nodes = append(nodes, change.nodes...)
	}
	return nodes, nil
}

func anyPrecedes(first, second []columnChange) bool {
	return slices.ContainsFunc(first, func(change columnChange) bool {
		return slices.ContainsFunc(second, change.precedes)
	})
}

// inOrder returns changes with each one behind the ones that precede it, taking
// the first that is ready every time. Changes that are never ready follow in
// their own order.
func inOrder(changes []columnChange) []columnChange {
	remaining := slices.Clone(changes)
	ordered := make([]columnChange, 0, len(changes))
	for len(remaining) > 0 {
		at := slices.IndexFunc(remaining, func(change columnChange) bool {
			return !slices.ContainsFunc(remaining, func(other columnChange) bool { return other.name != change.name && other.precedes(change) })
		})
		if at < 0 {
			return append(ordered, remaining...)
		}
		ordered = append(ordered, remaining[at])
		remaining = slices.Delete(remaining, at, at+1)
	}
	return ordered
}

// tableChanges are the column changes of one table, by kind.
type tableChanges struct{ additions, modifications, drops []columnChange }

// columnChanges reads the column changes of table with what each depends on.
func columnChanges(table *difftypes.TableDiff, enums []schemamodel.Enum) (tableChanges, error) {
	var changes tableChanges
	names := make([]string, 0, len(table.Desired.Fields)+len(table.Current.Table.Columns)+len(table.ColumnsAdded))
	for _, fields := range [][]schemamodel.Field{table.Desired.Fields, table.ColumnsAdded} {
		for _, field := range fields {
			names = append(names, field.Name)
		}
	}
	for _, column := range table.Current.Table.Columns {
		names = append(names, column.Name)
	}
	held := make(map[string]map[string]bool, len(table.Current.Table.Columns))
	for _, column := range table.Current.Table.Columns {
		storage, err := chschema.Column(column.Facets)
		if err != nil {
			return tableChanges{}, err
		}
		expressions := []string{storage.TTL}
		for _, value := range []*string{column.ColumnDefault, column.GeneratedExpression} {
			if value != nil {
				expressions = append(expressions, *value)
			}
		}
		held[column.Name] = readColumns(names, expressions...)
	}
	for _, field := range table.ColumnsAdded {
		column := modelast.FromField(field, enums, platform.ClickHouse)
		reads, err := declaredReads(column, names)
		if err != nil {
			return tableChanges{}, err
		}
		changes.additions = append(changes.additions, columnChange{name: field.Name, kind: addsColumn, reads: reads, nodes: []ast.Node{
			&ast.AlterTableNode{Name: table.TableName, Operations: []ast.AlterOperation{&ast.AddColumnOperation{Column: column}}},
		}})
	}
	for _, change := range table.ColumnsModified {
		nodes, err := modifiedColumn(table.TableName, change, enums)
		if err != nil {
			return tableChanges{}, err
		}
		reads, err := declaredReads(modelast.FromField(change.Desired, enums, platform.ClickHouse), names)
		if err != nil {
			return tableChanges{}, err
		}
		changes.modifications = append(changes.modifications, columnChange{
			name: change.ColumnName, kind: modifiesColumn, retypes: len(change.Changes) > 0 && !defaultOnly(change),
			reads: reads, held: held[change.ColumnName], nodes: nodes,
		})
	}
	for _, column := range table.ColumnsRemoved {
		changes.drops = append(changes.drops, columnChange{name: column.Name, kind: dropsColumn, held: held[column.Name], nodes: []ast.Node{
			&ast.AlterTableNode{Name: table.TableName, Operations: []ast.AlterOperation{&ast.DropColumnOperation{ColumnName: column.Name}}},
		}})
	}
	return changes, nil
}

// declaredReads returns the columns of names that the value and the TTL of a
// declared column read.
func declaredReads(column *ast.ColumnNode, names []string) (map[string]bool, error) {
	storage, err := chschema.Column(column.Facets)
	if err != nil {
		return nil, err
	}
	_, expression := chcolumn.Value(column)
	return readColumns(names, expression, storage.TTL), nil
}

// readColumns returns the columns of names any of expressions reads.
func readColumns(names []string, expressions ...string) map[string]bool {
	read := make(map[string]bool)
	for _, expression := range expressions {
		for name := range chkey.ReferencedColumns(expression, names) {
			read[name] = true
		}
	}
	return read
}

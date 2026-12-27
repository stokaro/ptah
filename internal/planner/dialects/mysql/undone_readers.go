package mysql

import (
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/deporder"
)

// undoneReader is a view or a function the rollback of an added column removes,
// and which may read the column.
type undoneReader struct {
	name, body string
	function   bool
}

// dropWithReaders places the drops of the added columns a rollback removes
// ([Planner.dropAddedColumns]) among the drops of the views and functions the
// same migration added.
//
// SQL Server refuses to drop a column that a view or a function created WITH
// SCHEMABINDING reads, with Msg 5074, so each one leaves before the columns, and
// so does whatever reads it. A function one of the columns calls, in a default, a
// CHECK or its expression, cannot leave before that column's constraint is gone:
// it leaves between the constraints and computed columns, which go first, and the
// columns that hold values. The binding itself is not asked for, since leaving
// early costs a view or function without one nothing.
//
// It returns the statements in their order and diff without the functions they
// drop, and records the views in handovers, so that no later phase drops one of
// them again. Without such a rollback it returns columnDrops and diff as they
// are.
func (p *Planner) dropWithReaders(
	diff *difftypes.SchemaDiff, columnDrops []ast.Node, handovers *viewHandovers,
) ([]ast.Node, *difftypes.SchemaDiff) {
	if p.targetDialect() != platform.SQLServer {
		return columnDrops, diff
	}
	var tables, expressions []string
	holdsValue := make(map[string]bool)
	for _, table := range diff.TablesModified {
		if !table.UndoesAddedColumns {
			continue
		}
		tables = append(tables, table.TableName)
		for _, field := range table.ColumnsRemoved {
			expressions = append(expressions, columnExpressions(field)...)
			holdsValue[table.TableName+"\x00"+field.Name] = field.GeneratedExpression == ""
		}
	}
	readers := readersOf(tables, removedReaders(diff, *handovers))
	if len(readers) == 0 {
		return columnDrops, diff
	}
	var ahead, between []ast.Node
	called := calledBy(expressions, readers)
	dropped := make(map[string]bool)
	for _, reader := range readers {
		var drop ast.Node = ast.NewDropView(reader.name).SetIfExists()
		if reader.function {
			dropped[reader.name] = true
			drop = ast.NewDropFunction(reader.name).SetIfExists()
		} else {
			handovers.views = append(handovers.views, reader.name)
		}
		if called[reader.name] {
			between = append(between, drop)
			continue
		}
		ahead = append(ahead, drop)
	}
	first, last := splitColumnDrops(columnDrops, holdsValue)
	without := *diff
	without.FunctionsRemoved = slices.DeleteFunc(slices.Clone(diff.FunctionsRemoved), func(routine difftypes.RoutineChange) bool {
		return dropped[routine.Name]
	})
	return slices.Concat(ahead, first, between, last), &without
}

// columnExpressions are the expressions of field that can call a function.
func columnExpressions(field schemamodel.Field) []string {
	return []string{field.Default, field.DefaultExpr, field.Check, field.GeneratedExpression}
}

// removedReaders are the views and functions diff removes, but the views a
// handover dropped.
func removedReaders(diff *difftypes.SchemaDiff, handovers viewHandovers) []undoneReader {
	var removed []undoneReader
	for _, view := range diff.ViewsRemoved {
		if !handovers.handsOverView(view.Name) {
			removed = append(removed, undoneReader{name: view.Name, body: view.Body})
		}
	}
	for _, function := range diff.FunctionsRemoved {
		removed = append(removed, undoneReader{name: function.Name, body: function.Body, function: true})
	}
	return removed
}

// readersOf returns the members of removed that name one of tables, and those
// that name such a member, with each one ahead of what it names.
func readersOf(tables []string, removed []undoneReader) []undoneReader {
	reads := func(reader undoneReader, name string) bool {
		return reader.name != name && deporder.ReferencesIdentifier(reader.body, name)
	}
	found := make(map[string]undoneReader)
	names := slices.Clone(tables)
	for at := 0; at < len(names); at++ {
		for _, reader := range removed {
			if _, known := found[reader.name]; !known && reads(reader, names[at]) {
				found[reader.name] = reader
				names = append(names, reader.name)
			}
		}
	}
	names = names[len(tables):]
	dependencies := make(map[string][]string, len(names))
	for _, name := range names {
		for _, other := range names {
			if reads(found[name], other) {
				dependencies[name] = append(dependencies[name], other)
			}
		}
	}
	ordered := make([]undoneReader, 0, len(names))
	for _, name := range deporder.StableReverseDependencySort(names, dependencies) {
		ordered = append(ordered, found[name])
	}
	return ordered
}

// calledBy names the readers an expression names, and those such a reader names
// in turn, which cannot leave before it.
func calledBy(expressions []string, readers []undoneReader) map[string]bool {
	called := make(map[string]bool)
	for at := 0; at < len(expressions); at++ {
		for _, reader := range readers {
			if !called[reader.name] && expressions[at] != "" && deporder.ReferencesIdentifier(expressions[at], reader.name) {
				called[reader.name] = true
				expressions = append(expressions, reader.body)
			}
		}
	}
	return called
}

// splitColumnDrops parts the statements of [Planner.dropAddedColumns] into the
// ones that take away what an added column calls, its constraints and the
// computed columns, and the drops of the columns that hold values.
func splitColumnDrops(nodes []ast.Node, holdsValue map[string]bool) (first, last []ast.Node) {
	target := &first
	for _, node := range nodes {
		// The warning about a dropped column stays behind its statement.
		if table, ok := node.(*ast.AlterTableNode); ok {
			target = &first
			for _, operation := range table.Operations {
				if drop, ok := operation.(*ast.DropColumnOperation); ok && holdsValue[table.Name+"\x00"+drop.ColumnName] {
					target = &last
				}
			}
		}
		*target = append(*target, node)
	}
	return first, last
}

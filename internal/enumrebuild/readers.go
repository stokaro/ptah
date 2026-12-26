package enumrebuild

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/feature/pgpolicy"
	"ptah.run/internal/catalogfield"
	"ptah.run/internal/deporder"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerdef"
)

// Target is the server a rebuild runs on.
type Target struct {
	Semantics    identifier.Semantics
	Capabilities capability.Capabilities
}

// ComparesColumn reports whether index has one of columns in an expression key
// or in its predicate. The text of such an index compares the column with a
// value of the old type, so the index has to leave before the conversion. One
// that has the column as a plain key follows the type of the column.
func ComparesColumn(index catalog.Index, columns []string) bool {
	return ReadsColumn(index.Condition, columns) ||
		slices.ContainsFunc(index.Parts, func(part catalog.IndexPart) bool { return ReadsColumn(part.Expr, columns) })
}

// ReadsColumn reports whether expression reads one of columns.
func ReadsColumn(expression string, columns []string) bool {
	return expression != "" && slices.ContainsFunc(columns, func(column string) bool { return deporder.ReferencesIdentifier(expression, column) })
}

// converted are the columns of conversion diff leaves in the table.
func converted(diff *difftypes.SchemaDiff, conversion difftypes.TableDiff, semantics identifier.Semantics) []string {
	table := semantics.QualifiedTableIdentityKey(conversion.TableName)
	if slices.ContainsFunc(diff.TablesRemoved.Names(), func(name string) bool { return semantics.QualifiedTableIdentityKey(name) == table }) {
		return nil
	}
	var removed []string
	for _, tableDiff := range diff.TablesModified {
		if semantics.QualifiedTableIdentityKey(tableDiff.TableName) == table {
			removed = append(removed, tableDiff.ColumnsRemoved.Names()...)
		}
	}
	var columns []string
	for _, column := range conversion.ColumnsModified {
		if !slices.ContainsFunc(removed, func(name string) bool {
			return semantics.ColumnIdentityKey(name) == semantics.ColumnIdentityKey(column.ColumnName)
		}) {
			columns = append(columns, column.ColumnName)
		}
	}
	return columns
}

// heldKeys names the primary key and the indexes that hold a converted column
// on a server that converts no such column. An index that compares the column
// leaves before the conversion and stops nothing.
func heldKeys(conversion difftypes.TableDiff, columns []string, target Target) []string {
	holds := func(names []string) bool {
		return slices.ContainsFunc(names, func(name string) bool {
			return slices.ContainsFunc(columns, func(column string) bool {
				return target.Semantics.ColumnIdentityKey(column) == target.Semantics.ColumnIdentityKey(name)
			})
		})
	}
	var blockers []string
	for _, index := range conversion.Current.Indexes {
		switch {
		case !holds(index.Columns) && !holds(index.IncludeColumns):
		case index.IsPrimary:
			if !target.Capabilities.Has(capability.KeyColumnConversion) {
				blockers = append(blockers, "the primary key of table "+conversion.TableName)
			}
		case !target.Capabilities.Has(capability.IndexedColumnConversion) && !ComparesColumn(index, columns):
			blockers = append(blockers, fmt.Sprintf("index %s of table %s", tableref.Canonical("", index.Name), conversion.TableName))
		}
	}
	return blockers
}

// readsInTrigger reports whether trigger names one of columns in its UPDATE OF
// list or reads one in its WHEN condition. PostgreSQL records both.
func readsInTrigger(trigger catalog.Trigger, columns []string) bool {
	return ReadsColumn(trigger.When, columns) || slices.ContainsFunc(triggerdef.Events(trigger.Event), func(event triggerdef.Event) bool {
		return ReadsColumn(strings.Join(event.Columns, ", "), columns)
	})
}

// PartitionReaders names the indexes reads accepts and the CHECK constraints
// that read one of columns, of a partition of the observed table alone. A change
// of the table reaches them, and no statement on the table brings them back.
func PartitionReaders(observed schemacapture.TableObservation, reads func(catalog.Index) bool, columns []string) []string {
	var readers []string
	for _, index := range observed.PartitionIndexes {
		if !index.PartitionAttached && !index.IsPrimary && reads(index) {
			readers = append(readers, fmt.Sprintf("index %s of partition %s", tableref.Canonical("", index.Name), tableref.Canonical(index.Schema, index.TableName)))
		}
	}
	for _, check := range observed.PartitionConstraints {
		if check.Type == "CHECK" && check.CheckClause != nil && !check.Inherited && !catalogfield.IsNotNullRow(check) && ReadsColumn(*check.CheckClause, columns) {
			readers = append(readers, fmt.Sprintf("CHECK constraint %s of partition %s", tableref.Canonical("", check.Name), tableref.Canonical(check.Schema, check.TableName)))
		}
	}
	return readers
}

// tableReaders names what else reads a converted column of a table and stands
// in its way: the server refuses the conversion of a column a policy, a trigger
// or a partition key names, and builds an exclusion constraint again from a
// text that compares the old type.
func tableReaders(conversion difftypes.TableDiff, columns []string) ([]string, error) {
	current := conversion.Current
	on := func(kind, name string) string {
		return fmt.Sprintf("%s %s of table %s", kind, tableref.Canonical("", name), conversion.TableName)
	}
	var blockers []string
	for _, column := range current.Table.Columns {
		if slices.Contains(columns, column.Name) && column.GeneratedExpression != nil &&
			!ReadsColumn(*column.GeneratedExpression, slices.DeleteFunc(slices.Clone(columns), func(name string) bool { return name == column.Name })) {
			blockers = append(blockers, on("generated column", column.Name))
		}
	}
	key, partitioned, err := pgtable.PartitionOf(current.Table.Facets)
	if err != nil {
		return nil, err
	}
	if partitioned && slices.ContainsFunc(key.Parts, func(part pgtable.PartitionPart) bool {
		return slices.Contains(columns, part.Name) || ReadsColumn(part.Expr, columns)
	}) {
		blockers = append(blockers, "the partition key of table "+conversion.TableName)
	}
	objects, err := current.OwnedObjects.All()
	if err != nil {
		return nil, err
	}
	for _, object := range objects {
		switch value := object.Value.(type) {
		case *pgpolicy.ObservedPolicy:
			if value.Using != nil && ReadsColumn(*value.Using, columns) || value.WithCheck != nil && ReadsColumn(*value.WithCheck, columns) {
				blockers = append(blockers, on("policy", object.Ref.Name.Source))
			}
		case *pgtable.ObservedExclusion:
			if ReadsColumn(value.WhereCondition, columns) {
				blockers = append(blockers, on("exclusion constraint", object.Ref.Name.Source))
			}
		}
	}
	for _, trigger := range current.Triggers {
		if readsInTrigger(trigger, columns) {
			blockers = append(blockers, on("trigger", trigger.Name))
		}
	}
	return append(blockers, PartitionReaders(current, func(index catalog.Index) bool { return ComparesColumn(index, columns) }, columns)...), nil
}
